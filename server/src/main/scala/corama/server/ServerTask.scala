package corama.server

import awry.syntax.*
import cats.data.NonEmptyList
import cats.effect.Clock
import cats.effect.IO
import cats.effect.Outcome
import cats.effect.SyncIO
import cats.effect.kernel.Deferred
import cats.effect.kernel.Outcome.Canceled
import cats.effect.kernel.Outcome.Errored
import cats.effect.kernel.Outcome.Succeeded
import cats.effect.kernel.Ref
import cats.effect.std.Queue
import cats.syntax.all.*
import com.google.protobuf.ByteString
import corama.*
import corama.api.rpc
import corama.error.ApiError
import corama.error.Util
import corama.error.Util.*
import flogger.IOLogging
import flogger.Log
import fs2.Stream
import io.grpc.Metadata

import java.time.Instant
import scala.concurrent.duration.*
import scala.util.Try

import ServerTask.*
import cats.effect.Resource


/** Executes actions for one task's raft group. See `background`
 * for details on processing concurrency.
 *
 * When invoking append / query / etc, the caller is responsible for first checking requireLeader.
 * Failure to do so will not break anything, it's just wasteful (the eventual proposal will fail)
 */

final class ServerTask private[server] (
	// static
	val instanceId: InstanceId,
	val task: TaskId,
	clusterConfig: ClusterConfig,
	clusterClient: ClusterClient,
	topologies: Topologies,
	evaluator: Eval,
	
	// state
	speculative: SpeculativeState,
	replog: RepLog,
	stateMachine: StateMachine,
	leadership: InstanceTaskLeadership,
	incomingEvalRouter: IncomingEvalRouter,
	
	// queues
	appends: Queue[IO, ServerTask.Append[?]],
	commands: Queue[IO, EvalCommand],
	pendingBatchEvalResults: Queue[IO, BatchEvalResults],
	proposalOutputs: Queue[IO, ServerTask.ProposalOutput],
)(using log: Log[SyncIO]) extends IOLogging {
	val waiterContexts = stateMachine.waiterContexts
	val offsetTracker = stateMachine.offsetTracker

	// nextSeq is used to create ProposalId instances, and used in both:
	// - appendLoop
	// - applyEvalState (outputs from topology execution)
	// Because these run concurrently, IDs may not be strictly ascending
	// (due to interleaving), but that's fine, as:
	// - the append use case just requires `eq`, it doesn't care about ordering
	// - full ordering matters for `SpeculativeState`, but only `applyEvalState`
	//   updates contain PState writes (which are never interleaved between themselves)
	private val nextSeq = Ref.unsafe[IO, Long](0L)
	private val nextProposalId = nextSeq.updateAndGet(_ + 1).map(ProposalId.apply)

	// Run the task's background fibers. These are wired up with queues to reduce the scope
	// for fibers that must execute sequentially.
	// TODO: when not leader, halt some of these loops which may cause busiwork and errors
	private[server] def background: IO[Nothing] = {
		Util.joinNothings(List(
			appendLoop, // sequential. Collect a batch of appends & commit. Waits for ack before the next batch
			
			// evaluation
			executorLoop, // sequential. Initiate continuation & query evals
			applyCommittedAppendsLoop, // sync. Reads committed but not evaluated appends from replog and begins evaluation

			// post-evalution
			handleProposalOutputsLoop, // sequential. Await proposal commit and then perform side effects (notifications, continuations etc)
			awaitEvalResultsLoop, // parallel. pendingBatchEvalResults -> respond to waiters
			
			// bookkeeping
			incrementCompletedOffsetsLoop, // sequential. Periodically update replog with completed offsets
		))
	}

	def requireLeader: IO[Unit] = leadership.isLeader.flatMap { isLeader =>
		IO.raiseUnless(isLeader)(ApiError.notLeader(None)).withContext("ServerTask.requireLeader")
	}

	def enqueue(command: EvalCommand): IO[Unit] = {
		commands.offer(command)
	}

	def append(op: Append[?]): IO[Unit] = {
		appends.offer(op)
	}

	private[server] def executorLoop: IO[Nothing] = {
		// TODO: takeAll?
		// TODO: separate queues / semaphores for:
		// - new work (appends and queries)
		//   - prioritise queries?
		// - continuations (give priority)
		Stream.fromQueueUnterminated(commands).chunkLimit(10).unchunks.conflateChunks(10).evalMap { chunk =>
			// TODO: deadline from continuation?
			beginEval() { evalState =>
				chunk.toList.traverse_ {
					case q: Query[?, ?] => evalQuery(evalState, q)
					case c: Continue => evalContinuation(evalState, c)
				}
			}
		}.compile.drain *> Util.neverReached
	}
	
	private def appendLoop: IO[Nothing] = {
		// TODO: limit chunks size? Pipeline n batches at a time?
		// Just write it as a queue...
		Stream.fromQueueUnterminated(appends).conflateChunks(10).evalMap { chunk =>
			val appends = chunk.toList
			val clientWaiters: AppendWaiters = appends.zipWithIndex.flatMap { (a,i) =>
				a.waiter.toList.map(i -> _)
			}.toMap
			val depotAppends = appends.groupBy(_.depot.id).map { (depot, appends) =>
				DepotAppends(depot, appends.map(a => Partitioned(a.partition, DepotAppend(a.value.bytes))))
			}.toSeq

			val update = ReplicationUpdate(depotAppends, Nil, None)
			for {
				id <- nextProposalId.to[IO]
				// correlate this seq with client promises, for use later when we
				// trigger evaluations from these appends
				_ <- waiterContexts.add(id, clientWaiters).to[IO]
				pending <- replog.submit(id, update).withContext("appendLoop")
			} yield pending
		}.parEvalMap(2)(_.committed).compile.drain *> Util.neverReached
	}

	private def newDeadline: SyncIO[Instant] =
		Clock[SyncIO].realTimeInstant.map { now =>
			now.plusMillis(clusterConfig.evalTimeout.toMillis)
		}

	private def evalAppends(evalState: EvalState, appends: List[EvalAppended[?]]): SyncIO[List[EvalResults]] = {
		// TODO: group appends by depot, execute in batches
		appends.traverse { append =>
			val evalTopologies = subscribers(append.depot.id)
			for {
				evalResults <- EvalResults(evalState.deadline, instanceId, evalTopologies)
				_ <- evalTopologies.traverse_ { topology =>
					SyncIO.fromTry(evalResults.forTopology(topology)).flatMap { localResults =>
						evaluator.run(
							localResults,
							append.partition,
							evalState,
							topology,
							NonEmptyList.one(Env(Map(topology.input.vid -> append.encoded.value)))
						)
					}
				}
			} yield evalResults
		}
	}

	private def evalQuery(evalState: EvalState, query: Query[?, ?]): SyncIO[Unit] = {
		val topology = query.q.topology
		for {
			sink <- EvalSink.local[topology.Result](
				evalState.deadline,
				instanceId,
				topology.output.vid,
				topology.agg,
				EdgeId.startingEdge(topology.id)
			)
			_ <- evaluator.run(
				sink,
				query.partition,
				evalState,
				topology,
				NonEmptyList.one(Env(Map(topology.input.vid -> query.encoded.value)))
			)
		} yield ()
	}

	private def evalContinuation(evalState: EvalState, c: Continue): SyncIO[Unit] = {
		c.partitions.traverse_ { partitioned =>
			val (edgeId, envs) = partitioned.value
			evaluator.continue(
				c.origin,
				c.topologyId,
				partitioned.partition,
				evalState,
				edgeId,
				c.continuation,
				envs
			)
		}
	}

	private[server] def handleProposalOutputsLoop: IO[Nothing] = {
		drainForever(Stream.fromQueueUnterminated(proposalOutputs)
			.evalMap { p => p.proposal.committed.attempt.map(p -> _) }
			.evalFilter { (p, _) =>
				p.outputs.deadline.traverse { deadline =>
					Clock[IO].realTimeInstant.flatMap { now =>
						val keep = deadline.isAfter(now)
						IO.whenA(!keep)(log.debug(s"Dropping outputs for eval with deadline ${deadline}").to[IO])
							.as(keep)
					}
				}.map(_.getOrElse(true))
			}
			// TODO: process in batches
			.parEvalMapUnordered(OffsetTracker.MAX_INFLIGHT_ACKS) { (proposalOutput, result) =>
				val outputs = proposalOutput.outputs
				result match {
					case Right(index) => for {
						// Once the proposal is accepted, we can notify the origin of
						// results and additional edges, as well as sending continuations.
						// We can't do this before the proposal is accepted, as
						// - the origin has no visibility into our consensus state
						// - We don't want to start work on the new partition if the current
						//   partition's writes may later be rejected.
						//
						// TODO: spawn all outputs immediately instead of waiting for commit
						// This requires holding the edge open until commit completes, instead of terminating it in Eval

						// complete any local results
						_ <- outputs.localResults.traverse_ { (local, edge, values) =>
							local.completeList(edge, values)
						}

						// install all eval receivers. This class doesn't clean them up,
						// they automatically expire
						installedEvalSinks <- outputs.registeredEvalSinks.traverse { sink =>
							incomingEvalRouter.install(sink).as(sink)
						}

						// then perform remote ops in parallel (continuations and notifications)
						_ <-
							(
								// TODO group by task, then by leader?
								outputs.continuations.traverse_ { cont =>
									clusterClient.invokeGrpc(cont.origin.instanceId) { client =>
										client.continue(EvalContinuation.toProtobuf(cont, outputs.deadline), Metadata())
									}
								},
								
								// TODO group by origin
								outputs.notifications.traverse_ { (origin, notification) => notifyOriginOrLog(origin, notification) }
							).parTupled.guaranteeCase {
								case Outcome.Succeeded(_) => IO.unit
								// clean up installed receivers eagerly
								case Outcome.Errored(t) => installedEvalSinks.traverse_(_.fail(t))
								case Outcome.Canceled() => installedEvalSinks.traverse_(_.fail(err("Canceled")))
							}
						} yield ()
					case Left(e) => {
						// TODO: reject immediately? Or will we retry?
						???
					}
				}
		})
	}

	private def drainForever[A](stream: Stream[IO, A]): IO[Nothing] = {
		stream.compile.drain *> Util.neverReached
	}

	private[server] def applyCommittedAppendsLoop: IO[Nothing] = {
		drainForever(stateMachine.incompleteAppends.evalMap { batch =>
			beginEval() { evalState =>
				val appends: List[EvalAppended[?]] = ???
				evalAppends(evalState, appends)
					.map(BatchEvalResults(_, batch.logIndex))
			}.flatMap(pendingBatchEvalResults.offer)
		})
	}
	
	// create, execute and then submit an eval state
	private def beginEval[A](getDeadline: SyncIO[Instant] = newDeadline)(eval: EvalState => SyncIO[A]): IO[A] = {
		(for {
			deadline <- getDeadline.to[IO]
			// TODO: skip if deadline already expired?
			evalState <- EvalState(speculative, deadline).to[IO]
			result <- eval(evalState).to[IO]

			update = evalState.toUpdate
			// TODO: skip if empty
			proposalId <- nextProposalId
			_ <- speculative.append(proposalId, update).to[IO]
			proposal <- replog.submit(proposalId, update)
			proposalOutput = ProposalOutput(proposal, evalState.outputs)
			_ <- proposalOutputs.offer(proposalOutput)
		} yield result).withContext("beginEval")
	}

	private def notifyOriginOrLog(origin: Origin, notification: EvalNotification): IO[Unit] = {
		// notifications are downstream of evaluation. They are best-effort, we don't block
		// future evaluations on attempting to reach an unavailable origin.
		// Origins which are still waiting on an evaluation will timeout anyway
		// TODO: special-case shortcut when origin instance is self?
		// TODO: retry once when we receive information about a new leader
		clusterClient.invokeGrpc(origin.instanceId) { instance =>
			instance.notify(rpc.NotifyRequest.of(
				evalId = origin.evalId.id,
				edge = notification.edge.id,
				value = notification.value.map { v =>
					ByteString.copyFrom(Codec.encode(v)(using notification.agg.codec.asAnyF))
				},
				failure = notification.failure
			), Metadata()).void.timeout(2.seconds)
		}
	}
	
	// await the results of each batch (1 batch = the appends in a single proposal)
	// On completion, take the proposal context for this batch and use it to fulfil any waiting client responses
	private def awaitEvalResultsLoop: IO[Nothing] = {
		// Note batches can and will complete out of order
		Stream.fromQueueUnterminated(pendingBatchEvalResults)
			.parEvalMapUnordered(OffsetTracker.MAX_INFLIGHT_ACKS) { batchEvalResults =>
				batchEvalResults.results.traverse { results =>
					results.await(topologies)
				}.flatMap { resultsList =>
					val numResults = resultsList.length
					waiterContexts.remove(batchEvalResults.logIndex).to[IO].flatMap { maybeAppendResponses =>
						maybeAppendResponses.traverse_ { appendWaiters =>
							appendWaiters.toList.traverse_ { (index, deferred) =>
								assert(index < numResults)
								val result = resultsList.get(index).getOrElse(throw new RuntimeException("bug - proposal context contains an index higher than the number of items in batch"))
								deferred.complete(result).void
							}
						}
					} *>
					offsetTracker.markComplete(batchEvalResults.logIndex).to[IO]
				}
			}.compile.drain *> Util.neverReached
	}
	
	private def incrementCompletedOffsetsLoop: IO[Nothing] = {
		// TODO: should we try and sneak these into regular proposals instead of having their own loop?
		def loop(currentCompleted: LogIndex): IO[Nothing] = {
			offsetTracker.latestComplete.to[IO].flatMap { newCompleted =>
				IO.whenA(newCompleted > currentCompleted) {
					(for {
						proposalId <- nextProposalId
						update = ReplicationUpdate(Nil, Nil, Some(newCompleted))
						_ <- speculative.append(proposalId, update).to[IO]
						proposal <- replog.submit(proposalId, update).withContext("incrementCompletedOffsetsLoop")
					} yield proposal).to[IO].flatMap(_.committed.void)
				} *> IO.sleep(2.seconds) >> loop(newCompleted)
			}
		}
		// loop based on the initial completed offset
		stateMachine.base.completed.get.flatMap(loop)
	}

	// matched by name to avoid depending on Identity's visibility across packages
	private def subscribers(depot: DepotId): List[Topology[?, ?]] = {
		topologies.topologies.filter(_.builder.source == depot)
	}
}

object ServerTask {
	case class ProposalOutput(
		proposal: PendingProposal,
		outputs: EvalState.Outputs
	)
	
	private[server] sealed trait EvalCommand

	case class Continue(
		deadline: Instant,
		origin: Origin,
		topologyId: TopologyId,
		continuation: Continuation,
		partitions: NonEmptyList[Partitioned[(EdgeId, NonEmptyList[Env])]],
	) extends EvalCommand

	case class Append[A](
		depot: Depot[A],
		partition: PartitionId,
		value: Encoded[A], // TODO: just bytes?
		ackLevel: AckLevel[AckReturns],
		waiter: Option[AppendWaiter]
	)

	case class EvalAppended[A](
		depot: Depot[A],
		partition: PartitionId,
		encoded: Encoded[A],
	)

	case class Query[A, B](
		q: QueryTopology[A, B],
		partition: PartitionId,
		encoded: Encoded[A],
		reply: Option[Deferred[IO, Try[A]]]
	) extends EvalCommand

	// Stored state for responding to a submitted append when its evaluation completes.
	// key is index in a batch, only appends with full ack responses are present
	type AppendWaiter = Deferred[IO, AckReturns]
	type AppendWaiters = Map[Int, AppendWaiter]

	// resources held by a given batch:
	// - references to client reply deferreds (owned elsewhere)
	// - references to cleanups that should be performed if this evaluation does not succeed
	// case class EvalResources(ownedEvalIds: List[EvalId])


	// captures both the client-connected state (promise)
	// plus references to the EvalResults which will receive
	// return values from other partitions
	// case class PendingAppendAck(
	// 	topologies: Topologies,
	// 	results: EvalResults,
	// 	reply: Deferred[IO, Try[AckReturns]],
	// 	releaseOpt: Option[IO[Unit]]
	// ) extends PendingAck {
	// 	def onCommit(committed: Try[Unit]): IO[Unit] = {
	// 		val respond = committed match {
	// 			case Success(()) => for {
	// 				map <- results.await
	// 				acks = AckReturns(map, topologies)
	// 				_ <- reply.complete(Success(acks))
	// 			} yield ()
	// 			case Failure(err) => reply.complete(Failure(err)).void
	// 		}
	// 		respond.guarantee(release)
	// 	}

	// 	def withRelease(action: IO[Unit]): PendingAck = copy(releaseOpt = Some(action))

	// 	def release: IO[Unit] = releaseOpt.sequence_
	// }

	// case class PendingQueryAck[R](
	// 	results: LocalEvalSink[R],
	// 	reply: Deferred[IO, Try[?]],
	// 	releaseOpt: Option[IO[Unit]]
	// ) extends PendingAck {
	// 	def onCommit(committed: Try[Unit]): IO[Unit] = {
	// 		val respond = committed match {
	// 			case Success(()) => results.await.flatMap(result => reply.complete(Success(result)))
	// 			case Failure(err) => reply.complete(Failure(err))
	// 		}
	// 		respond.guarantee(release).void
	// 	}

	// 	def withRelease(action: IO[Unit]): PendingAck = copy(releaseOpt = Some(action))
	// 	def release: IO[Unit] = releaseOpt.sequence_
	// }

	class EvalFailure(
		val error: Throwable,
		val notifications: List[(Origin, EdgeId)]
	)

	/** One executor per task; its fibers run for the resource's lifetime */
	def resource(
		instanceId: InstanceId,
		taskId: TaskId,
		clusterConfig: ClusterConfig,
		clusterClient: ClusterClient,
		topologies: Topologies,
		
		// state
		speculative: SpeculativeState,
		replog: RepLog,
		stateMachine: StateMachine,
		
		taskLeadership: InstanceTaskLeadership,
		incomingEvalRouter: IncomingEvalRouter,
	)(using log: Log[SyncIO]): ActiveResource[IO, ServerTask] = {
		val acquire = for {
			appends <- Queue.bounded[IO, Append[?]](10)
			commands <- Queue.bounded[IO, EvalCommand](10)
			pendingBatchEvalResults <- Queue.bounded[IO, BatchEvalResults](10)
			proposalOutputs <- Queue.bounded[IO, ProposalOutput](10)
			serverTask = ServerTask(
				instanceId,
				taskId,
				clusterConfig,
				clusterClient,
				topologies,
				new Eval(clusterConfig, log),

				speculative,
				replog,
				stateMachine,
				taskLeadership,
				incomingEvalRouter,

				appends,
				commands,
				pendingBatchEvalResults,
				proposalOutputs,
			)
		} yield (serverTask, serverTask.background)
		ActiveResource(Resource.eval(acquire))
	}
}

