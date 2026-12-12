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
import flogger.SyncLogging
import scala.util.Failure
import scala.util.Success


// This state holds all the in-flight buffers. The processing of this state has two modes,
// leading and following. When following, any in-flight resources are drained / canceled /
// rejected.
// Note that this only captures buffered data. Data that has been sent as RPCs will simply
// be canceled, where the client will only realise after a timeout.
final class ServerTaskQueues(
	val appends: Queue[IO, ServerTask.Append[?]],
	val commands: Queue[IO, EvalCommand],
	val proposalOutputs: Queue[IO, ServerTask.ProposalOutput],
	val parallelActions: Queue[IO, ServerTask.DelayedAction]
) extends SyncLogging {
	def drainNotLeader(using log: Log[SyncIO]): IO[Unit] = {
		val error = ApiError.notLeader(None)
		val failure = Failure(error)
		for {
			// _ <- log.debug(s"Draining in-flight queues (not leader)").to[IO]
			_ <- drainQueue(appends) { append =>
				append.waiter.traverse_ { waiter =>
					waiter.complete(failure)
				}
			}
			_ <- drainQueue(commands) { command =>
				command match {
					case Continue(deadline, origin, topologyId, continuation, partitions) => {
						// GRPC already returned after successful enqueue; this will just have to timeout
						IO.unit
					}
					case Query(q, partition, encoded, reply) => {
						reply.traverse_ { reply =>
							reply.complete(failure)
						}
					}
				}
			}
			_ <- drainQueue(proposalOutputs)(_ => IO.unit)
			_ <- drainQueue(parallelActions)(delayed => delayed.run(Some(error)))
		} yield ()
	}
	
	private def drainQueue[A](q: Queue[IO, A])(action: A => IO[Unit]): IO[Unit] = {
		def loop: IO[Unit] = q.tryTake.flatMap {
			case None => IO.unit
			case Some(elem) => action(elem) >> loop
		}
		loop
	}
}

/** Executes actions for one task's raft group. See `background`
 * for details on processing concurrency.
 *
 * When invoking append / query / etc, the caller is responsible for first checking requireLeader.
 * Failure to do so will not break anything, it's just wasteful (the eventual proposal will fail)
 */
object ServerTaskQueues {
	def apply: IO[ServerTaskQueues] = {
		for {
			appends <- Queue.bounded[IO, Append[?]](10)
			commands <- Queue.bounded[IO, EvalCommand](10)
			proposalOutputs <- Queue.bounded[IO, ProposalOutput](10)
			parallelActions <- Queue.bounded[IO, DelayedAction](10)
		} yield new ServerTaskQueues(
			appends,
			commands,
			proposalOutputs,
			parallelActions
		)
	}
}

final class ServerTask private[server] (
	// static
	val instanceId: InstanceId,
	val task: TaskId,
	clusterConfig: ClusterConfig,
	clusterClient: ClusterClient,
	topologies: Topologies,
	evaluator: Eval,
	
	// stateful resources
	speculative: SpeculativeState,
	replog: RepLog,
	stateMachine: StateMachine,
	leadership: InstanceTaskLeadership, // TODO: StateMachine also provides leadership info, necessary?
	incomingEvalRouter: IncomingEvalRouter,
	queues: ServerTaskQueues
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

	private[server] def background: IO[Nothing] = {
		drainForever {
			stateMachine.base.isLeaderRef.discrete.changes.switchMap {
				case true => Stream.exec(leaderBackground)
				case false => Stream.exec(queues.drainNotLeader)
			}
		}
	}

	// Run the task's background fibers. These are wired up with queues to reduce the scope
	// for fibers that must execute sequentially.
	// TODO: when not leader, halt some of these loops which may cause busiwork and errors
	private[server] def leaderBackground: IO[Nothing] = {
		log.info("Beginning leader loop").to[IO] *>
		Util.joinNothings(List(
			appendLoop, // sequential. Collect a batch of appends & commit. Waits for ack before the next batch
			
			// evaluation
			executorLoop, // sequential. Initiate continuation & query evals
			applyCommittedAppendsLoop, // sync. Reads committed but not evaluated appends from replog and begins evaluation

			// post-evalution
			handleProposalOutputsLoop, // sequential. Await proposal commit and then perform side effects (notifications, continuations etc)
			runUnorderedWaitEvalsLoop,
			
			// bookkeeping
			incrementCompletedOffsetsLoop, // sequential. Periodically update replog with completed offsets
		))
	}

	def requireLeader: IO[Unit] = leadership.isLeader.flatMap { isLeader =>
		IO.raiseUnless(isLeader)(ApiError.notLeader(None)).withContext("ServerTask.requireLeader")
	}

	def enqueue(command: EvalCommand): IO[Unit] = {
		queues.commands.offer(command)
	}

	def append(op: Append[?]): IO[Unit] = {
		queues.appends.offer(op)
	}

	private[server] def executorLoop: IO[Nothing] = {
		// TODO: takeAll?
		// TODO: separate queues / semaphores for:
		// - new work (appends and queries)
		//   - prioritise queries?
		// - continuations (give priority)
		Util.drainForever {
			Stream.fromQueueUnterminated(queues.commands).chunkLimit(10).unchunks.conflateChunks(10).evalMap { chunk =>
				// TODO: deadline from continuation?
				beginEval() { evalState =>
					chunk.toList.flatTraverse {
						case qUntyped: Query[?, ?] => {
							val q = qUntyped.asAnyF2
							for {
								reply <- SyncIO.fromEither(q.reply.toRight(err("query without a reply")))
								resultSink <- evalQuery(evalState, q)
							} yield List(DelayedAction.fromDeferred(reply) {
								resultSink.await.attempt.map(_.toTry)
							})
						}
						case c: Continue => evalContinuation(evalState, c).as(Nil)
					}
				}.flatMap { ios =>
					ios.traverse_(queues.parallelActions.offer)
				}
			}
		}
	}
	
	private def appendLoop: IO[Nothing] = {
		// TODO: limit chunks size? Pipeline n batches at a time?
		// Just write it as a queue...
		Stream.fromQueueUnterminated(queues.appends).conflateChunks(10).evalMap { chunk =>
			val appends = chunk.toList
			val clientWaiters: AppendWaiters = appends.zipWithIndex.mapFilter { (a,i) =>
				a.waiter.map(i -> _)
			}.toMap
			val depotAppends = appends.groupBy(_.depot.id).map { (depot, appends) =>
				DepotAppends(depot, appends.map(a => Partitioned(a.partition, DepotAppend(a.value.bytes))))
			}.toSeq

			val update = ReplicationUpdate(depotAppends, Nil, None)
			whenNonEmpty(update) {
				for {
					id <- nextProposalId.to[IO]
					// correlate this seq with client promises, for use later when we
					// trigger evaluations from these appends
					_ <- waiterContexts.add(id, clientWaiters).to[IO]
					pending <- replog.submit(id, update).withContext("appendLoop")
				} yield pending
			}

		}.mapFilter(identity).parEvalMap(2)(_.committed).compile.drain *> Util.neverReached
	}
	
	private def whenNonEmpty[A](update: ReplicationUpdate)(submit: IO[A]): IO[Option[A]] = {
		Option.when(update.nonEmpty)(submit).traverse(identity)
	}

	private def newDeadline: SyncIO[Instant] =
		Clock[SyncIO].realTimeInstant.map { now =>
			now.plusMillis(clusterConfig.evalTimeout.toMillis)
		}

	private def evalAppends(evalState: EvalState, appends: Seq[EvalAppended[?]]): SyncIO[Seq[EvalResults]] = {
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

	private def evalQuery(evalState: EvalState, query: Query[?, ?]): SyncIO[LocalEvalSink[Any]] = {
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
		} yield sink.asAnyF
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
		drainForever(Stream.fromQueueUnterminated(queues.proposalOutputs)
			.evalMap { p =>
				p.proposal match {
					case None => IO.pure(p -> Right(()))
					case Some(proposal) => proposal.committed.attempt.map { result =>
						log.debug(s"proposal committed with result ${result}, outputs: ${p.outputs}").unsafeRunSync()
						p -> result
					}
				}
			}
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
						_ <- log.debug(s"Applying ${outputs}").to[IO]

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
						throw new NotImplementedError(s"proposal failed with ${e}")
					}
				}
		})
	}

	private[server] def applyCommittedAppendsLoop: IO[Nothing] = {
		drainForever(stateMachine.incompleteAppends
			.filter(_.value.nonEmpty)
			.evalMap { appendsBatch =>
				IO.fromTry(appendsBatch.value.flatTraverse { appends =>
					appends.updates.traverse { partitionedUpdate =>
						for {
							depot <- topologies.getDepot(appends.id).toTry
							encoded <- Encoded.fromBytes(partitionedUpdate.value.value, depot.codec)
						} yield EvalAppended(depot, partitionedUpdate.partition, encoded)
					}
				}).flatMap { evalAppended =>
					beginEval() { evalState =>
						log.debug(s"Starting eval for ${evalAppended.length} appends at index ${appendsBatch.logIndex}") *>
						evalAppends(evalState, evalAppended).map { (results: Seq[EvalResults]) =>
							DelayedAction.fromFinalize(
								results.toList.traverse { results =>
									// TODO: use Either everywhere instead of Try
									results.await(topologies).attempt.map(_.toTry)
								}.map(Success.apply)
							) { (batchResult: Try[List[Try[AckReturns]]]) =>
								waiterContexts.remove(appendsBatch.logIndex).to[IO].flatMap { maybeAppendResponses =>
									log.debug(s"after evaluating appends[${appendsBatch.logIndex}], appendResponses=${maybeAppendResponses}").to[IO] *>
									maybeAppendResponses.traverse_ { appendWaiters =>
										batchResult match {
											case Success(resultsList) => {
												val numResults = resultsList.length
												appendWaiters.toList.traverse_ { (index, deferred) =>
													assert(index < numResults)
													val result = resultsList.get(index).getOrElse(throw new RuntimeException("bug - proposal context contains an index higher than the number of items in batch"))
													deferred.complete(result).void
												}
											}
											case Failure(e) => {
												appendWaiters.toList.traverse_ { (_, deferred) =>
													deferred.complete(Failure(e)).void
												}
											}
										}
									}
								} *>
								offsetTracker.markComplete(appendsBatch.logIndex).to[IO]
							}
						}
					}.flatMap(queues.parallelActions.offer)
				}
			}
		)
	}
	
	// create, execute and then submit an eval state
	private def beginEval[A](getDeadline: SyncIO[Instant] = newDeadline)(eval: EvalState => SyncIO[A]): IO[A] = {
		(for {
			deadline <- getDeadline.to[IO]
			// TODO: skip if deadline already expired?
			evalState <- EvalState(speculative, deadline).to[IO]
			result <- eval(evalState).to[IO]

			update = evalState.toUpdate
			_ <- log.debug(s"beginEval produced outputs ${evalState.outputs}").to[IO]
			proposal <- Option.when(update.nonEmpty) {
				for {
					proposalId <- nextProposalId
					_ <- speculative.append(proposalId, update).to[IO]
					proposal <- replog.submit(proposalId, update)
				} yield proposal
			}.traverse(identity).flatMap { proposal =>
				queues.proposalOutputs.offer(ProposalOutput(proposal, evalState.outputs))
			}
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

	private def runUnorderedWaitEvalsLoop: IO[Nothing] = {
		Util.drainForever {
			Stream.fromQueueUnterminated(queues.parallelActions).parEvalMapUnordered(10) { action =>
				action.run(None)
			}
		}
	}
	
	private def incrementCompletedOffsetsLoop: IO[Nothing] = {
		// TODO: should we try and accumulate these into regular proposals instead of having their own loop?
		def loop(currentCompleted: LogIndex): IO[Nothing] = {
			offsetTracker.latestComplete.to[IO].flatMap { newCompleted =>
				IO.whenA(newCompleted > currentCompleted) {
					(for {
						_ <- log.debug(s"submitting completed offset proposal from ${currentCompleted} -> ${newCompleted}").to[IO]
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

	private def subscribers(depot: DepotId): List[Topology[?, ?]] = {
		topologies.topologies.filter(_.builder.source == depot)
	}
}

object ServerTask {
	case class ProposalOutput(
		proposal: Option[PendingProposal],
		outputs: EvalState.Outputs
	)

	case class DelayedAction(run: (Option[Throwable]) => IO[Unit])
	object DelayedAction {
		// We want to complete the deferred in both cases:
		// Execution never started, it's still in the queue (invoked with Failure)
		// Execution started but then was canceled
		def fromDeferred[A](d: Deferred[IO, Try[A]])(eval: IO[Try[A]]) =
			fromFinalize(eval)(d.complete(_).void)

		def fromFinalize[A](action: IO[Try[A]])(finalize: Try[A] => IO[Unit]) = new DelayedAction({
			case Some(err) => finalize(Failure(err)).uncancelable
			case None => action.onCancel {
				finalize(Failure(ApiError.canceled))
			}.flatMap(finalize)
		})
	}
	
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
	type AppendWaiter = Deferred[IO, Try[AckReturns]]
	type AppendWaiters = Map[Int, AppendWaiter]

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
			queues <- ServerTaskQueues.apply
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
				queues
			)
		} yield (serverTask, serverTask.background)
		ActiveResource(Resource.eval(acquire))
	}
}

