package corama.server

import corama.error.Util.*
import scala.concurrent.duration._
import corama.api.rpc
import cats.effect.IO
import cats.effect.Outcome
import cats.effect.SyncIO
import cats.effect.kernel.Deferred
import cats.effect.kernel.Outcome.Canceled
import cats.effect.kernel.Outcome.Errored
import cats.effect.kernel.Outcome.Succeeded
import cats.effect.kernel.Ref
import cats.effect.kernel.Resource
import cats.effect.std.Queue
import cats.syntax.all.*
import corama.*
import corama.error.Util
import corama.server.db.RocksDb
import flogger.SyncIOLogging
import flogger.Log
import fs2.Stream

import scala.util.Failure
import scala.util.Success
import scala.util.Try
import io.grpc.Metadata
import corama.server.TaskCommand.OpCommand
import com.google.protobuf.ByteString
import cats.data.NonEmptyList
import java.time.Instant
import cats.effect.Clock
import corama.error.ApiError

private[server] sealed trait TaskCommand[A]
private[server] sealed trait TaskOp[A]
private[server] object TaskCommand {
	case class Continue(
		deadline: Instant,
		origin: Origin,
		topologyId: TopologyId,
		continuation: Continuation,
		partitions: NonEmptyList[Partitioned[(EdgeId, NonEmptyList[Env])]],
	) extends TaskCommand[Unit]

	case class OpCommand[A](op: TaskOp[A], reply: Deferred[IO, Try[A]]) extends TaskCommand[A]
	case class Append[A](
		depot: Depot[A],
		partition: PartitionId,
		value: Encoded[A],
		level: AckLevel[?],
	) extends TaskOp[AckReturns]

	case class Query[A, B](
		q: QueryTopology[A, B],
		partition: PartitionId,
		value: Encoded[A],
	) extends TaskOp[B]
}

// rocksDB storage view for a task
// Note that DBs are shared between all partitions in a task,
// so keys embed the partition ID
class PersistentDbView(db: RocksDb) extends PStateView {
	override def get(key: PStateKey) = {
		db.get(key.raw.raw)
	}

	// rocks keys are full keys; bound the scan to the prefix range and strip
	// the prefix off each key
	override def scanFrom(prefix: PStateKey, start: Option[Bytes]): Stream[SyncIO, Bytes.Value] = {
		val prefixRaw = prefix.raw.raw
		val startKey = start.fold(prefixRaw)(suffix => prefixRaw ++ suffix)
		db.scanFrom(startKey)
			.takeWhile { case (k, _) => k.startsWith(prefixRaw) }
			.map { case (k, _) => Bytes.Value(k.drop(prefixRaw.length)) }
	}
}

/** Executes actions for one task's raft group. See `background`
 * for details on processing concurrency.
 *
 * When invoking append / query / etc, the caller is responsible for first checking requireLeader.
 * Failure to do so will not break anything, it's just wasteful (the eventual proposal will fail)
 */

final class ServerTask private[server] (
	val instanceId: InstanceId,
	val task: TaskId,
	clusterConfig: ClusterConfig,
	speculative: SpeculativeState,
	clusterClient: ClusterClient,
	replog: RepLog,
	leadership: InstanceTaskLeadership,
	receivers: IncomingEvalRouter,
	topologies: Topologies,
	evaluator: Eval,

	// queues
	commands: Queue[IO, TaskCommand[?]],
	submissions: Queue[IO, ServerTask.Submission],
	outputsQueue: Queue[IO, (EvalState.Outputs, Option[ServerTask.PendingAck])],
	pendingAcks: Queue[IO, ServerTask.PendingAck],
)(using log: Log[SyncIO]) extends SyncIOLogging {
	import TaskCommand.*
	import ServerTask.*

	private val nextSeq = Ref.unsafe[IO, Long](0L)

	// Run the task's background fibers. These are wired up with queues to reduce the scope
	// for fibers that must execute sequentially.
	private[server] def background: IO[Nothing] = {
		Util.joinNothings(List(
			executorLoop.to[IO], // synchronous + sequential. commands -> [execute] -> submissions
			proposeLoop, // sequential. submissions -> [ratis consensus] -> outputsQueue
			processOutputsLoop, // parallel. outputsQueue -> [send notifications + continuations] -> pendingAcks
			fulfilAcksLoop, // parallel. pendingAcks -> [await and return to client]
			drainLoop // synchronous, sequential. watch the replog and trim speculative execution state
		))
	}

	def requireLeader: IO[Unit] = leadership.isLeader.flatMap { isLeader =>
		IO.raiseUnless(isLeader)(ApiError.notLeader(None))
	}

	def continue[A, R](cont: Continue): IO[Unit] = {
		commands.offer(cont)
	}

	def performOp[A](op: TaskOp[A]): IO[A] = {
		for {
			replyRef <- Deferred[IO, Try[A]]
			_ <- commands.offer(OpCommand(op, replyRef)).to[IO]
			reply <- replyRef.get.flatMap(IO.fromTry)
		} yield reply
	}

	private[server] def executorLoop: IO[Nothing] = {
		// TODO: takeAll?
		commands.take.flatMap(handle).foreverM
	}

	private def handle(cmd: TaskCommand[?]): IO[Unit] = {
		cmd match {
			case c: Continue => {
				val eval: SyncIO[(EvalState, Either[EvalFailure, Unit])] = for {
					// TODO create state per batch, not individual elem
					evalState <- EvalState(speculative, pendingAck = None, deadline = c.deadline)
					result <- c.partitions.traverse_ { partitioned =>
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
					}.attempt.map {
						// in case of failure, send edge nacks
						case Left(err) => {
							val edges = c.partitions.toList.map(p => (c.origin, p.value._1))
							Left(new EvalFailure(err, edges))
						}
						case Right(()) => Right(())
					}
					_ <- if (evalState.outputs.registeredEvalSinks.isEmpty) {
						SyncIO.unit
					} else {
						SyncIO.raiseError(new RuntimeException("Continuation registered eval sinks"))
					}
				} yield (evalState, result)
				handleEval(eval)
			}

			case OpCommand(op, reply) => op match {
				case Append(depot, partition, encoded, level) =>
					// TODO: return early if the client isn't actually waiting for returns
					val evalTopologies = subscribers(depot.id)
					val eval: SyncIO[(EvalState, Either[EvalFailure, Unit])] = for {
						deadline <- createDeadline
						// TODO create state per batch, not individual elem
						results <- EvalResults(clusterConfig, instanceId, evalTopologies)
						evalState <- EvalState(speculative, Some(PendingAppendAck(topologies, results, reply, None)), deadline)
						_ <- evalState.append(depot.id, partition, encoded.bytes)

						// TODO: multiplex multiple commands into a single receiver, so we can just install one per batch
						// speculative execution: run the depot-driven topologies for this
						// record, capturing all writes into evalState
						result <- wrapEvalFailure(evalTopologies.traverse_ { topology =>
							SyncIO.fromTry(results.forTopology(topology)).flatMap { localResults =>
								evaluator.run(
									localResults,
									partition,
									evalState,
									topology,
									NonEmptyList.one(Env(Map(topology.input.vid -> encoded.value)))
								)
							}
						})
					} yield (evalState, result)
					handleEval(eval)

				case Query(q, partition, encoded) =>
					val topology = q.topology
					val eval: SyncIO[(EvalState, Either[EvalFailure, Unit])] = for {
						deadline <- createDeadline
						sink <- EvalSink.local[topology.Result](
							clusterConfig.evalTimeout,
							instanceId,
							topology.output.vid,
							topology.agg,
							EdgeId.startingEdge(topology.id)
						)
						evalState <- EvalState(speculative, Some(PendingQueryAck(sink, reply.remapGenericF[Try[topology.Result], Try[Any]], None)), deadline)

						// TODO: multiplex multiple commands into a single receiver, so we can just install one per batch
						// speculative execution: run the depot-driven topologies for this
						// record, capturing all writes into evalState
						result <- wrapEvalFailure(evaluator.run(
							sink,
							partition,
							evalState,
							topology,
							NonEmptyList.one(Env(Map(topology.input.vid -> encoded.value)))
						))
					} yield (evalState, result)
					handleEval(eval)
			}
		}
	}

	private def createDeadline: SyncIO[Instant] =
		Clock[SyncIO].realTimeInstant.map { now =>
			now.plusMillis(clusterConfig.evalTimeout.toMillis)
		}

	private def wrapEvalFailure(eval: SyncIO[Unit]) = eval.attempt.map {
		case Left(e) => Left(new EvalFailure(e, Nil))
		case Right(()) => Right(())
	}

	private def handleEval(eval: (SyncIO[(EvalState, Either[EvalFailure, Unit])])): IO[Unit] = {
		// common logic for append & continue branches in `handle`
		eval.to[IO].flatMap {
			case (evalState, Right(())) =>
				val update = evalState.toUpdate
				// pipeline: block only when the in-flight bound is reached —
				// the slot is released by the await loop when this proposal resolves
				for {
					seq <- nextSeq.updateAndGet(_ + 1)
					proposal <- replog.submit(update)
					submission = ServerTask.Submission(seq, proposal, evalState.pendingAck, evalState.outputs)
					_ <- speculative.append(seq, update).to[IO]
					_ <- submissions.offer(submission)
				} yield ()
			case (evalState, Left(failure)) => {
				// evaluation failed, send a nack
				val outputs = new EvalState.Outputs(deadline = None)
				log.warn(s"Evaluation failed", failure.error).to[IO] *>
				failure.notifications.traverse_ { (origin, edgeId) =>
					outputs.addFailureNotification(origin, edgeId)
				}.to[IO] *>
				// handle local pendingAck immediately, don't bother routing via outputs
				evalState.pendingAck.traverse_ { ack =>
					ack.onCommit(Failure(failure.error)).void
				} *>
				outputsQueue.offer(outputs, None)
			}
		}
	}

	private[server] def proposeLoop: IO[Nothing] = {
		(for {
			submission <- submissions.take
			result <- submission.proposal.committed.attempt
			_ <- result match {
				case Right(index) => for {
						_ <- speculative.markCommitted(submission.seq, index).to[IO]

						// Once the proposal is accepted, we can notify the origin of
						// results and additional edges, as well as sending continuations.
						// We can't do this before the proposal is accepted, as
						// - the origin has no visibility into our consensus state
						// - We don't want to start work on the new partition if the current
						//   partition's writes may later be rejected.
						_ <- outputsQueue.offer((submission.outputs, submission.pendingAck))
					} yield ()
				case Left(e) =>
					speculative.discard(submission.seq).to[IO] *>
						// immediately reject, don't go via pendingAcks
						submission.pendingAck.traverse_(_.onCommit(Failure(e)))
			}
		} yield ()).foreverM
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
					ByteString.copyFrom(notification.agg.codec.asAnyF.encode(v))
				},
				failure = notification.failure
			), Metadata()).void.timeout(2.seconds)
		}
	}
	
	private def processOutputsLoop: IO[Nothing] = {
		// TODO: is this OK to do in parallel? I think it's valid for any `hashPartition` logic
		// to be reordered with concurrently-executing eval steps
		Stream.fromQueueUnterminated(outputsQueue)
			.evalFilter { (outputs, _) =>
				outputs.deadline.traverse { deadline =>
					Clock[IO].realTimeInstant.flatMap { now =>
						val keep = deadline.isAfter(now)
						IO.whenA(!keep)(log.debug(s"Dropping outputs for eval with deadline ${deadline}").to[IO])
							.as(keep)
					}
				}.map(_.getOrElse(true))
			}
			.parEvalMapUnordered(MAX_INFLIGHT_ACKS) { (outputs, pendingAck) =>
				// complete any local results
				outputs.localResults.traverse_ { (local, edge, values) =>
					local.completeList(edge, values)
				} *>
				// install all eval receivers
				outputs.registeredEvalSinks.traverse { sink =>
					receivers.running(sink).allocated.map(_._2)
				}.flatMap { releaseEvalSinks =>
					val cleanup = releaseEvalSinks.sequence_
					// then perform remote ops in parallel (continuations and notifications)
					(
						// TODO group by task, then by leader?
						outputs.continuations.traverse_ { cont =>
							clusterClient.invokeGrpc(cont.origin.instanceId) { client =>
								client.continue(EvalContinuation.toProtobuf(cont, outputs.deadline), Metadata())
							}
						},
						
						// TODO group by origin
						outputs.notifications.traverse_ { (origin, notification) => notifyOriginOrLog(origin, notification) }
					).parTupled.guaranteeCase { outcome =>
						pendingAck match {
							case None => outcome match {
									case Outcome.Succeeded(_) => IO.unit
									case _ => cleanup
							}
							case Some(pendingAck) => outcome match {
								// TODO: is delaying until pendingAck useful? Or should we just resolve them here?
								case Outcome.Succeeded(_) => pendingAcks.offer(pendingAck.withRelease(cleanup))
								case Outcome.Errored(t) => pendingAck.onCommit(Failure(t))
								case Outcome.Canceled() => pendingAck.onCommit(Failure(new RuntimeException("Canceled")))
							}
						}
					}
				}
			}
			.compile.drain *> Util.neverReached
	}

	private def fulfilAcksLoop: IO[Nothing] = {
		// Note acks may complete out of order, as some topologies/events will require
		// repartitioning on different tasks.
		Stream.fromQueueUnterminated(pendingAcks)
			.parEvalMapUnordered(MAX_INFLIGHT_ACKS) { pendingAck =>
				// only committed acks make it to this queue, so this is always Success
				pendingAck.onCommit(Success(()))
			}.compile.drain *> Util.neverReached
	}

	private def drainLoop: IO[Nothing] = {
		replog.appliedOffsets
			.evalMap(applied => speculative.markApplied(applied).to[IO])
			.compile.drain *> Util.neverReached
	}
	

	// matched by name to avoid depending on Identity's visibility across packages
	private def subscribers(depot: DepotId): List[Topology[?, ?]] = {
		topologies.topologies.filter(_.builder.source == depot)
	}
}

object ServerTask {
	val MAX_INFLIGHT_ACKS = 50

	private[server] case class Submission(
		seq: Long,
		proposal: Proposal,
		pendingAck: Option[PendingAck],
		outputs: EvalState.Outputs
	)
	
	trait PendingAck {
		def onCommit(committed: Try[Unit]): IO[Unit]
		def release: IO[Unit]
		def withRelease(action: IO[Unit]): PendingAck
	}

	// captures both the client-connected state (promise)
	// plus references to the EvalResults which will receive
	// return values from other partitions
	case class PendingAppendAck(
		topologies: Topologies,
		results: EvalResults,
		reply: Deferred[IO, Try[AckReturns]],
		releaseOpt: Option[IO[Unit]]
	) extends PendingAck {
		def onCommit(committed: Try[Unit]): IO[Unit] = {
			val respond = committed match {
				case Success(()) => for {
					map <- results.await
					acks = AckReturns(map, topologies)
					_ <- reply.complete(Success(acks))
				} yield ()
				case Failure(err) => reply.complete(Failure(err)).void
			}
			respond.guarantee(release)
		}

		def withRelease(action: IO[Unit]): PendingAck = copy(releaseOpt = Some(action))

		def release: IO[Unit] = releaseOpt.sequence_
	}

	case class PendingQueryAck[R](
		results: LocalEvalSink[R],
		reply: Deferred[IO, Try[?]],
		releaseOpt: Option[IO[Unit]]
	) extends PendingAck {
		def onCommit(committed: Try[Unit]): IO[Unit] = {
			val respond = committed match {
				case Success(()) => results.await.flatMap(result => reply.complete(Success(result)))
				case Failure(err) => reply.complete(Failure(err))
			}
			respond.guarantee(release).void
		}

		def withRelease(action: IO[Unit]): PendingAck = copy(releaseOpt = Some(action))
		def release: IO[Unit] = releaseOpt.sequence_
	}

	class EvalFailure(
		val error: Throwable,
		val notifications: List[(Origin, EdgeId)]
	)

	/** One executor per task; its fibers run for the resource's lifetime */
	def resource(
		instanceId: InstanceId,
		task: TaskId,
		topologies: Topologies,
		clusterClient: ClusterClient,
		
		// state
		replog: RepLog,
		speculative: SpeculativeState,
		
		clusterConfig: ClusterConfig,
		taskLeadership: InstanceTaskLeadership,
		evalRouter: IncomingEvalRouter,

		maxInFlight: Int = 16,
	)(using log: Log[SyncIO]): ActiveResource[IO, ServerTask] = {
		ActiveResource(for {
			commands <- Resource.eval(Queue.bounded[IO, TaskCommand[?]](10))
			submissions <- Resource.eval(Queue.bounded[IO, Submission](10))
			outputs <- Resource.eval(Queue.bounded[IO, (EvalState.Outputs, Option[PendingAck])](10))
			pendingAcks <- Resource.eval(Queue.bounded[IO, PendingAck](10))
			serverTask = ServerTask(
				instanceId,
				task,
				clusterConfig,
				speculative,
				clusterClient,
				replog,
				taskLeadership,
				evalRouter,
				topologies,
				new Eval(clusterConfig, log),
				commands,
				submissions,
				outputs,
				pendingAcks
			)
		} yield (serverTask, serverTask.background))
	}
}

