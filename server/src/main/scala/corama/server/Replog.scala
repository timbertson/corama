package corama.server

import cats.syntax.all.*
import awry.syntax.*
import cats.effect.IO
import cats.effect.SyncIO
import cats.effect.kernel.Ref
import cats.effect.std.Queue
import corama.InstanceId
import corama.error.ApiError
import flogger.IOLogging
import flogger.Log
import fs2.Stream

trait RepLog {
	def submit(id: ProposalId, update: ReplicationUpdate): IO[PendingProposal]
}

/** The in-memory backend: propose appends to a `Ref`-held log and completes
	* once committed.
	* TODO: should onApply be a hook, or bake it into an in-memory version
	* of pstate/dpots?
	* TODO: implement InMemoryStateMachine + db
	*/
final class InMemoryRepLog(
	instanceId: InstanceId,
	group: InMemoryGroup,
	onApply: (LogIndex, ReplicationUpdate) => IO[Unit],
	applyDelay: IO[Unit],
	pendingApply: Queue[IO, (LogIndex, ReplicationUpdate)],
	appliedOffsetsQueue: Queue[IO, LogIndex],
)(using log: Log[SyncIO]) extends RepLog with IOLogging {
	private val logRef = Ref.unsafe[IO, Vector[(LogIndex, ReplicationUpdate)]](Vector.empty)
	private val appliedRef = Ref.unsafe[IO, LogIndex](LogIndex(0))
	private val taskLeadership = group.leadership(instanceId)

	private def requireLeader: IO[Unit] = taskLeadership.currentLeader.flatMap { leader =>
		log.debug("checking leader").to[IO] *> (
		IO.raiseUnless(leader.contains_(instanceId))(ApiError.notLeader(leader))
			.withContext(s"InMemoryRepLog.requireLeader on instance ${instanceId}")
		)
	}

	// TODO: reuse OpenBatch handling from ratis backend
	// TODO: the returned proposal is always already completed
	def submit(id: ProposalId, update: ReplicationUpdate): IO[PendingProposal] = {
		(for {
			_ <- requireLeader
			entries <- logRef.get
			index = LogIndex(entries.size)
			_ <- logRef.update(_.appended(index -> update))
			_ <- pendingApply.offer(index -> update)
		} yield new PendingProposal(id, IO.pure(Right(index)))).withContext(s"submit(${id}, ...)")
	}

	def applyLoop: IO[Nothing] = pendingApply.take.flatMap { (index, update) =>
		for {
			_ <- applyDelay
			_ <- onApply(index, update) // expose to tests
			_ <- appliedRef.set(index)
			_ <- appliedOffsetsQueue.offer(index)
		} yield ()
	}.foreverM

	def appliedOffsets: Stream[IO, LogIndex] = {
		Stream.fromQueueUnterminated(appliedOffsetsQueue)
	}
}

object RepLog {
	def inMemory(
		instanceId: InstanceId,
		group: InMemoryGroup,
		onApply: (LogIndex, ReplicationUpdate) => IO[Unit] = (_, _) => IO.unit,
		applyDelay: IO[Unit] = IO.unit,
	)(using Log[SyncIO]): IO[InMemoryRepLog] = {
		for {
			pendingApply <- Queue.unbounded[IO, (LogIndex, ReplicationUpdate)]
			offsets <- Queue.unbounded[IO, LogIndex]
		} yield new InMemoryRepLog(instanceId, group, onApply, applyDelay, pendingApply, offsets)
	}
}
