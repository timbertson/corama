package corama.server

import fs2.Stream
import cats.effect.SyncIO
import cats.effect.IO
import cats.syntax.all.*
import corama.Bytes
import corama.Codec
import corama.server.*
import corama.server.db.*
import org.apache.ratis.protocol.ClientId

import corama.server.ServerTask.AppendWaiters
import fs2.concurrent.SignallingRef
import flogger.Log
import flogger.SyncLogging

trait StateMachine {
	val base: StateMachineLogic
	def db: Db
	val waiterContexts: ProposalContexts[AppendWaiters] = base.waiterContexts
	val viewContexts: ProposalContexts[ReplicationUpdate] = base.viewContexts
	val offsetTracker: OffsetTracker = base.offsetTracker

	// infinite stream of appends which are persisted but not yet evaluated
	def incompleteAppends: Stream[IO, Indexed[Seq[DepotAppends]]] = base.incompleteAppends(db)
}

object StateMachine {
	def inMemory(taskId: TaskId, proposerClientId: ClientId)(using log: Log[SyncIO]): IO[InMemoryStateMachine] = {
		InMemoryDb.apply.to[IO].flatMap { db =>
			StateMachineLogic(taskId, proposerClientId).map(new InMemoryStateMachine(db, _))
		}.flatMap { stateMachine =>
			stateMachine.base.init(stateMachine.db).as(stateMachine)
		}
	}

	class InMemoryStateMachine(val db: Db, val base: StateMachineLogic) extends StateMachine
}

class StateMachineLogic(
	val task: TaskId,
	val proposerClientId: ClientId,
	val waiterContexts: ProposalContexts[ServerTask.AppendWaiters],
	val viewContexts: ProposalContexts[ReplicationUpdate],
	val offsetTracker: OffsetTracker,
	val isLeaderRef: SignallingRef[IO, Boolean],
	val completed: SignallingRef[IO, LogIndex],
	val replicated: SignallingRef[IO, LogIndex],
)(using log: Log[SyncIO]) extends SyncLogging {

	// infinite stream of appends which are replicated but not yet completed
	// (fully evaluated). The timeline is:
	// --------- |completed|----------|replicated|( ... proposed)
	// Every emitted item has index > completed and <= replicated
	def incompleteAppendIndexes: Stream[IO, LogIndex] = {

		Stream.eval(completed.get).flatMap { initialCompleted =>
			// TODO: is there something more efficient than unfoldEval?
			Stream.unfoldEval(initialCompleted) { (lastComplete) =>
				emitWhenIncomplete(lastComplete.next).map { emitted => Some((emitted, emitted)) }
			}
		}
	}

	def incompleteAppends(db: Db): Stream[IO, Indexed[Seq[DepotAppends]]] = {
		incompleteAppendIndexes.evalMap { index =>
			db.readAppends(index).map(Indexed(index, _)).to[IO]
		}
	}

	private def emitWhenIncomplete(candidate: LogIndex): IO[LogIndex] = {
		replicated.get.flatMap { currentReplicated =>
			if (currentReplicated < candidate) {
				// wait for replication to advance up to (or past) candidate
				replicated.waitUntil(_ >= candidate) *> emitWhenIncomplete(candidate)
			} else {
				completed.get.flatMap { currentCompleted =>
					if (candidate <= currentCompleted) {
						// we fell behind completed, advance to completed+1
						emitWhenIncomplete(currentCompleted.next)
					} else {
						// TODO: emit many at a time? We should be careful that
						// we still skip if we fall behind completed
						IO.pure(candidate)
					}
				}
			}
		}
	}

	def init(db: Db): IO[Unit] = {
		for {
			completedIndex <- offsetAt(db, Keyspace.completedOffsetKey).to[IO]
			replicatedIndex <- offsetAt(db, Keyspace.replicatedOffsetKey).to[IO]
			_ <- log.info(s"Initialized state machine with completed:$completedIndex and replicated:$replicatedIndex").to[IO]
			_ <- offsetTracker.replace(OffsetState.from(completedIndex.value)).to[IO]
			_ <- replicated.set(replicatedIndex)
			_ <- completed.set(completedIndex)
		} yield ()
	}

	private def offsetAt(db: Db, key: Bytes): SyncIO[LogIndex] = {
		db.get(key).map { maybeBytes =>
			maybeBytes
				.flatMap(Codec.decode(LogIndex.codec, _).toOption)
				.getOrElse(LogIndex.initial)
		}
	}

	def notifyLeaderReady: IO[Unit] = isLeaderRef.set(true)

	def notifyNotLeader(ids: Seq[ProposalId]): IO[Unit] = {
		waiterContexts.discardProposals(ids).to[IO] *>
		viewContexts.discardProposals(ids).to[IO] *>
		isLeaderRef.set(false)
	}

	def applyTransaction(
		db: Db,
		logIndex: LogIndex,
		requestClientId: ClientId,
		proposalId: ProposalId,
		update: ReplicationUpdate
	): IO[Unit] = {
		val isProposer = proposerClientId == requestClientId
		val sync = for {
			_ <- log.debug(s"Applying ${logIndex} from ${
				if (isProposer) { "self" } else { requestClientId.toString }
			}::${proposalId.seqNo}\n${update}")
			_ <- db.writeUpdates(update, logIndex)

			// view proposals: no need for log index, only local proposals exist
			// append proposals: associate with log index because evaluation is driven
			// by stored results, which only contain index (not client request)
			_ <- if (proposerClientId == requestClientId) {
				viewContexts.discardUpToIncluding(proposalId) *>
				waiterContexts.associate(proposalId, logIndex)
			} else (SyncIO.unit)
		} yield ()
		sync.to[IO] *> {
			// update indexes
			replicated.set(logIndex) *>
			update.completedOffset.traverse_(completed.set)
		}
	}
}

object StateMachineLogic {
	def apply(taskId: TaskId, proposerClientId: ClientId)(using log: Log[SyncIO]): IO[StateMachineLogic] = {
		for {
			waiterContexts <- ProposalContexts[ServerTask.AppendWaiters](using log.addContext("type" -> "waiters")).to[IO]
			viewContexts <- ProposalContexts[ReplicationUpdate](using log.addContext("type" -> "view")).to[IO]
			offsetTracker <- OffsetTracker.apply.to[IO]
			isLeaderRef <- SignallingRef[IO].of(false)
			replicated <- SignallingRef[IO].of(LogIndex.initial)
			completed <- SignallingRef[IO].of(LogIndex.initial)
		} yield new StateMachineLogic(
			taskId,
			proposerClientId,
			waiterContexts,
			viewContexts,
			offsetTracker,
			isLeaderRef,
			completed = completed,
			replicated = replicated,
		)
	}
}
