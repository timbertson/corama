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

trait StateMachine {
	val base: StateMachineLogic
	def db: Db
	val waiterContexts: ProposalContexts[AppendWaiters] = base.waiterContexts
	val viewContexts: ProposalContexts[ReplicationUpdate] = base.viewContexts
	val offsetTracker: OffsetTracker = base.offsetTracker

	// infinite stream of appends which are persisted but not yet evaluated
	def incompleteAppends: Stream[IO, Indexed[List[DepotAppends]]] = base.incompleteAppends(db)
}

object StateMachine {
	def inMemory(taskId: TaskId, proposerClientId: ClientId): IO[InMemoryStateMachine] = {
		InMemoryDb.apply.to[IO].flatMap { db =>
			StateMachineLogic(taskId, proposerClientId).map(new InMemoryStateMachine(db, _))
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
	val completed: SignallingRef[IO, LogIndex],
	val replicated: SignallingRef[IO, LogIndex],
) {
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

	def incompleteAppends(db: Db): Stream[IO, Indexed[List[DepotAppends]]] = {
		incompleteAppendIndexes.evalMap { index =>
			// TODO: extract all appends for a given log index...
			IO.pure(Indexed(index, Nil))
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

	// def query(db: Db, request: Message): CompletableFuture[Message] = {
	// 	if (request.size() === 0) {
	// 		// used for initializing group membership
	// 		CompletableFuture.completedFuture(Message.EMPTY)
	// 	} else {
	// 		// TODO: linearizable reads need readIndex; this reads local state.
	// 		val offset = db.get(Keyspace.replicatedOffsetKey).unsafeRunSync()
	// 			.flatMap(Codec.forLong.decode(_).toOption)
	// 			.getOrElse(0L)

	// 		val result = Message.valueOf(ByteBuffer.wrap(Codec.forLong.encode(offset)))
	// 		CompletableFuture.completedFuture(result)
	// 	}
	// }

	def init(db: Db): IO[Unit] = {
		for {
			completedIndex <- offsetAt(db, Keyspace.completedOffsetKey).to[IO]
			replicatedIndex <- offsetAt(db, Keyspace.replicatedOffsetKey).to[IO]
			_ <- offsetTracker.replace(OffsetState.from(completedIndex.value)).to[IO]
			_ <- replicated.set(replicatedIndex)
			_ <- completed.set(completedIndex)
		} yield ()
	}

	private def offsetAt(db: Db, key: Bytes): SyncIO[LogIndex] = {
		db.get(key).map { maybeBytes =>
			LogIndex(maybeBytes.flatMap(Codec.forLong.decode(_).toOption)
				.getOrElse(0L))
		}
	}

	def notifyNotLeader(ids: Seq[ProposalId]): SyncIO[Unit] = {
		waiterContexts.discardProposals(ids) *>
		viewContexts.discardProposals(ids)
	}

	def applyTransaction(
		db: Db,
		logIndex: LogIndex,
		requestClientId: ClientId,
		proposalId: ProposalId,
		update: ReplicationUpdate
	): IO[Unit] = {
		val sync = for {
			_ <- db.writeUpdates(update, logIndex.value)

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
	def apply(taskId: TaskId, proposerClientId: ClientId): IO[StateMachineLogic] = {
		for {
			waiterContexts <- ProposalContexts[ServerTask.AppendWaiters].to[IO]
			viewContexts <- ProposalContexts[ReplicationUpdate].to[IO]
			offsetTracker <- OffsetTracker.apply.to[IO]
			replicated <- SignallingRef[IO].of(LogIndex.initial)
			completed <- SignallingRef[IO].of(LogIndex.initial)
		} yield new StateMachineLogic(
			taskId,
			proposerClientId,
			waiterContexts,
			viewContexts,
			offsetTracker,
			replicated,
			completed
		)
	}
}
