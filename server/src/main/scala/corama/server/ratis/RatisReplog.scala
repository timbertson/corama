package corama.server.ratis

import corama.server.*
import cats.effect.IO
import corama.*
import flogger.SyncIOLogging
import flogger.Log
import fs2.Stream
import org.apache.ratis.protocol.exceptions.NotLeaderException
import cats.effect.SyncIO
import corama.error.ApiError

final class RatisRepLog(
	proposer: LocalProposer,
	stateMachine: StateMachine,
)(using Log[SyncIO]) extends RepLog with SyncIOLogging {
	def submit(update: ReplicationUpdate): IO[Proposal] = {
		IO.pure {
			Proposal(IO.fromCompletableFuture {
				IO.delay {
					proposer.propose(ServerCodecs.replicationUpdate.encode(update).array)
				}
			}.map(reply => LogIndex(reply.getLogIndex))
				// TODO: leader hint
				.adaptError { case e: NotLeaderException => ApiError.notLeader(None) }
			)
		}
	}

	def appliedOffsets: Stream[IO, LogIndex] = stateMachine.appliedOffsets.changes.discrete
}
