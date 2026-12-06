package corama.server.ratis

import corama.server.*
import cats.effect.IO
import corama.*
import flogger.IOLogging
import flogger.Log
import org.apache.ratis.protocol.exceptions.NotLeaderException
import cats.effect.SyncIO
import java.util.concurrent.CompletableFuture
import org.apache.ratis.protocol.RaftClientReply
import corama.error.ErrorTag.NotLeader

final class RatisRepLog(
	proposer: LocalProposer,
)(using Log[SyncIO]) extends RepLog with IOLogging {
	// val proposerClientId = proposer.clientId

	override def submit(id: ProposalId, update: ReplicationUpdate): IO[PendingProposal] = {
		IO.delay {
			val future = proposer.propose(id, ServerCodecs.replicationUpdate.encode(update).array)
			new PendingProposal(id, wrapFuture(future))
		}.to[IO]
	}

	private def wrapFuture(fut: CompletableFuture[RaftClientReply]): IO[Either[NotLeader, LogIndex]] = {
		IO.fromCompletableFuture(IO.pure(fut))
			.map(reply => Right(LogIndex(reply.getLogIndex())))
				// TODO: leader hint?
			.recover { case e: NotLeaderException => Left(NotLeader(None)) }
	}
}
