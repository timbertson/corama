package corama.server

import cats.effect.IO

trait RepLog {
	def submit(id: ProposalId, update: ReplicationUpdate): IO[PendingProposal]
}
