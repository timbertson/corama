package corama.server

import cats.syntax.all.*
import cats.effect.IO
import corama.error.ApiError
import corama.error.ErrorTag.NotLeader
import algebra.Order

class PendingProposal(
	val id: ProposalId,
	val committedEither: IO[Either[NotLeader, LogIndex]]
) {
	def committed: IO[LogIndex] = committedEither.flatMap { result =>
		IO.fromEither(result.leftMap(tag => ApiError(tag)))
	}
}
// 	val id: ProposalId,
// 	val ctx: A,
// 	val result: Ref[SyncIO, LogIndex],
// 	val await: IO[Either[NotLeader, LogIndex]],
// )

// object PendingProposal {
// 	implicit def order[A]: Order[PendingProposal[A]] = Order.by(_.id.seqNo)
// 	implicit def ordering[A]: Ordering[PendingProposal[A]] = order.toOrdering
// }

case class ProposalId(seqNo: Long /* callId in ratis client request */)
object ProposalId {
	implicit val order: Order[ProposalId] = Order.by(_.seqNo)
	implicit val ordering: Ordering[ProposalId] = order.toOrdering
}
