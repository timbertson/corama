package corama.server

import cats.effect.SyncIO
import corama.*
import corama.server.*

final class SpeculativeState(
	base: PStateView,
	pending: ProposalContexts[ReplicationUpdate]
) {
	def append(id: ProposalId, update: ReplicationUpdate): SyncIO[Unit] = {
		pending.add(id, update)
	}

	def snapshot: SyncIO[ViewSnapshot] = {
		pending.ref.get.map { pending =>
			val updates = pending.values.flatMap(_.ctx.pstateUpdates).map { v =>
				v.key -> v.value
			}.toMap
			new ViewSnapshot(base, updates)
		}
	}
}
