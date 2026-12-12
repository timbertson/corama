package corama.server

import cats.syntax.all.*
import cats.effect.kernel.Ref
import cats.effect.SyncIO
import cats.Order
import scala.collection.immutable.TreeMap
import flogger.Log
import flogger.SyncLogging

case class ProposalContext[A](id: ProposalId, ctx: A, committedIndex: Option[LogIndex]) {
	def committed(index: LogIndex) = copy(committedIndex = Some(index))
}

object ProposalContext {
	implicit def order[A]: Order[ProposalContext[A]] = Order.by(_.id.seqNo)
	implicit def ordering[A]: Ordering[ProposalContext[A]] = order.toOrdering
}

// Proposals are ordered by ID because that's known upfront - LogIndex
// is not known until later.
class ProposalContexts[A](val ref: Ref[SyncIO, TreeMap[ProposalId, ProposalContext[A]]])(using log: Log[SyncIO]) extends SyncLogging {
	def add(id: ProposalId, ctx: A): SyncIO[Unit] = {
		log.debug(s"adding $id") *>
		ref.update(_.updated(id, ProposalContext(id, ctx, None)))
	}

	// Associates a proposal with its committed log index
	def associate(id: ProposalId, logIndex: LogIndex): SyncIO[Unit] = {
		ref.update { map =>
			map.updatedWith(id) { existing =>
				log.debug(s"associating $id ($existing) with $logIndex").unsafeRunSync()
				existing.map(_.committed(logIndex))
			}
		}
	}

	def remove(logIndex: LogIndex): SyncIO[Option[A]] = {
		// TODO: faster lookup?
		ref.modify { map =>
			val found = map.find(_._2.committedIndex.contains_(logIndex))
			log.debug(s"removed $logIndex entry: ${found}").unsafeRunSync()
			found.fold((map, None)) { found =>
				(map.removed(found._2.id), Some(found._2.ctx))
			}
		}
	}
	
	// used on mass rejection from StateMachine
	def discardProposals(ids: Seq[ProposalId]): SyncIO[Unit] = {
		ref.update { _.removedAll(ids) }
	}

	// drops all uncommitted and committed proposals with LogIndex <= committed.
	// All uncommitted proposals prior to this (represented by a lower ProposalId)
	// will be dropped.
	// If there are no committed proposals, this method changes nothing
	// def discardUpToIncluding(limit: LogIndex): SyncIO[Unit] = {
	// 	ref.update { map =>
	// 		// TODO: is there a more concise way to put this that's just as efficient?
	// 		def findLoop(remaining: TreeMap[ProposalId, ProposalContext[A]]): TreeMap[ProposalId, ProposalContext[A]] = {
	// 			remaining.headOption match {
	// 				case None => map // no modification, we never found a committed proposal
	// 				case Some((id, ctx)) => {
	// 					if (ctx.committedIndex.isDefined) {
	// 						dropLoop(remaining)
	// 					} else {
	// 						findLoop(remaining.tail)
	// 					}
	// 				}
	// 			}
	// 		}

	// 		def dropLoop(remaining: TreeMap[ProposalId, ProposalContext[A]]): TreeMap[ProposalId, ProposalContext[A]] = {
	// 			remaining.headOption match {
	// 				case None => remaining
	// 				case Some((id, ctx)) => {
	// 					ctx.committedIndex match {
	// 						case None => dropLoop(remaining.tail)
	// 						case Some(index) => {
	// 							if (index < limit) {
	// 								dropLoop(remaining.tail)
	// 							} else if (index === limit) {
	// 								remaining.tail // drop and stop looking
	// 							} else {
	// 								remaining // head is after logIndex, keep it and stop looking
	// 							}
	// 						}
	// 					}
	// 				}
	// 			}
	// 		}
			
	// 		findLoop(map)
	// 	}
	// }

	// cleanup after commited proposals have been fully handled
	def discardUpToIncluding(id: ProposalId): SyncIO[Unit] = {
		ref.update { map =>
			map.dropWhile(_._1 < id)
		}
	}
}

object ProposalContexts {
	def apply[A](using log: Log[SyncIO]): SyncIO[ProposalContexts[A]] =
		Ref[SyncIO].of[TreeMap[ProposalId, ProposalContext[A]]](TreeMap.empty).map { ref =>
			new ProposalContexts(ref)
		}
}
