package corama.server

import cats.Eq
import cats.syntax.all.*
import corama.*
import corama.internal.HexId
import cats.effect.std.Random
import cats.effect.SyncIO
import cats.Order

/**
	* An environment is one *instance* of a topology execution, mapping vars to values.
	* A node maps one environment to 0..n environments — `Each` gives
	* one, `Filter` gives zero or one, `Explode` gives n.
	*
	* Continuing execution on a different node does not require any waiting on the source.
	* The evaluation is handed off, and any acknowledgement is routed to the original
	* requestor, not any of the intermediate nodes which played a part.
	*/
type Env = Env.Impl
object Env {
	def apply(map: Map[VarId, Any]): Impl = map

	val empty: Env = Map.empty

	opaque type Impl = Map[VarId, Any]
	extension (i: Impl) {
		inline def toList: List[(VarId, Any)] = i.toList
		inline def getOrThrow(key: VarId): Any = {
			if (key.id < 0) {
				Var.getVirtual(key)
			} else {
				i(key)
			}
		}
		inline def updated(key: VarId, value: Any): Env = i.updated(key, value)
	}
}

case class LogIndex(value: Long) {
	def next: LogIndex = LogIndex(value + 1)
}
object LogIndex {
	val initial = LogIndex(-1)
	implicit val ordering: Ordering[LogIndex] = Ordering.by(_.value)
	implicit val order: Order[LogIndex] = Order.by(_.value)
	implicit val eq: Eq[LogIndex] = Eq.by(_.value)
}

// a log index represents a batch of changes, the offset represents a specific append within this index
case class AppendIndex(index: LogIndex, appendOffset: Int)

// There are `n` tasks in an `n` node setup.
// Each task is also replicated to 3 nodes (leader + 2)
case class TaskId(id: Int)
object TaskId {
	implicit val eq: Eq[TaskId] = Eq.fromUniversalEquals
	implicit val ord: Order[TaskId] = Order.by(_.id)
}

case class PStateUpdate(key: PStateKey, value: Option[Bytes])

case class DepotAppend(value: Bytes)
case class DepotAppends(id: DepotId, updates: Seq[Partitioned[DepotAppend]])

case class ReplicationUpdate(
	depotAppends: Seq[DepotAppends],
	pstateUpdates: Seq[PStateUpdate],
	completedOffset: Option[LogIndex]
)

object ReplicationUpdate {
	val empty = ReplicationUpdate(Nil, Nil, None)
}

// EvalId is dynamically minted each time we perform a fanout
case class EvalId(id: Long) extends HexId {
	override def toString(): String = s"EvalId($hex)"
}

object EvalId {
	def generate(using rand: Random[SyncIO]): SyncIO[EvalId] = rand.nextLong.map(EvalId.apply)
}

case class Partitioned[A](partition: PartitionId, value: A)

case class Indexed[A](logIndex: LogIndex, value: A)
