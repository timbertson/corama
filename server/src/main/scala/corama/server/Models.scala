package corama.server

import cats.Eq
import cats.syntax.all.*
import corama.*
import corama.internal.HexId
import cats.effect.std.Random
import cats.effect.SyncIO
import cats.Order
import corama.internal.HexString
import cats.Show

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
	implicit val codec: Codec[LogIndex] = Codec.via[LogIndex, Long](_.value)(LogIndex.apply)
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

case class PStateUpdate(key: PStateKey, value: Option[Bytes]) {
	import Bytes.eqInstance
	import Bytes.show
	override def toString(): String = s"PStateUpdate($key, ${Show[Option[Bytes]].show(value)})"
	override def equals(obj: Any): Boolean = obj match {
		case other: PStateUpdate => other.key == key && value === other.value
		case _ => false
	}
}
object PStateUpdate {
	implicit val codec: Codec[PStateUpdate] =
		Codec.via[PStateUpdate, (PStateKey, Option[Bytes])](p => (p.key, p.value)) { case (key, value) => PStateUpdate(key, value) }
}

case class DepotAppend(value: Bytes) {
	override def equals(obj: Any): Boolean = obj match {
		case other: DepotAppend => Bytes.eq(value, other.value)
		case _ => false
	}

	override def toString(): String = s"DepotAppend(${HexString.slowDebug(value)})"
}
object DepotAppend {
	implicit val codec: Codec[DepotAppend] = Codec.via[DepotAppend, Bytes](_.value)(DepotAppend.apply)
}

case class DepotAppends(id: DepotId, updates: Seq[Partitioned[DepotAppend]])
object DepotAppends {
	implicit val codec: Codec[DepotAppends] =
		Codec.via[DepotAppends, (DepotId, Seq[Partitioned[DepotAppend]])]
			(d => (d.id, d.updates))
			{ case (id, values) => DepotAppends(id, values) }
}

case class ReplicationUpdate(
	depotAppends: Seq[DepotAppends],
	pstateUpdates: Seq[PStateUpdate],
	completedOffset: Option[LogIndex]
) {
	def nonEmpty: Boolean = (
		depotAppends.nonEmpty ||
		pstateUpdates.nonEmpty ||
		completedOffset.nonEmpty
	)
}

object ReplicationUpdate {
	val empty = ReplicationUpdate(Nil, Nil, None)

	implicit val codec: Codec[ReplicationUpdate] = (
		Codec.via[ReplicationUpdate, (Seq[DepotAppends], Seq[PStateUpdate], Option[LogIndex])]
			(r => (r.depotAppends, r.pstateUpdates, r.completedOffset))
			{ case (depotAppends, pstateUpdates, completedOffset) => ReplicationUpdate(depotAppends, pstateUpdates, completedOffset) }
	)
}

// EvalId is dynamically minted each time we perform a fanout
case class EvalId(id: Long) extends HexId {
	override def toString(): String = s"EvalId($hex)"
}

object EvalId {
	def generate(using rand: Random[SyncIO]): SyncIO[EvalId] = rand.nextLong.map(EvalId.apply)
}

case class Partitioned[A](partition: PartitionId, value: A)
object Partitioned {
	implicit def codec[A: Codec]: Codec[Partitioned[A]] = Codec.via[Partitioned[A], (PartitionId, A)]
		(p => (p.partition, p.value))
		{ case (partition, value) => Partitioned(partition, value) }
}

case class Indexed[A](logIndex: LogIndex, value: A)
