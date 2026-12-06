package corama.server.db

import corama.server.*
import fs2.Stream
import cats.effect.*
import cats.*
import corama.Codec
import corama.Bytes
import corama.server.ReplicationUpdate
import corama.PartitionId
import corama.DepotId

object Keyspace {
	private [server] val Depot = 'D'.toByte
	private [server] val PStateKv = 'K'.toByte
	private [server] val PStateSet = 'S'.toByte
	private [server] val Meta = 'M'.toByte

	private def lenPrefixed(s: String): Bytes = {
		val raw = Codec.forString.encode(s)
		Codec.forInt.encode(raw.length) ++ raw
	}

	private def metaKey(name: String): Bytes = Array(Meta) ++ lenPrefixed(name)

	/** One depot key per appended record. A single replog entry may append several
		* records to the same depot; they get successive `sub` indices, so scanning the
		* prefix by (index, sub) yields append order
		*/
	def depotKey(partition: PartitionId, id: DepotId, index: Long, sub: Int): Bytes =
		Array(Depot) ++ Codec.forInt.encode(partition.id) ++ lenPrefixed(id.value) ++ Codec.forLong.encode(index) ++ Codec.forInt.encode(sub)

	// there are two meta offsets:
	// replicated: committed appends
	// completed: fully executed appends - i.e. the side effects have been executed
	val replicatedOffsetKey: Bytes = metaKey("replicated")
	def completedOffsetKey: Bytes = metaKey("completed")
}

object Db {
	type KvWrite = (Bytes, Option[Bytes])
}

trait Db {
	def get(key: Bytes): SyncIO[Option[Bytes]]

	def scanFrom(prefix: Bytes, start: Option[Bytes]): Stream[SyncIO, (Bytes, Bytes)]

	def write(updates: Seq[(Bytes, Option[Bytes])]): SyncIO[Unit]

	def writeUpdates(update: ReplicationUpdate, logIndex: Long): SyncIO[Unit] = {
		update match {
			case ReplicationUpdate(depotAppends, pstateUpdates, completedOffset) => {
				val depotWrites = depotAppends.flatMap { case DepotAppends(id, appends) =>
					appends.zipWithIndex.map { case (Partitioned(partitionId, DepotAppend(value)), sub) =>
						Keyspace.depotKey(partitionId, id, logIndex, sub) -> Some(value)
					}
				}
				val pstateWrites = pstateUpdates.map(up => up.key.raw.raw -> up.value)
				val replicatedOffsetWrite = Keyspace.replicatedOffsetKey -> Some(Codec.forLong.encode(logIndex))
				val completedOffsetWrites = completedOffset.fold(Vector.empty[Db.KvWrite]) { completedOffset =>
					Vector(Keyspace.completedOffsetKey -> Some(Codec.forLong.encode(completedOffset.value)))
				}
				write((depotWrites ++ pstateWrites ++ completedOffsetWrites).toVector :+ replicatedOffsetWrite)
			}
		}
	}
}
