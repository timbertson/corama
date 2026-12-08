package corama.server.db

import cats.syntax.all.*
import corama.server.*
import fs2.Stream
import cats.effect.*
import cats.*
import corama.Codec
import corama.Bytes
import corama.server.ReplicationUpdate
import corama.server.db.Keyspace.DepotAppendsValue

object Keyspace {
	private [server] val Depot = 'D'.toByte
	private [server] val PStateKv = 'K'.toByte
	private [server] val PStateSet = 'S'.toByte
	private [server] val Meta = 'M'.toByte

	private def metaKey(name: String): Bytes = Codec.encode((Meta, name))

	type DepotAppendsValue = Seq[DepotAppends]

	def depotAppendsKey(index: LogIndex): Bytes =
		Codec.encode((Depot, index))

	def depotAppendsEntry(index: LogIndex, appends: DepotAppendsValue): (Bytes, Option[Bytes]) =
		depotAppendsKey(index) -> Some(Codec.encode(appends))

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

	def readAppends(logIndex: LogIndex): SyncIO[Seq[DepotAppends]] = {
		get(Keyspace.depotAppendsKey(logIndex)).flatMap { maybeBytes =>
			SyncIO.fromTry(maybeBytes.toSeq.flatTraverse { bytes =>
				Codec.decode(implicitly[Codec[DepotAppendsValue]], bytes)
			})
		}
	}

	def writeUpdates(update: ReplicationUpdate, logIndex: LogIndex): SyncIO[Unit] = {
		update match {
			case ReplicationUpdate(depotAppends, pstateUpdates, completedOffset) => {
				val depotWrites = Option.when(depotAppends.nonEmpty) {
					Keyspace.depotAppendsEntry(logIndex, depotAppends)
				}
				val pstateWrites = pstateUpdates.map(up => up.key.raw.raw -> up.value)
				val replicatedOffsetWrite = Keyspace.replicatedOffsetKey -> Some(Codec.encode(logIndex))
				val completedOffsetWrites = completedOffset.fold(Vector.empty[Db.KvWrite]) { completedOffset =>
					Vector(Keyspace.completedOffsetKey -> Some(Codec.encode(completedOffset)))
				}
				write((depotWrites.toVector ++ pstateWrites ++ completedOffsetWrites).toVector :+ replicatedOffsetWrite)
			}
		}
	}
}
