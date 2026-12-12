package corama.server.db

import cats.effect.SyncIO
import corama.*

import cats.effect.Ref
import scala.collection.immutable.TreeMap
import fs2.Stream
import flogger.Log

object InMemoryDb {
	def apply(implicit log: Log[SyncIO]): SyncIO[InMemoryDb] =
		Ref[SyncIO].of(TreeMap.empty[Bytes.Value, Bytes]).map(ref => new InMemoryDb(ref))
}

class InMemoryDb(val ref: Ref[SyncIO, TreeMap[Bytes.Value, Bytes]]) extends Db {
	def get(key: Bytes): SyncIO[Option[Bytes]] = ref.get.map(_.get(Bytes.Value(key)))
	
	def pStateRaw: SyncIO[Map[Bytes.Value, Bytes]] = {
		ref.get.map(_.view.filterKeys { key =>
			!(key.raw.head == Keyspace.Meta)
		}.toMap)
	}

	def scanFrom(prefix: Bytes, start: Option[Bytes]): Stream[SyncIO, (Bytes, Bytes)] = {
		Stream.eval(ref.get).flatMap { state =>
			val startKey = start.fold(Bytes.Value(prefix))(s => Bytes.Value(prefix ++ s))
			val pairIter = state.rangeFrom(startKey).iterator.takeWhile(_._1.raw.startsWith(prefix))
			Stream.fromIterator[SyncIO](pairIter, chunkSize=16).map { (k,v) =>
				(k.raw, v)
			}
		}
	}

	def write(updates: Seq[(Bytes, Option[Bytes])]): SyncIO[Unit] = {
		ref.update { state =>
			updates.foldLeft(state) { (acc, up) =>
				acc.updatedWith(Bytes.Value(up._1))(_ => up._2)
			}
		}
	}
}
