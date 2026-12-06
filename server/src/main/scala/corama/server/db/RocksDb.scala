package corama.server.db

import cats.effect.*
import cats.effect.kernel.Resource
import corama.Bytes
import fs2.Stream
import corama._

import cats.*
import scala.util.Try
import org.rocksdb

final class RocksDb private (val client: rocksdb.RocksDB) extends Db {
	import org.rocksdb.*

	def get(key: Bytes): SyncIO[Option[Bytes]] = SyncIO(Option(client.get(key)))

	/** Atomic batched write, fsynced — one WAL fsync spans the whole batch. */
	def write(updates: Seq[(Bytes, Option[Bytes])]): SyncIO[Unit] = SyncIO {
		val writeOptions = new rocksdb.WriteOptions()
		val batch = new rocksdb.WriteBatch()
		try {
			updates.foreach { case (key, value) =>
				value.fold(batch.delete(key))(batch.put(key, _))
			}
			client.write(writeOptions, batch)
		} finally {
			batch.close()
			writeOptions.close()
		}
	}

	def close: SyncIO[Unit] = SyncIO(client.close())

	def iteratorR = Resource.fromAutoCloseable(IO.delay(client.newIterator()))

	override def scanFrom(prefix: Bytes, start: Option[Bytes]): Stream[SyncIO, (Bytes, Bytes)] = {
		val startKey = start.fold(prefix)(suffix => prefix ++ suffix)
		scanFrom(startKey).takeWhile { case (k, _) => k.startsWith(prefix) }
	}

	private def scanFrom(start: Bytes): Stream[SyncIO, (Bytes, Bytes)] = {
		Stream.resource(Resource.fromAutoCloseable(SyncIO(client.newIterator()))).flatMap { it =>
			Stream.exec(SyncIO(it.seek(start))) ++
				Stream.unfoldEval(it) { it =>
					SyncIO {
						if (it.isValid) {
							val kv = (it.key(), it.value())
							it.next()
							Some((kv, it))
						} else {
							it.status() // throws on iterator error
							None
						}
					}
				}
		}
	}

	// private def scanFromPrefix(it: RocksIterator, prefix: Bytes, startKey: Bytes): Stream[IO, (Bytes, Bytes)] = {
	// 	val setup = IO.delay(it.seek(startKey))
	// 	val next = IO.defer {
	// 		if (it.isValid()) { // points at an entry
	// 			val key = it.key()
	// 			if (key.startsWith(prefix)) {
	// 				val value = it.value()
	// 				it.next()
	// 				IO.pure(Some((key, value)))
	// 			} else {
	// 				IO.pure(None) // end of prefix
	// 			}
	// 		} else {
	// 			// !isValid, either we reached end of DB (None) or there was an error
	// 			IO.fromTry(Try(it.status())).as(None)
	// 		}
	// 	}
	// 	Stream.exec(setup) ++ Stream.repeatEval(next).unNoneTerminate
	// }

	def put(key: Bytes, value: Option[Bytes]): IO[Unit] = IO.delay {
		value.fold(client.delete(key))(value => client.put(key, value))
	}
}

object RocksDb {
	private[corama] def apply(path: String): Resource[SyncIO, RocksDb] = {
		optionsR.flatMap { options =>
			options.setCreateIfMissing(true)
			Resource.make(applyF(path, options))(_.close)
		}
	}

	private def applyF(
		path: String,
		options: rocksdb.Options,
	): SyncIO[RocksDb] =
		SyncIO.delay(rocksdb.RocksDB.loadLibrary()) *>
			SyncIO.delay(rocksdb.RocksDB.open(options, path))
			.map(new RocksDb(_))

	def optionsR: Resource[SyncIO, rocksdb.Options] = Resource.fromAutoCloseable(SyncIO.delay(new rocksdb.Options()))
}

