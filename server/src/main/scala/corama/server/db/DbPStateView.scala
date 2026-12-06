package corama.server.db

import corama.Bytes
import corama.server.*
import cats.effect.SyncIO
import fs2.Stream

class DbPStateView(db: Db) extends PStateView {
	override def get(key: PStateKey) = {
		db.get(key.raw.raw)
	}

	// scanning a pstate set means taking just the suffix of the key
	override def scanFrom(prefix: PStateKey, start: Option[Bytes]): Stream[SyncIO, Bytes] = {
		val prefixRaw = prefix.raw.raw
		db.scanFrom(prefix.raw.raw, start).map { (k,_) =>
			k.drop(prefixRaw.length)
		}
	}
}

object DbPStateView {
	def apply(db: Db) = new DbPStateView(db)
}
