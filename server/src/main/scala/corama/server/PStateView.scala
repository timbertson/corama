package corama.server

import cats.effect.SyncIO
import cats.syntax.all.*
import corama.*
import corama.server.db.*

import corama.CompiledPath.Literal
import corama.CompiledPath.Variable
import corama.server.Env
import corama.SelectOptions.Raw
import fs2.{Pull, Stream}
import cats.Eq

// an encoded, prefixed key composed of (partition, pstate, key)
// TODO: remove double-wrapping
case class PStateKey(raw: Bytes.Value)

object PStateKey {
	implicit val eq: Eq[PStateKey] = Eq.by(_.raw)

	implicit val codec: Codec[PStateKey] =
		Codec.via[PStateKey, Bytes](k => k.raw.raw) { bytes => PStateKey(Bytes.Value(bytes)) }

	// TODO: need to be clear about encoding of prefix, to guarantee no collisions
	// (e.g. `key1|2x` vs `key12|x`)
	// encode as: (pathlen,path,val) so we can tell between (4|key1|2x) and (5|key12|x)
	def forSetElem(partition: PartitionId, pstate: PStateId, path: CompiledPath, env: Env, value: VarId): PStateKey = {
		val bs = build(Keyspace.PStateSet, partition, pstate, path, env)
		bs.write(Codec.encode(env.getOrThrow(value))(using value.codec))
		PStateKey(Bytes.Value(bs.toByteArray))
	}

	// prefix key for scanning a set's elements (no element suffix)
	def forSet(partition: PartitionId, pstate: PStateId, path: CompiledPath, env: Env): PStateKey = {
		val bs = build(Keyspace.PStateSet, partition, pstate, path, env)
		PStateKey(Bytes.Value(bs.toByteArray()))
	}

	def apply(partition: PartitionId, pstate: PStateId, path: CompiledPath, env: Env): PStateKey = {
		val bs = build(Keyspace.PStateKv, partition, pstate, path, env)
		PStateKey(Bytes.Value(bs.toByteArray()))
	}

	private def build(
		keyspace: Byte,
		partition: PartitionId,
		pstate: PStateId,
		path: CompiledPath,
		env: Env
	): Codec.Output = {
		// we can't make (and don't need) a Codec for CompiledPath, so this is a hand-rolled `encode`-only function.
		val bs = new Codec.Output()
		bs.write(keyspace)
		Codec[PartitionId].encodeEmbedded(bs, partition)
		Codec[PStateId].encodeEmbedded(bs, pstate)
		Codec[Byte].encode(bs, path.path.length.toByte)

		path.path.toList.foreach { part =>
			part match {
				case Literal(inner) => bs.write(inner.bytes)
				case Variable(vid) => vid.codec.encode(bs, env.getOrThrow(vid))
			}
		}
		bs
	}
}

trait PStateView {
	def get(key: PStateKey): SyncIO[Option[Bytes]]

	// low-level function used by `select`. Start may be inclusive for convenience; select skips it
	def scanFrom(prefix: PStateKey, startAfterSuffix: Option[Bytes]): Stream[SyncIO, Bytes]

	def select(key: PStateKey, options: SelectOptions.Raw): SyncIO[List[Bytes]] =
		scanFrom(key, options.after)
			.dropWhile(suffix => options.after.exists(after => Bytes.eq(after, suffix)))
			.take(options.maxItems.getOrElse(Int.MaxValue))
			.compile.toList
}

object PStateView {
	def inMemory: SyncIO[DbPStateView] = InMemoryDb.apply.map(DbPStateView.apply)

	// lazy merge of two steams
	private def mergeSorted(a: Stream[SyncIO, Bytes], b: Stream[SyncIO, Bytes]): Stream[SyncIO, Bytes] = {
		def loop(a: Stream[SyncIO, Bytes], b: Stream[SyncIO, Bytes]): Pull[SyncIO, Bytes, Unit] =
			a.pull.uncons1.flatMap {
				case None => b.pull.echo
				case Some((x, aRest)) =>
					b.pull.uncons1.flatMap {
						case None => Pull.output1(x) >> aRest.pull.echo
						case Some((y, bRest)) =>
							if (Bytes.order.compare(x, y) <= 0) Pull.output1(x) >> loop(aRest, b)
							else Pull.output1(y) >> loop(a, bRest)
					}
			}
		loop(a, b).stream
	}

	// an overlay view: lazily merge-sort the base layer with the overlay's entries.
	// NB: mergeSorted doesn't dedupe ties and deleted keys have nothing to emit, so
	// the base layer must suppress every key present in the overlay (overridden or
	// deleted)
	private[server] def scanOverlaid(base: PStateView, overlay: Map[PStateKey, Option[Bytes]])(prefix: PStateKey, start: Option[Bytes]): Stream[SyncIO, Bytes] = {
		val prefixRaw = prefix.raw.raw
		val local: Map[Bytes.Value, Option[Bytes]] = overlay.iterator
			.collect { case (k, v) if k.raw.raw.startsWith(prefixRaw) => Bytes.Value(k.raw.raw.drop(prefixRaw.length)) -> v }
			.toMap
		val startSuffix = start.map(Bytes.Value.apply)
		val live = local.collect { case (suffix, Some(_)) => suffix }
			.filter(suffix => startSuffix.forall(s => Bytes.Value.order.gt(suffix, s)))
			.toSet.toVector.sorted
		mergeSorted(
			base.scanFrom(prefix, start).filterNot(b => local.contains(Bytes.Value(b))),
			Stream.emits(live.map(_.raw))
		)
	}

}

// an immutable snapshot of updates on an underlying base
final class ViewSnapshot(
	base: PStateView,
	updates: Map[PStateKey, Option[Bytes]]
) extends PStateView {
	override def get(key: PStateKey) = {
		updates.get(key).fold(base.get(key))(SyncIO.pure)
	}

	override def scanFrom(prefix: PStateKey, start: Option[Bytes]): Stream[SyncIO, Bytes] =
		PStateView.scanOverlaid(base, updates)(prefix, start)
}
