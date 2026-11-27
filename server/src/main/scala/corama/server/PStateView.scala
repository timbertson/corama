package corama.server

import cats.effect.SyncIO
import cats.syntax.all.*
import corama.*

import corama.CompiledPath.Literal
import corama.CompiledPath.Variable
import java.io.ByteArrayOutputStream
import corama.server.Env
import cats.effect.Ref
import scala.collection.immutable.TreeMap
import corama.SelectOptions.Raw
import fs2.{Pull, Stream}

// an encoded, prefixed key composed of (partition, pstate, key)
// TODO: remove double-wrapping
case class PStateKey(raw: Bytes.Value)

object PStateKey {
	// TODO: need to be clear about encoding of prefix, to guarantee no collisions
	// (e.g. `key1|2x` vs `key12|x`)
	// encode as: (pathlen,path,val) so we can tell between (4|key1|2x) and (5|key12|x)
	def forSetElem(partition: PartitionId, pstate: PStateId, path: CompiledPath, env: Env, value: VarId): PStateKey = {
		val bs = build(Keyspace.PStateSet, partition, pstate, path, env)
		bs.write(value.codec.encode(env.getOrThrow(value)))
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
	): ByteArrayOutputStream = {
		val bs = new ByteArrayOutputStream()
		bs.write(keyspace)
		bs.write(Codec[Long].encode(partition.id))
		bs.write(Codec[String].encode(pstate.value))
		path.path.toList.foreach { part =>
			bs.write(part match {
				case Literal(inner) => inner.bytes
				case Variable(vid) => vid.codec.encode(env.getOrThrow(vid))
			})
		}
		bs
	}
}

trait PStateView {
	def get(key: PStateKey): SyncIO[Option[Bytes]]

	// low-level function used by `select`. Start may be inclusive for convenience; select skips it
	def scanFrom(prefix: PStateKey, startAfterSuffix: Option[Bytes]): Stream[SyncIO, Bytes.Value]

	def select(key: PStateKey, options: SelectOptions.Raw): SyncIO[List[Bytes]] =
		scanFrom(key, options.after)
			.dropWhile(suffix => options.after.exists(after => Bytes.eq(after, suffix.raw)))
			.take(options.maxItems.getOrElse(Int.MaxValue))
			.compile.toList
			.map(_.map(_.raw))
}

object PStateView {
	class InMemory(val ref: Ref[SyncIO, TreeMap[Bytes.Value, Bytes]]) extends PStateView {
		override def get(key: PStateKey): SyncIO[Option[Bytes]] = ref.get.map(_.get(key.raw))

		override def scanFrom(prefix: PStateKey, start: Option[Bytes]): Stream[SyncIO, Bytes.Value] =
			Stream.eval(ref.get).flatMap { state =>
				val prefixRaw = prefix.raw.raw
				val startKey = start.fold(prefix.raw)(s => Bytes.Value(prefixRaw ++ s))
				val it = state.rangeFrom(startKey).keysIterator
					.takeWhile(_.raw.startsWith(prefixRaw))
					.map(k => Bytes.Value(k.raw.drop(prefixRaw.length)))
				Stream.unfoldEval(it) { it => SyncIO(if (it.hasNext) Some((it.next(), it)) else None) }
			}

		def applyUpdates(updates: Seq[PStateUpdate]): SyncIO[Unit] = {
			ref.update { state =>
				updates.foldLeft(state) { (acc, up) =>
					acc.updatedWith(up.key.raw)(_ => up.value)
				}
			}
		}
	}

	def inMemory: SyncIO[PStateView.InMemory] = Ref[SyncIO].of(TreeMap.empty[Bytes.Value, Bytes]).map(ref => new InMemory(ref))

	// lazy merge of two steams
	private def mergeSorted(a: Stream[SyncIO, Bytes.Value], b: Stream[SyncIO, Bytes.Value]): Stream[SyncIO, Bytes.Value] = {
		def loop(a: Stream[SyncIO, Bytes.Value], b: Stream[SyncIO, Bytes.Value]): Pull[SyncIO, Bytes.Value, Unit] =
			a.pull.uncons1.flatMap {
				case None => b.pull.echo
				case Some((x, aRest)) =>
					b.pull.uncons1.flatMap {
						case None => Pull.output1(x) >> aRest.pull.echo
						case Some((y, bRest)) =>
							if (Bytes.Value.order.compare(x, y) <= 0) Pull.output1(x) >> loop(aRest, b)
							else Pull.output1(y) >> loop(a, bRest)
					}
			}
		loop(a, b).stream
	}

	// an overlay view: lazily merge-sort the base layer with the overlay's entries.
	// NB: mergeSorted doesn't dedupe ties and deleted keys have nothing to emit, so
	// the base layer must suppress every key present in the overlay (overridden or
	// deleted)
	private[server] def scanOverlaid(base: PStateView, overlay: Map[PStateKey, Option[Bytes]])(prefix: PStateKey, start: Option[Bytes]): Stream[SyncIO, Bytes.Value] = {
		val prefixRaw = prefix.raw.raw
		val local: Map[Bytes.Value, Option[Bytes]] = overlay.iterator
			.collect { case (k, v) if k.raw.raw.startsWith(prefixRaw) => Bytes.Value(k.raw.raw.drop(prefixRaw.length)) -> v }
			.toMap
		val startSuffix = start.map(Bytes.Value.apply)
		val live = local.collect { case (suffix, Some(_)) => suffix }
			.filter(suffix => startSuffix.forall(s => Bytes.Value.order.gt(suffix, s)))
			.toSet.toVector.sorted
		mergeSorted(
			base.scanFrom(prefix, start).filterNot(local.contains),
			Stream.emits(live)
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

	override def scanFrom(prefix: PStateKey, start: Option[Bytes]): Stream[SyncIO, Bytes.Value] =
		PStateView.scanOverlaid(base, updates)(prefix, start)
}
