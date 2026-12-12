package corama.server

import cats.effect.Ref
import cats.effect.SyncIO
import scala.annotation.unused
import corama.server.OffsetTracker.MAX_INFLIGHT_ACKS
import flogger.Log
import flogger.SyncLogging

case class OffsetState(val base: Long, @unused bits: Long) {
	override def toString(): String = s"OffsetState($base, ${bits.toBinaryString})"

	def markComplete(index: Long): OffsetState = {
		val delta = index - base
		if (delta <= 0) {
			this
		} else if (delta > MAX_INFLIGHT_ACKS) {
			throw new RuntimeException(s"log index ${index} is more than MAX_INFLIGHT_ACKS beyond current base ($base)")
		} else {
			var newBits = bits | bitAt(delta)
			var newBase = base
			while((newBits & 0x01L) == 0x01L) {
				newBits = newBits >>> 1
				newBase = newBase + 1
			}
			new OffsetState(newBase, newBits)
		}
	}
	
	private def bitAt(index: Long) = 0x01L << (index - 1)

	def rebase(index: Long): OffsetState = ???

	private [server] def isComplete(logIndex: Long): Boolean = {
		// just for testing, can be inefficient
		markComplete(logIndex) == this
	}
}

object OffsetState {
	val zero = OffsetState(0L, 0L)
	def from(base: Long) = OffsetState(base, 0L)
}

// Tracker for committed but not complete offsets
class OffsetTracker(watermark: Ref[SyncIO, OffsetState])(using log: Log[SyncIO]) extends SyncLogging {
	def replace(newState: OffsetState): SyncIO[Unit] = {
		log.debug(s"replace with ${newState}") *>
		watermark.set(newState)
	}

	def markComplete(logIndex: LogIndex): SyncIO[Unit] = {
		log.debug(s"markComplete(${logIndex})") *>
		watermark.update(_.markComplete(logIndex.value))
	}
	
	// queried periodically to persist the latest contiguous offset
	def latestComplete: SyncIO[LogIndex] = {
		watermark.get.map(w => LogIndex(w.base))
	}
}

object OffsetTracker {
	// limited to number of bits in a Long
	val MAX_INFLIGHT_ACKS = 64
	
	def apply(using log: Log[SyncIO]): SyncIO[OffsetTracker] = Ref[SyncIO].of(OffsetState.zero).map { ref =>
		new OffsetTracker(ref)
	}
}
