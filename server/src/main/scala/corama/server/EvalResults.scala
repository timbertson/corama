package corama.server

import cats.effect.IO
import cats.effect.SyncIO
import cats.effect.std.Random
import cats.syntax.all.*
import corama.*
import corama.error.Util.*
import corama.internal.HexId
import flogger.*

import java.time.Instant
import scala.util.*

// Tracker for every topology spawned by a given depot append (or query)
// TODO: rename AppendEvalResults as this is only for appends
private[corama] final class EvalResults(
	results: Map[TopologyId, LocalEvalSink[?]],
)(using log: Log[SyncIO]) extends IOLogging {
	def forTopology[R](topology: Topology[?, R]): Try[LocalEvalSink[R]] =
		results.get(topology.id)
			.toRight(err(s"TopologyResults(${topology.id}) not found")).toTry
			.map(_.asInstanceOf[LocalEvalSink[R]])

	def await(topologies: Topologies): IO[AckReturns] = results.toList.traverse { (id, results) =>
		log.debug(s"Awaiting results for append on topology $id").to[IO] *>
		results.await.map(id -> _).flatMap { r =>
			log.debug(s"Got results from append on topology $id").to[IO].as(r)
		}
	}.map(list => AckReturns(list.toMap, topologies))
}

private[corama] object EvalResults extends IOLogging {
	def apply(deadline: Instant, instanceId: InstanceId, topologies: List[Topology[?, ?]])(using baseLog: Log[SyncIO]): SyncIO[EvalResults] = {
		baseLog.debug(s"Creating a local result sink for ${topologies.map(_.id)}") *>
		(topologies.traverse { topology =>
			given log: Log[SyncIO] = baseLog.addContext("topology" -> topology.id.value.toString())
			EvalSink.local[topology.Result](
				deadline,
				instanceId,
				topology.output.vid,
				topology.agg,
				EdgeId.startingEdge(topology.id)
			).map(topology.id -> _)
		}.map { topologyResults =>
			new EvalResults(topologyResults.toMap)
		})
	}
}

// Track the results of a batch. The index is when the original appends were committed, not any side effects of the eval
case class BatchEvalResults(results: Seq[EvalResults], appendLogIndex: LogIndex)

case class EdgeId(id: Long) extends HexId {
	// A single ID with parent & ID XOR'd can close the parent edge and atomically spawn a child edge
	def xor(other: EdgeId) = EdgeId(id ^ other.id)
	override def toString(): String = s"EdgeId($hex)"
}

object EdgeId {
	val empty = EdgeId(0L)

	private[corama] def startingEdge(topologyId: TopologyId) =
		// edge IDs must not start at 0
		EdgeId(topologyId.value.toLong + 1)

	def generate(using rnd: Random[SyncIO]): SyncIO[EdgeId] = {
		rnd.nextLong.map(apply)
	}
	
	def union(ids: List[EdgeId]) = ids.foldLeft(empty)(_.xor(_))
}
