package corama.server

import corama.api.rpc.AppendRequest
import corama.api.rpc.QueryRequest
import scala.util.Try
import corama.Topologies
import corama.error.Util
import corama.DepotId
import corama.Encoded
import corama.PartitionId
import corama.AckLevel
import corama.QueryId
import cats.effect.Deferred
import cats.effect.IO
import corama.AckReturns

// resolves topologies, partitions & inputs.
// Used by both InstanceController & APIController
class RequestResolver(config: ClusterConfig, topologies: Topologies) {
	def resolveAppend(request: AppendRequest, reply: Option[Deferred[IO, Try[AckReturns]]]): Try[Partitioned[ServerTask.Append[?]]] = {
		val depotId = DepotId(request.depot)
		for {
				depot <- topologies.getDepot(depotId).toTry
				bytes = request.value.toByteArray
				decoded <- Encoded.fromBytes(bytes, depot.codec)
				partition = getPartition(request.partition, decoded)
		} yield Partitioned(partition, ServerTask.Append(depot, partition, decoded, AckLevel.Ack, waiter = reply)) // TODO parse ack level
	}

	def resolveQuery(request: QueryRequest, reply: Option[Deferred[IO, Try[Any]]]): Try[Partitioned[ServerTask.Query[Any, Any]]] = {
		// TODO: we assume we're partitionin on input, use the first partition step in the topology
		// or default to a random partition in the current task.

		val queryId = QueryId(request.query)
		for {
			query <- topologies.queries.get(queryId).toRight(Util.err("No such query")).toTry
			bytes = request.value.toByteArray
			decoded <- Encoded.fromBytes(bytes, query.topology.builder.input.codec)
			partition = getPartition(request.partition, decoded)
		} yield Partitioned(partition, ServerTask.Query(query, partition, decoded, reply))
	}
	
	// TODO: no need to decode in ApiController if we received an explicit partition
	private def getPartition[A](explicit: Option[Int], decoded: Encoded[A]): PartitionId = {
		explicit.fold(
			config.partitionKey(decoded.value)
		)(PartitionId.apply)
	}
}

