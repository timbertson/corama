package corama.integration

import flogger.*
import flogger.weaverlog.*
import cats.effect.IO
import cats.data.NonEmptyList
import corama.client.TopologyClient
import corama.server.*

object ClusterIntegrationSuite extends CoramaSuite {
	import Evaluation.*

	loggedTest("real cluster execution") { implicit log =>
		val ctx = genTopology.sample.get
		ClusterConfig.ephemeral().use { config =>
			Cluster.runningCluster(config, ctx.topologies).use { cluster =>
				TopologyClient(config.clientConfig, ctx.topologies).use { client =>
					for {
						ack <- client.append(ctx.depot, List("Hello"))
						_ <- log.info(s"Got ackResults: $ack")
						results <- IO.fromTry(ctx.streamTopologies.traverse(ack.result))
						_ = identity[NonEmptyList[List[String]]](results)

						response <- client.query(ctx.queryTopology, List("Hello"))
						_ = identity[List[String]](response)
					} yield success
				}
			}
		}
	}
}
