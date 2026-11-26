package corama.server

import cats.syntax.all.*
import weaver.scalacheck.Checkers
import flogger.*
import flogger.weaverlog.*
import cats.effect.IO
import cats.data.NonEmptyList

object EvaluationSuite extends CoramaSuite {
	import Fixtures.*
	import Evaluation.*
	import TestUtil.*

	loggedTest("topology execution") { implicit log =>
		val gen = for {
			topology <- genTopology
			runSync <- RunSync.gen
		} yield (topology, runSync)
		forall.withConfig(checkConfig
			// .withPerPropertyParallelism(1)
			// .withInitialSeed(org.scalacheck.rng.Seed.fromBase64("InbV10NadZ2Ad1lHST7nRvDRMRXiA9q7ZMM9KKS4VaL=").toOption)
		)(gen) { (ctx, runSync) =>
			val body = Cluster.inMemoryCluster(clusterConfig, ctx.topologies).use { client =>
				for {
					ack <- client.append(ctx.depot, List("Hello"))
					_ <- log.info(s"Got ackResults: $ack")
					results <- IO.fromTry(ctx.streamTopologies.traverse(ack.result))
					_ = identity[NonEmptyList[List[String]]](results)

					response <- client.query(ctx.queryTopology, List("Hello"))
					_ = identity[List[String]](response)
				} yield success
			}
			runSync(body)
		}
	}
}
