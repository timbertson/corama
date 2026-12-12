package corama.server

import cats.syntax.all.*
import weaver.scalacheck.Checkers
import flogger.*
import cats.effect.IO
import cats.data.NonEmptyList
import corama.*

object EvaluationSuite extends CoramaSuite {
	import server.Fixtures.*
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
	
	loggedTest("setting and retrieving values") { implicit log =>
		forall.withConfig(checkConfig
			// .withInitialSeed(org.scalacheck.rng.Seed.fromBase64("J5VIqxLGp4ClZ_WAacCLW8O4JWL_ZurTdvL6waouf1A=").toOption)
		)(RunSync.gen) { runSync =>
			val t = Topologies()
			val events = t.depot[(String, String)]("depot")
			val kvStore = t.pstate("kv", Schema.mapOf[String](Schema[String], Subindex.nonIndexed))
			val valueSets = t.pstate("valueSets", Schema.mapOf[String](Schema.set[String](Subindex.indexed), Subindex.nonIndexed))
			val allKeysStore = t.pstate("allKeys", Schema.set[String](Subindex.indexed))
			val _ = t.stream(events, Agg.unit) { kv =>
				for {
					key <- kv.map(_._1)
					value <- kv.map(_._2)
					_ <- Flow.hashPartition(key)
					_ <- kvStore.valueAt(Path(key)).put(value)
					_ <- valueSets.setAt(Path(key)).add(value)
					_ <- allKeysStore.setAt(Path.root).add(key)
				} yield Var.unit
			}

			val getKv = t.query("getKv", Agg.collect[List, String]) { (key: Var[String]) =>
				for {
					_ <- Flow.hashPartition(key)
					value <- kvStore.valueAt[String](Path(key)).get
					valueList <- value.map(_.toList)
				} yield valueList
			}

			val getSet = t.query("getSet", Agg.collect[List, String]) { (key: Var[String]) =>
				for {
					_ <- Flow.hashPartition(key)
					values <- valueSets.setAt[String](Path(key)).selectAll
				} yield values
			}

			val getAllKeys = t.query("getKeys", Agg.list[String]) { (unit: Var[Unit]) =>
				for {
					_ <- Flow.allPartitions
					keys <- allKeysStore.setAt[String](Path.root).selectAll
				} yield keys
			}

			runSync(Cluster.inMemoryCluster(clusterConfig, t).use { client =>
				for {
					_ <- client.append(events, "key1" -> "value1")
					initialKey1Value <- client.query(getKv, "key1")
					_ <- client.append(events, "key1" -> "value2")
					_ <- client.append(events, "key1" -> "value3")
					_ <- client.append(events, "key2" -> "?")
					_ <- client.append(events, "key3" -> "?")
					finalKey1Value <- client.query(getKv, "key1")
					allKey1Values <- client.query(getSet, "key1")
					allKeys <- client.query(getAllKeys, ())
				} yield {
					expect.all(
						clue(initialKey1Value) === List("value1"),
						clue(finalKey1Value) === List("value3"),
						
						// sets are sorted lexicographically within a single partition
						clue(allKey1Values) === List("value1", "value2", "value3"),
						
						// // but multi-partitioning ordering is undefined
						clue(allKeys.sorted) === List("key1", "key2", "key3"),
					)
				}
			})
		}
	}
}
