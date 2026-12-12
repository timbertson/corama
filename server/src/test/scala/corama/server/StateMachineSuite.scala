package corama.server

import cats.syntax.all.*
import fs2.Stream
import scala.concurrent.duration.*
import cats.effect.IO
import corama.{Bytes, Codec, DepotId, PStateId}
import corama.PartitionId
import corama.CompiledPath
import corama.server.db.*
import izumi.reflect.Tag
import cats.Show
import corama.error.Util.asAnyF
import corama.server.TestUtil.RunSync
import org.scalacheck.Gen
import Fixtures.*
import weaver.Expectations
import corama.error.Util
import cats.effect.Ref
import flogger.Log
import cats.effect.SyncIO
import TestUtil.*
import corama.CoramaSuite
import scala.util.Success
import corama.CodecSuite
import corama.Var

object StateMachineSuite extends CoramaSuite with CodecSuite {
	private val partition0 = PartitionId(0)
	private val partition1 = PartitionId(1)
	private val depot = DepotId("depot-1")
	private val pstate = PStateId("pstate-1")
	private val pstateKey1 = PStateKey(
		partition0,
		pstate,
		CompiledPath(
			List(CompiledPath.Literal(Var.Literal.of("key1").asAnyF)),
			terminalTag = implicitly[Tag[Bytes]].tag,
			codec = implicitly[Codec[Bytes]].asAnyF,
		),
		env = Env.empty
	)

	private val pstateKey2 = PStateKey(
		partition1,
		PStateId("pstate-1"),
		CompiledPath(
			List(CompiledPath.Literal(Var.Literal.of("key2").asAnyF)),
			terminalTag = implicitly[Tag[Bytes]].tag,
			codec = implicitly[Codec[Bytes]].asAnyF,
		),
		env = Env.empty
	)

	private val pstateKey3 = PStateKey(
		partition1,
		PStateId("pstate-1"),
		CompiledPath(
			List(CompiledPath.Literal(Var.Literal.of("key3").asAnyF)),
			terminalTag = implicitly[Tag[Bytes]].tag,
			codec = implicitly[Codec[Bytes]].asAnyF,
		),
		env = Env.empty
	)

	private val sample = ReplicationUpdate(
		List(DepotAppends(
			depot,
			Seq(
				Partitioned(partition0, DepotAppend(Array[Byte](1, 2, 3))),
				Partitioned(partition1, DepotAppend(Array.empty))),
			),
		),
		Seq(
			PStateUpdate(pstateKey1, value = Some(Array[Byte](4, 5))),
			PStateUpdate(pstateKey2, value = None),
			PStateUpdate(pstateKey3, value = Some(Array[Byte](6))),
		),
		completedOffset = Some(LogIndex(2L))
	)

	test("ReplicationUpdate codec round-trips successfully") {
		forall.withConfig(checkConfig
			// .withInitialSeed(org.scalacheck.rng.Seed.fromBase64("xuX-Vbs3HoY9OGh3cHWSbr47j5grx8nTMl20uoN-IbD=").toOption)
			.withInitialSeed(org.scalacheck.rng.Seed.fromBase64("2g4OauWyG2eG39MepAGW1sE_S31AbAw2wa1LxKZOU2C=").toOption)
		)(genReplicationUpdate) { model =>
			val codec = ReplicationUpdate.codec
			val encoded = Codec.encode(model)
			val roundTripped = Codec.decode(codec, encoded)
			expect(Success(clue(model)) == clue(roundTripped))
		}
	}

	loggedTest("apply writes depot records, pstate diffs and offsets in one batch") { implicit log =>
		implicit val showBytes: Show[Bytes] = new Show[Bytes] {
			override def show(b: Bytes) = b.mkString("{",",","}")
		}
		val logIndex = LogIndex(5L)
		val run = for {
			db <- InMemoryDb.apply
			_ <- db.writeUpdates(sample, logIndex)
			appends <- db.get(Keyspace.depotAppendsKey(logIndex))
			s0 <- db.get(pstateKey1.raw.raw)
			s1 <- db.get(pstateKey2.raw.raw)
			replicatedOffset <- db.get(Keyspace.replicatedOffsetKey)
			completedOffset <- db.get(Keyspace.completedOffsetKey)
		} yield {
			expect(Bytes.eq(clue(appends.get), Codec.encode(sample.depotAppends)))
				.and(expect(Bytes.eq(clue(s0.get), Array[Byte](4, 5))))
				.and(expect(clue(s1).isEmpty)) // None = delete
				.and(expect(Bytes.eq(clue(replicatedOffset.get), Codec.encode(5L))))
				.and(expect(Bytes.eq(clue(completedOffset.get), Codec.encode(2L))))
		}
		run.to[IO]
	}
	
	case class EmittedIndexes(all: Vector[LogIndex], delta: Vector[LogIndex])
	case class LogIndexesUpdate(before: LogIndexes, after: LogIndexes)

	private def testIncompleteAppendsStream(genLogIndexes: Gen[Stream[IO, LogIndexes]])(assertions: (EmittedIndexes, LogIndexesUpdate) => Expectations)(implicit log: Log[SyncIO]) = {
		forall(Gen.zip(genLogIndexes, RunSync.gen)) { (stream, runSync) =>
			val body = for {
				db <- InMemoryDb.apply.to[IO]
				logic <- StateMachineLogic(taskId, proposerClientId)
				_ <- logic.init(db)
				deltaEmittedIndexesRef <- Ref[IO].of(Vector.empty[LogIndex])
				allEmittedIndexesRef <- Ref[IO].of(Vector.empty[LogIndex])

				consumeIndexes = logic.incompleteAppendIndexes.evalMap { index =>
					deltaEmittedIndexesRef.update(_.appended(index)) *>
					allEmittedIndexesRef.update(_.appended(index))
				}.compile.drain *> Util.neverReached

				updateAndAssert = stream.zipWithIndex.evalScan(Option.empty[LogIndexes]) { case (lastLogIndexes, (logIndexes, i)) =>
					val replicationUpdate = ReplicationUpdate(
						Nil,
						Nil,
						completedOffset = Some(logIndexes.completed)
					)
					for {
						_ <- log.info(s"emitting: ${logIndexes} (prev: ${lastLogIndexes})").to[IO]
						_ <- deltaEmittedIndexesRef.set(Vector.empty)
						_ <- logic.applyTransaction(db, logIndexes.replicated, proposerClientId, proposalId, replicationUpdate)
						_ <- IO.sleep(1.millisecond) // let refs update
						deltaEmitted <- deltaEmittedIndexesRef.get
						allEmitted <- allEmittedIndexesRef.get
						_ <- (lastLogIndexes match {
							case None => expect(i == 0) // should only happen on first iteration
							case Some(before) => {
								assertions(
									EmittedIndexes(all = allEmitted, delta = deltaEmitted),
									LogIndexesUpdate(before, after = logIndexes),
								)
							}
						}).failFast
					} yield Some(logIndexes)
				}.take(100).compile.drain.as(success)

				result <- IO.race(consumeIndexes, updateAndAssert).map(_.merge)
			} yield result
			runSync(body)
		}
	}

	loggedTest("incompleteAppends emits values strictly between last commited and new replicated") { implicit log =>
		testIncompleteAppendsStream(Fixtures.genLogIndexesStream) { (emitted, updates) =>
			forEach(emitted.delta) { emitted =>
				expect.all(
					clue(emitted) > clue(updates.before.completed),
					clue(emitted) <= clue(updates.after.replicated)
				)
			}
		}
	}

	loggedTest("incompleteAppends never repeats") { implicit log =>
		testIncompleteAppendsStream(Fixtures.genLogIndexesStream) { (emitted, updates) =>
			expect(clue(emitted.all).toSet.size == emitted.all.size)
		}
	}

	loggedTest("incompleteAppends never goes backwards") { implicit log =>
		testIncompleteAppendsStream(Fixtures.genLogIndexesStream) { (emitted, updates) =>
			emitted.all.lastOption match {
				case None => success
				case Some(last) => {
					forEach(emitted.all.dropRight(1)) { index =>
						expect(clue(hint(emitted.all)).as(clue(index)) < clue(last))
					}
				}
			}
		}
	}
	
	loggedTest("incompleteAppends is monotonically increasing when only replicated is updated".ignore) { implicit log =>
		testIncompleteAppendsStream(Fixtures.genLogIndexesStreamReplicatedOnly) { (emitted, updates) =>
			emitted.all.headOption match {
				case None => success
				case Some(head) => forEach(emitted.all.zipWithIndex) { (logIndex, i) =>
					expect(clue(logIndex).value == clue(head).value + clue(i))
				}
			}
		}
	}
}
