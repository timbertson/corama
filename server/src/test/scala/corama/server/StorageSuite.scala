package corama.server

import cats.syntax.all.*
import weaver.scalacheck.Checkers
import org.scalacheck.Gen
import cats.effect.IO
import flogger.Log
import cats.effect.SyncIO
import corama.Bytes
import corama.server.db.*
import corama.SelectOptions
import java.time.Instant
import weaver.Expectations
import corama.server.db.RocksDb
import cats.arrow.FunctionK
import corama.CoramaSuite

object StorageSuite extends CoramaSuite {
	import Fixtures.*
	import TestUtil.*
	import StorageUtil.*
	
	case class Expected private(state: Map[PStateKey, Bytes], keys: Set[PStateKey]) {
		val raw: Map[Bytes.Value, Bytes] = state.map { (k,v) => (k.raw, v) }.toMap

		// scan prefixes: the prefixes keys were generated from (all but the trailing
		// elemLen element bytes), plus every key itself as a degenerate single-element scan
		val scanPrefixes: Set[Bytes.Value] =
			keys.map(k => Bytes.Value(k.raw.raw.dropRight(StorageUtil.elemLen))) ++ keys.map(_.raw)

		// suffixes of keys under `prefix`, in byte order - the expected result of view.select
		def scanFrom(prefix: Bytes.Value): Vector[Bytes.Value] =
			raw.keys.toVector
				.filter(k => k.raw.startsWith(prefix.raw))
				.sorted
				.map(k => Bytes.Value(k.raw.drop(prefix.raw.length)))
	}

	object Expected {
		def apply(updates: List[PStateUpdate]) = {
			var state = Map.empty[PStateKey, Bytes]
			updates.foreach { up =>
				state = state.updatedWith(up.key)(_ => up.value)
			}
			new Expected(state, updates.map(_.key).toSet)
		}
	}
	
	loggedTest("in memory consistency") { implicit log =>
		forall.withConfig(checkConfig
			.withInitialSeed(org.scalacheck.rng.Seed.fromBase64("10e9dQ-abne8NyLclzImzQ6dd10k_u8yof81_jfktMC=").toOption)
		)(Gen.zip(RunSync.gen, genUpdates)) { (runSync, updates) =>
			runSync({
				for {
					db <- InMemoryDb.apply
					view = DbPStateView(db)
					_ <- db.writeUpdates(ReplicationUpdate(Nil, updates, None), LogIndex(1L))
					kvs <- db.pStateRaw
				} yield {
					val expected = Expected(updates).raw
					expect.all(
						clue(kvs.keys.toList.sorted) == clue(expected.keys.toList.sorted),
						kvs == Expected(updates).raw
					)
				}
			}.to[IO])
		}
	}
	
	private val liftIO = new FunctionK[SyncIO, IO] {
		override def apply[A](fa: SyncIO[A]): IO[A] = fa.to[IO]
	}

	loggedTest("rocksdb consistency") { implicit log =>
		forall.withConfig(
			checkConfig.withMinimumSuccessful(5) // real disk; don't need to overdo it
		)(Gen.zip(RunSync.gen, genUpdates)) { (runSync, updates) =>
			runSync(
				ClusterConfig.tempDir("dbtest").flatMap(tmp => RocksDb(tmp).mapK(liftIO)).use { db =>
					val view = new DbPStateView(db)
					for {
						_ <- db.writeUpdates(ReplicationUpdate(Nil, updates, None), LogIndex(5L)).to[IO]
						expectations <- assertEquivalent(Expected(updates), view).to[IO]
					} yield expectations
				}
			.to[IO])
		}
	}

	loggedTest("view + speculative state + eval state") { implicit log =>
		forall.withConfig(
			checkConfig.withMinimumSuccessful(20)
		)(Gen.zip(RunSync.gen, genUpdates, genUpdates, genUpdates)) { (runSync, updates1, updates2, updates3) =>
			runSync({
				for {
					base <- InMemoryDb.apply
					pending <- ProposalContexts[ReplicationUpdate]
					speculative = new SpeculativeState(DbPStateView(base), pending)
					speculativeSnapshot = () => speculative.snapshot.unsafeRunSync()
					evalState1 <- EvalState(speculative, Instant.MAX)

					// apply to eval state
					_ <- updates1.traverse_(up => evalState1.put(up.key, up.value))
					_ <- assertEquivalent(Expected(updates1), evalState1).flatMap(_.failFast)

					// promote eval state to speculative, and apply more updates to new eval state
					_ <- speculative.append(ProposalId(123L), evalState1.toUpdate)
					evalState2 <- EvalState(speculative, Instant.MAX)
					_ <- updates2.traverse_(up => evalState2.put(up.key, up.value))
					_ <- assertEquivalent(Expected(updates1 ++ updates2), evalState2).flatMap(_.failFast)

					// add second eval to speculative
					_ <- speculative.append(ProposalId(456L), evalState2.toUpdate)
					_ <- assertEquivalent(Expected(updates1 ++ updates2), speculativeSnapshot()).flatMap(_.failFast)

					// promote first speculative to base
					logIndex1 = LogIndex(1L)
					_ <- pending.associate(ProposalId(123L), logIndex1)
					// no change yet
					_ <- assertEquivalent(Expected(updates1 ++ updates2), speculativeSnapshot()).flatMap(_.failFast)

					// fake, we haven't really applied it yet
					_ <- pending.remove(logIndex1)
					_ <- assertEquivalent(Expected(updates2), speculativeSnapshot()).flatMap(_.failFast)
					
					// apply to base
					_ <- base.writeUpdates(ReplicationUpdate.empty.copy(pstateUpdates = updates1), LogIndex(123L))
					_ <- assertEquivalent(Expected(updates1 ++ updates2), speculativeSnapshot()).flatMap(_.failFast)
					
					// and add one more layer of eval state
					evalState3 <- EvalState(speculative, Instant.MAX)
					_ <- updates3.traverse_(up => evalState3.put(up.key, up.value))
					_ <- assertEquivalent(Expected(updates1 ++ updates2 ++ updates3), evalState3).flatMap(_.failFast)
					
					// now apply updates3 and reject updates2
					_ <- speculative.append(ProposalId(789L), evalState3.toUpdate)
					_ <- pending.discardProposals(List(ProposalId(456L)))
					_ <- assertEquivalent(Expected(updates1 ++ updates3), speculativeSnapshot()).flatMap(_.failFast)
				} yield success
			}.to[IO])
		}
	}
	
	private def assertEquivalent(expected: Expected, view: PStateView): SyncIO[Expectations] = {
		implicit val beq = Bytes.eqInstance
		val pointChecks: SyncIO[Expectations] = expected.keys.toList.foldMapA { key =>
			view.get(key).map { viewVal => expect(clue(viewVal) === clue(expected.state.get(clue(key)))) }
		}
		val scanChecks: SyncIO[Expectations] = expected.scanPrefixes.toList.foldMapA { prefix =>
			val expectedScan = expected.scanFrom(prefix)
			for {
				fullScan <- view.select(PStateKey(prefix), SelectOptions.Raw(None, None)).map(_.map(Bytes.Value.apply))
				paginatedScans <- List(1, 3, 1000).traverse { pageSize =>
					scanPaginated(view, prefix, pageSize)
				}
			} yield {
				(fullScan :: paginatedScans).foldMap { scan =>
					expect(clue(scan) == clue(expectedScan))
				}
			}
		}
		(pointChecks, scanChecks).mapN(_ and _)
	}

	// paginating through a prefix with `after` + maxItems must yield the full set of prefixed items, for any page size.
	private def scanPaginated(view: PStateView, prefix: Bytes.Value, pageSize: Int): SyncIO[Vector[Bytes.Value]] = {
		def loop(after: Option[Bytes], acc: Vector[Bytes.Value]): SyncIO[Vector[Bytes.Value]] =
			view.select(PStateKey(prefix), SelectOptions.Raw(after, Some(pageSize))).flatMap { chunk =>
				if (chunk.isEmpty) SyncIO.pure(acc)
				else loop(Some(chunk.last), acc ++ chunk.map(Bytes.Value.apply))
			}
		loop(None, Vector.empty)
	}
}
