package corama.server

import scala.concurrent.duration.*
import corama.InstanceId
import cats.data.NonEmptyList
import org.scalacheck.Gen
import corama.Bytes
import fs2.Stream
import cats.effect.IO
import org.apache.ratis.protocol.ClientId
import corama.CompiledPath
import corama.error.Util.*
import izumi.reflect.Tag
import corama.Codec
import corama.Var

object Fixtures extends corama.Fixtures {
	val taskId = TaskId(1)
	val leaderId = InstanceId("leader")
	val followerId1 = InstanceId("follower-1")
	val followerId2 = InstanceId("follower-2")
	def instanceIdForOrdinal(ordinal: Int) = InstanceId(s"i${ordinal}")
	val proposerClientId: ClientId = ClientId.randomId()
	val proposalId = ProposalId(123L)
	val maxClusterSize = 50
	val genClusterSize = Gen.choose(1, maxClusterSize)
	val genMaxBatchSize = Gen.choose(1, 200)

	def genCompiledPath: Gen[CompiledPath] = for {
		len <- genHandful
		encodeds <- Gen.listOfN(len, genEncoded)
		parts = encodeds.map((codec, encoded) => CompiledPath.Literal(Var.Literal(encoded.value, codec, Tag[Any])))
	} yield CompiledPath(
		parts,
		terminalTag = implicitly[Tag[Bytes]].tag,
		codec = implicitly[Codec[Bytes]].asAnyF
	)

	def genPStateKey = for {
		partition <- genPartitionId
		pstate <- genPStateId
		path <- genCompiledPath
	} yield PStateKey(partition, pstate, path, Env.empty)

	def genBytes: Gen[Bytes] = Gen.listOfN(4, Gen.asciiPrintableChar.map(_.toByte)).map(_.toArray)
	def genBytesValue: Gen[Bytes.Value] = genBytes.map(Bytes.Value.apply)
	
	def genPartitioned[A](genValue: Gen[A]): Gen[Partitioned[A]] = for {
		p <- genPartitionId
		v <- genValue
	} yield Partitioned(p, v)
	val genDepotAppend = genBytes.map(DepotAppend.apply)
	
	def genLogIndex: Gen[LogIndex] = Gen.long.map(LogIndex.apply)
	def genDepotAppends: Gen[DepotAppends] = for {
		depot <- genDepotId
		appends <- genHandful.flatMap(Gen.listOfN(_, genPartitioned(genDepotAppend)))
	} yield DepotAppends(depot, appends)

	def genPStateUpdate: Gen[PStateUpdate] = for {
		key <- genPStateKey
		value <- Gen.option(genBytes)
	} yield PStateUpdate(key, value)

	def genReplicationUpdate: Gen[ReplicationUpdate] = for {
		appends <- genHandful.flatMap(Gen.listOfN(_, genDepotAppends))
		updates <- genHandful.flatMap(Gen.listOfN(_, genPStateUpdate))
		completedOffset <- Gen.option(genLogIndex)
	} yield ReplicationUpdate(appends, updates, completedOffset)

	private def streamOf[A](gen: Gen[A]): Gen[Stream[IO, A]] = {
		Gen.infiniteLazyList(gen).map { list =>
			Stream.fromIterator[IO](list.iterator, chunkSize = 1)
		}
	}

	class SleepInjector(durations: Stream[IO, FiniteDuration]) {
		def apply[A](stream: Stream[IO, A]): Stream[IO, A] = {
			stream.zip(durations).evalMap { (item, duration) =>
				IO.sleep(duration).as(item)
			}
		}
	}

	private def genSleepInjector[A]: Gen[SleepInjector] = {
		streamOf(Gen.choose(0, 5000).map(_.milliseconds)).map(new SleepInjector(_))
	}

	enum LogIndexesUpdate {
		case IncrementReplicated
		case IncrementComplete(incr: Int)
	}

	case class LogIndexes(completed: LogIndex, replicated: LogIndex)

	def genLogIndexesStream_(step: Gen[LogIndexesUpdate]): Gen[Stream[IO, LogIndexes]] = {
		for {
			initialComplete <- Gen.choose(0, 100)
			initialReplicated <- Gen.choose(0, 5).map(_ + initialComplete)
			sleepInjector <- genSleepInjector
			steps <- streamOf(step)
		} yield {
			val initial = LogIndexes(LogIndex(initialComplete), LogIndex(initialReplicated))
			sleepInjector {
				steps.scan(initial) { (state, step) =>
					step match {
						case LogIndexesUpdate.IncrementReplicated => state.copy(replicated = state.replicated.next)
						case LogIndexesUpdate.IncrementComplete(incr) => {
							// completed can never advance past replicated
							val nextCompleted = Math.min(state.completed.value + incr, state.replicated.value)
							state.copy(completed = LogIndex(nextCompleted))
						}
					}
				}
			}
		}
	}

	def genLogIndexesStream: Gen[Stream[IO, LogIndexes]] = genLogIndexesStream_(
		// at each step, either replicated advances by 1 or gen advances by n.
		// Weighted towards replicated advancing
		Gen.frequency(
			4 -> Gen.const(LogIndexesUpdate.IncrementReplicated),
			1 -> Gen.choose(0, 20).map(LogIndexesUpdate.IncrementComplete.apply),
		)
	)

	def genLogIndexesStreamReplicatedOnly: Gen[Stream[IO, LogIndexes]] = genLogIndexesStream_(
		Gen.const(LogIndexesUpdate.IncrementReplicated),
	)

	def genClusterConfig(
		numInstances: Gen[Int] = Gen.const(1), // NOCOMMIT
		// numInstances: Gen[Int] = Gen.const(3),
		tasksFromInstances: Int => Gen[Int] = x => Gen.const(x * 2),
	): Gen[ClusterConfig] = for {
		numInstancesVal <- numInstances
		numTasksVal <- tasksFromInstances(numInstancesVal)
		maxBatchSize <- genMaxBatchSize
		instances = NonEmptyList.fromListUnsafe(Range.inclusive(1, numInstancesVal).map(instanceIdForOrdinal).toList)
	} yield ClusterConfig.make(
		dataRoot = "/does-not-exist",
		instances = instances,
		numTasks = numTasksVal,
		maxBatchSize = maxBatchSize,
		numPartitions = numTasksVal * 2,
		networkConfig = PerInstance.global(NetworkConfig(
			// network config is unused for in-memory cluster
			bindAddress = "localhost",
			advertisedAddress = "localhost",
			port = 1,
			adminPort = 1,
			grpcPort = 1,
		)),
		evalTimeout = 2.seconds,
	).get

	val clusterConfig: ClusterConfig = genClusterConfig().sample.get
}
