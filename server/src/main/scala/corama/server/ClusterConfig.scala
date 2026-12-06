package corama.server

import cats.syntax.all._
import java.util.UUID
import corama.InstanceId
import scala.util.Try
import java.net.ServerSocket
import cats.effect.IO
import cats.effect.kernel.Resource
import java.net.InetSocketAddress
import org.apache.ratis.protocol.RaftGroup
import org.apache.ratis.protocol.RaftPeer
import org.apache.ratis.protocol.RaftGroupId
import org.apache.ratis.protocol.RaftPeerId
import java.nio.charset.StandardCharsets
import cats.data.NonEmptyList
import corama.PartitionId
import cats.effect.std.Random
import scala.concurrent.duration.*
import corama.client.ClientConfig
import retry.RetryPolicy
import corama.client.Retry
import retry.RetryPolicies

case class PerInstance[T](default: Option[T], overrides: Map[InstanceId, T]) {
	def get(id: InstanceId): Try[T] = {
		overrides.get(id).orElse(default)
			.toRight(new RuntimeException(s"No default or override for instance ${id}"))
			.toTry
	}
	
	def getIO(id: InstanceId): IO[T] = IO.fromTry(get(id))
	
	def any: Try[T] = default.orElse(overrides.values.headOption).toRight(
		new RuntimeException("No default or instance configuration defined")
	).toTry
}

object PerInstance {
	def apply[T](overrides: Map[InstanceId, T]): PerInstance[T] = apply(None, overrides)
	def global[T](value: T): PerInstance[T] = apply(Some(value), Map.empty)
}

case class NetworkConfig(
	bindAddress: String,
	advertisedAddress: String,
	port: Int,
	adminPort: Int,
	grpcPort: Int,
) {
	def advertisedSocket = InetSocketAddress.createUnresolved(advertisedAddress, port)
	def advertisedAdminSocket = InetSocketAddress.createUnresolved(advertisedAddress, adminPort)
	def bindGrpcSocket = InetSocketAddress(bindAddress, grpcPort)
}

case class ClusterId(id: String)

case class ClusterInstance(id: InstanceId, tasks: NonEmptyList[TaskId]) {
	val peerId: RaftPeerId = RaftPeerId.valueOf(id.id)
}

case class ClusterConfig private(
	id: ClusterId,
	tasks: NonEmptyList[TaskId],
	instances: NonEmptyList[ClusterInstance],
	networkConfig: PerInstance[NetworkConfig],
	numPartitions: Int,
	maxBatchSize: Int,
	dataRoot: String,
	evalTimeout: FiniteDuration,
	grpcRetry: RetryPolicy[IO, Any]
) {
	val numTasks = tasks.size
	val numInstances = instances.size

	def groupInstances(taskId: TaskId): Try[NonEmptyList[ClusterInstance]] = {
		NonEmptyList.fromList(instances.filter(_.tasks.contains_(taskId))).toRight(
			new RuntimeException(s"No instances for task: ${taskId}. Instances:\n${instances.toList.mkString("\n")}")
		).toTry
	}

	def raftGroup(taskId: TaskId): Try[RaftGroup] = {
		for {
			peerInstances <- groupInstances(taskId)
			peers <- peerInstances.traverse { instance =>
				networkConfig.get(instance.id).map { nc =>
					RaftPeer.newBuilder()
						.setId(RaftPeerId.valueOf(instance.id.id))
						.setAddress(nc.advertisedSocket)
						.setAdminAddress(nc.advertisedAdminSocket)
						.build()
				}
			}
		} yield RaftGroup.valueOf(groupId(taskId), peers.toList*)
	}

	def clientConfig: ClientConfig = {
		val nc = networkConfig.any.get
		ClientConfig(nc.advertisedAddress, nc.grpcPort, retryPolicy = grpcRetry)
	}

	def groupId(taskId: TaskId): RaftGroupId = {
		// deterministic a hash of the cluster and task IDs
		val bytes = s"${id.id}-${taskId.id}".getBytes(StandardCharsets.UTF_8)
		RaftGroupId.valueOf(UUID.nameUUIDFromBytes(bytes))
	}

	def taskFor(partition: PartitionId): TaskId = TaskId(partition.id % numTasks)
	
	def allPartitions = (0 until numPartitions).map(PartitionId.apply)
	
	private val taskToPartitionMap: Map[TaskId, NonEmptyList[PartitionId]] = tasks.map { taskId =>
		(taskId, NonEmptyList.fromListUnsafe(allPartitions.filter(p => taskFor(p) === taskId).toList))
	}.toList.toMap

	def partitionsIn(task: TaskId): NonEmptyList[PartitionId] = {
		taskToPartitionMap.get(task).getOrElse { throw new RuntimeException(s"Invalid TaskId: $task") }
	}

	def partitionBatches[A](values: NonEmptyList[A], keyFn: A => Any): NonEmptyList[(TaskId, NonEmptyList[Partitioned[NonEmptyList[A]]])] = {
		val partitions = values.groupByNem(v => partitionKey(keyFn(v))).toNel
		val tasks = partitions.groupByNem(pair => taskFor(pair._1)).toNel
		tasks.map { case (taskId, partitionedList) =>
			val batch = partitionedList.map { case (partitionId, value) => Partitioned(partitionId, value) }
			(taskId, batch)
		}
	}

	def partitionKey(value: Any) = PartitionId(rawPartitionKey(value))

	def randomPartition(using rnd: Random[IO]): IO[PartitionId] = {
		rnd.nextIntBounded(numPartitions).map(PartitionId.apply)
	}

	// TODO make much better
	private def rawPartitionKey(value: Any) = {
		ClusterConfig.posMod(value.hashCode(), numPartitions)
	}

}

object ClusterConfig {
	private def genIds(numInstances: Int): Try[NonEmptyList[InstanceId]] =
		NonEmptyList.fromList(
			Range(0, numInstances).map(i => InstanceId(s"instance-$i")).toList
		).toRight(new RuntimeException("numInstances cannot be 0")).toTry

	// generate a random ephemeral cluster config on localhost. data files are removed on release
	def ephemeral(
		numTasks: Int = 2,
		numPartitions: Int = 2,
		numInstances: Int = 2,
		maxBatchSize: Int = 32,
		evalTimeout: FiniteDuration = 2.seconds,
		tempDirResource: Resource[IO, String] = tempDir(),
	): Resource[IO, ClusterConfig] = {
		tempDirResource.evalMap { dataRoot =>
			local(
				dataRoot = dataRoot.toString,
				clusterId = None,
				numInstances = numInstances,
				numTasks = numTasks,
				numPartitions = numPartitions,
				maxBatchSize = maxBatchSize,
				evalTimeout = evalTimeout,
			)
		}
	}

	def persistentLocal(
		dataRoot: String,
		clusterId: Option[String] = None,
		numTasks: Int = 2,
		numPartitions: Int = 2,
		numInstances: Int = 2,
		maxBatchSize: Int = 32,
		evalTimeout: FiniteDuration = 2.seconds,
	): IO[ClusterConfig] = {
		local(
			dataRoot = dataRoot,
			clusterId = clusterId,
			numInstances = numInstances,
			numTasks = numTasks,
			numPartitions = numPartitions,
			maxBatchSize = maxBatchSize,
			evalTimeout = evalTimeout
		)
	}

	def make(
		dataRoot: String,
		instances: NonEmptyList[InstanceId],
		networkConfig: PerInstance[NetworkConfig],
		numTasks: Int,
		numPartitions: Int,
		maxBatchSize: Int,
		evalTimeout: FiniteDuration,
		clusterId: Option[String] = None,
		grpcRetry: RetryPolicy[IO, Any] = Retry.default
	): Try[ClusterConfig] = {
		assignTasks(numTasks, instances).map { (tasks, instances) =>
			new ClusterConfig(
				id = ClusterId(clusterId.getOrElse("cluster")),
				tasks = tasks,
				numPartitions = numPartitions,
				instances = instances,
				maxBatchSize = maxBatchSize,
				networkConfig = networkConfig,
				dataRoot = dataRoot,
				evalTimeout = evalTimeout,
				grpcRetry = grpcRetry
			)
		}
	}

	private def local(
		dataRoot: String,
		clusterId: Option[String],
		numInstances: Int,
		numTasks: Int,
		numPartitions: Int,
		maxBatchSize: Int,
		evalTimeout: FiniteDuration,
		// allow one retry to resolve leadership changes transparently
		grpcRetry: RetryPolicy[IO, Any] = RetryPolicies.limitRetries(1)
	): IO[ClusterConfig] = {
		for {
			instanceIds <- IO.fromTry(genIds(numInstances))
			(tasks, instances) <- IO.fromTry(assignTasks(numTasks, instanceIds))
			networkConfig <- instances.traverse { instance =>
				// on localhost, each instance needs its own unique set of ports
				for {
					port <- freeLocalPort
					adminPort <- freeLocalPort
					grpcPort <- freeLocalPort
				} yield (instance.id -> NetworkConfig(
					"127.0.0.1",
					"127.0.0.1",
					port,
					adminPort,
					grpcPort,
				))
			}
		} yield new ClusterConfig(
			id = ClusterId(clusterId.getOrElse("cluster")),
			tasks = tasks,
			numPartitions = numPartitions,
			instances = instances,
			maxBatchSize = maxBatchSize,
			networkConfig = PerInstance(networkConfig.toList.toMap),
			dataRoot = dataRoot,
			evalTimeout = evalTimeout,
			grpcRetry = grpcRetry
		)
	}
	
	private def assignTasks(numTasks: Int, ids: NonEmptyList[InstanceId]): Try[(NonEmptyList[TaskId], NonEmptyList[ClusterInstance])] = {
		// each task is assigned to three consecutive instances, with wraparound
		// i.e. task 0 is assigned to instance 0, -1, & -2
		val numInstances = ids.length
		for {
			tasks <- NonEmptyList.fromList(Range(0, numTasks).map(TaskId.apply).toList)
				.toRight(new RuntimeException("numTasks cannot be 0")).toTry
			instances <- ids.zipWithIndex.traverse { (instanceId, instanceIndex) =>
				val instanceTasks = tasks.filter { taskId =>
					val base = taskId.id
					List(base, base + 1, base + 2).exists(taskId => posMod(taskId, numInstances) === instanceIndex)
				}
				NonEmptyList.fromList(instanceTasks)
					.toRight(new RuntimeException(s"configuration (${numTasks} tasks and ${numInstances} instances) would leave instance ${instanceId} without any tasks to replicate")).toTry
					.map { instanceTasks => ClusterInstance(instanceId, instanceTasks) }
			}
		} yield (tasks, instances)
	}
	
	private def freeLocalPort: IO[Int] = {
		IO {
			val socket = ServerSocket(0)
			val port = socket.getLocalPort()
			socket.close()
			port
		}
	}

	def tempDir(desc: String = ""): Resource[IO, String] =
		Resource.make(
			IO.blocking(os.temp.dir(prefix = s"corama-$desc"))
		)(deleteRecursive).map(_.toString)

	private def deleteRecursive(root: os.Path): IO[Unit] = IO.blocking(os.remove.all(root))

	// always returns in the range (0..size)
	def posMod(i: Int, size: Int) = {
		val mod = i % size
		if (mod < 0) {
			mod + size
		} else {
			mod
		}
	}
}
