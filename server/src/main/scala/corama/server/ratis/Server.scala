package corama.server.ratis

import corama.api.rpc
import corama.server.IOMap
import corama.server.ratis.RatisStateMachine
import corama.server.db.DbPStateView
import corama.*
import corama.server.*
import cats.effect.IO
import cats.effect.kernel.Resource
import cats.syntax.all.*
import fs2.io.file.Files
import fs2.io.file.Path
import org.apache.ratis.conf.RaftProperties
import org.apache.ratis.grpc.GrpcConfigKeys
import org.apache.ratis.protocol.exceptions.AlreadyExistsException
import org.apache.ratis.server.RaftServer
import org.apache.ratis.server.RaftServerConfigKeys

import java.io.File
import scala.concurrent.blocking
import scala.jdk.CollectionConverters.*
import flogger.Log
import flogger.IOLogging
import corama.server.ClusterConfig
import java.net.InetSocketAddress
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder
import corama.ActiveResource
import cats.data.NonEmptyList
import corama.error.Util
import cats.effect.SyncIO
import cats.effect.unsafe.IORuntime

trait Server {
	def instanceId: InstanceId
}

class RatisServer(val instanceId: InstanceId, val server: RaftServer, val client: RatisClusterClient) extends Server

object Server extends IOLogging {
	private [corama] def apply(config: ClusterConfig, topologies: Topologies, instance: ClusterInstance, clusterClient: RatisClusterClient)(using log: Log[SyncIO]):
		ActiveResource[IO, Server] =
	{
		val storagePath = Path(s"${config.dataRoot}/node-${instance.id.id}")

		val res: Resource[IO, (Server, IO[Nothing])] = for {
			networkConfig <- Resource.eval(config.networkConfig.getIO(instance.id))
			_ <- Resource.eval(log.debug(s"Creating $storagePath").to[IO])
			_ <- Resource.eval(Files.forIO.createDirectories(storagePath))

			firstGroup <- Resource.eval(IO.fromTry(config.raftGroup(instance.tasks.head)))

			props = {
				val props = new RaftProperties()
				GrpcConfigKeys.Server.setPort(props, networkConfig.port)
				GrpcConfigKeys.Admin.setPort(props, networkConfig.adminPort)
				RaftServerConfigKeys.setStorageDir(props, List(storagePath.toNioPath.toFile()).asJava)
				props
			}

			proposerId = LocalProposer.generateId.unsafeRunSync()
			stateMachines <- Resource.eval(instance.tasks.traverse { task =>
				StateMachineLogic(task, proposerId).map { logic =>
					(config.groupId(task), new RatisStateMachine(logic, IORuntime.global))
				}
			})
			stateMachineMap = IOMap(stateMachines)
			server <- Resource.fromAutoCloseable(IO(RaftServer.newBuilder()
				.setServerId(instance.peerId)
				.setGroup(firstGroup)
				.setProperties(props)
				.setStateMachineRegistry(groupId => stateMachineMap.get(groupId).toTry.get)
				.build()
			))
			
			(incomingEvalRouter, evalRouterBg) <- IncomingEvalRouter(config).resource

			_ <- Resource.eval(log.info(s"Starting server on ${networkConfig}").to[IO])
			_ <- Resource.eval(IO.blocking {
				server.start()
			})

			// server builder only takes one group; must add the rest after startup
			_ <- Resource.eval(joinGroups(clusterClient, instance))

			(taskResources, bg) <- ActiveResource.parTraverse(instance.tasks) { taskId =>
				val groupId = config.groupId(taskId)
				ActiveResource(for {
					stateMachine <- Resource.eval(IO.fromEither(stateMachineMap.get(groupId)))
					speculativeState = new SpeculativeState(
						new DbPStateView(stateMachine.db),
						stateMachine.viewContexts
					)
					proposer = LocalProposer(server, groupId, proposerId)
					(serverTask, bg) <- ServerTask.resource(
						instance.id,
						taskId,
						config,
						clusterClient,
						topologies,

						// state
						speculativeState,
						new RatisRepLog(proposer),
						stateMachine,
						new RatisTaskLeadership(taskId, server.getDivision(config.groupId(taskId))),
						incomingEvalRouter,
					).resource
				} yield (
					(taskId, serverTask), // serverTask KV
					bg
				))
			}.resource
			
			requestResolver = new RequestResolver(config, topologies)
			instanceController = new InstanceController(config, topologies, requestResolver, incomingEvalRouter, IOMap(taskResources))
			apiController = new ApiController(config, clusterClient, requestResolver)

			_ <- grpcServer(networkConfig.bindGrpcSocket, instanceController, apiController)

		} yield (new RatisServer(instance.id, server, clusterClient), Util.joinNothings(List(bg, evalRouterBg)))
		
		ActiveResource(res)
	}

	// add any groups not already registered (e.g. recovered from storage on restart)
	private def joinGroups(client: RatisClusterClient, instance: ClusterInstance)(using log: Log[SyncIO]): IO[Unit] = {
		instance.tasks.traverse_ { taskId =>
			client.invokeRaft(taskId) { client =>
				log.debug(s"joining group ${client.group.getGroupId()} of size ${client.group.getPeers().size()} for task ${taskId}").to[IO] *>
				IO(blocking {
					client.raft.getGroupManagementApi(instance.peerId).add(client.group, true)
				})
			}.void.recover {
				case e: AlreadyExistsException => ()
			}
		}
	}

	private def grpcServer(
		address: InetSocketAddress,
		instanceController: InstanceController,
		apiController: ApiController,
	)(using log: Log[SyncIO]): Resource[IO, io.grpc.Server] = {
		import fs2.grpc.syntax.all._
		for {
			instanceService <- rpc.CoramaInstanceFs2Grpc.bindServiceResource(instanceController)
			apiService <- rpc.CoramaFs2Grpc.bindServiceResource(apiController)
			server <- NettyServerBuilder
				.forAddress(address)
				.addService(instanceService)
				.addService(apiService)
				.resource[IO]
			_ <- Resource.eval(log.debug(s"starting GRPC service on ${address}").to[IO])
			_ <- Resource.eval(IO(server.start()))
		} yield server
	}

	class InMemoryServer(
		val instanceId: InstanceId,
		val instanceController: InstanceController,
		val apiController: ApiController,
	) extends Server

	def inMemory(
		config: ClusterConfig,
		topologies: Topologies,
		clusterClient: InMemoryClusterClient,
		instance: ClusterInstance
	)(using log: Log[SyncIO]): ActiveResource[IO, InMemoryServer] = {
		val res = for {
			(incomingEvalRouter, evalRouterBg) <- IncomingEvalRouter(config).resource
			taskResources <- instance.tasks.traverse { taskId =>
				for {
					pstate <- Resource.eval(PStateView.inMemory.to[IO])
					pendingWrites <- Resource.eval(ProposalContexts[ReplicationUpdate].to[IO])
					speculativeState = new SpeculativeState(pstate, pendingWrites)
					proposerId = LocalProposer.generateId.unsafeRunSync()
					stateMachine <- Resource.eval(StateMachine.inMemory(taskId, proposerId))
					group <- Resource.eval(InMemoryGroup(config, taskId))
					replog <- Resource.eval(RepLog.inMemory(instance.id, group))
					(serverTask, bg) <- ServerTask.resource(
						instance.id,
						taskId,
						config,
						clusterClient,
						topologies,

						speculativeState,
						replog,
						stateMachine,
						
						group.leadership(instance.id),
						incomingEvalRouter,
					).resource
				} yield (
					(taskId, serverTask), // serverTask KV
					bg
				)
			}
			serverTaskMap = IOMap(taskResources.map(_._1))
			requestResolver = new RequestResolver(config, topologies)
			instanceController = new InstanceController(config, topologies, requestResolver, incomingEvalRouter, serverTaskMap)
			bg = taskResources.parTraverse_(_.last) *> Util.neverReached
			apiController = new ApiController(config, clusterClient, requestResolver)
			server = new InMemoryServer(instance.id, instanceController, apiController)
		} yield (server, Util.joinNothings(List(bg, evalRouterBg)))
		ActiveResource(res)
	}
	
}
