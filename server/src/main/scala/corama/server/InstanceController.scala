package corama.server

import cats.syntax.all._
import io.grpc.Metadata
import cats.effect.IO
import corama.api.rpc.ContinueRequest
import com.google.protobuf.empty.Empty
import corama.api.rpc.Response
import corama.Topologies
import corama.error.Util
import corama.api.rpc.AppendRequest
import corama.api.rpc.QueryRequest
import corama.PartitionId
import corama.AckReturns
import com.google.protobuf.ByteString
import corama.TopologyId
import corama.InstanceId
import corama.internal.NodeId
import corama.api.rpc.NotifyRequest
import flogger.Log
import flogger.IOLogging
import java.time.Instant
import corama.error.Util.asAnyF
import scala.util.Failure
import scala.util.Success
import cats.effect.SyncIO
import cats.effect.Deferred
import scala.util.Try
import corama.Codec

class InstanceController(
	config: ClusterConfig,
	topologies: Topologies,
	requestResolver: RequestResolver,
	incomingEvalRouter: IncomingEvalRouter,
	tasks: IOMap[TaskId, ServerTask],
)(using log: Log[SyncIO]) extends corama.api.rpc.CoramaInstanceFs2Grpc[IO, Metadata] with IOLogging {
	private def requireLeader(id: TaskId): IO[ServerTask] = tasks.use(id) { serverTask =>
		serverTask.requireLeader.as(serverTask)
	}
	
	private def logErrors[A](desc: => String)(io: IO[A]): IO[A] = {
		io.handleErrorWith { e =>
			log.warn(s"error $desc", e).to[IO] *> IO.raiseError(e)
		}
	}

	override def append(request: AppendRequest, ctx: Metadata): IO[Response] = GrpcError.wrap {
		logErrors(s"appending to ${request.depot}") {
			for {
				waiter <- Deferred[IO, Try[AckReturns]]
				op <- IO.fromTry(requestResolver.resolveAppend(request, Some(waiter)))
				taskId = config.taskFor(op.partition)
				task <- requireLeader(taskId)
				_ <- task.append(op.value)
				result <- waiter.get.flatMap(IO.fromTry)
				serialized = Codec.encode[AckReturns](result)(using AckReturns.codec(topologies))
			} yield Response.of(value = Some(ByteString.copyFrom(serialized)))
		}
	}

	override def query(request: QueryRequest, ctx: Metadata): IO[Response] = GrpcError.wrap {
		logErrors(s"running query ${request.query}") {
			for {
				reply <- Deferred[IO, Try[Any]]
				op <- IO.fromTry(requestResolver.resolveQuery(request, Some(reply)))
				taskId = config.taskFor(op.partition)
				task <- requireLeader(taskId)
				_ <- task.enqueue(op.value)
				result <- reply.get.flatMap(IO.fromTry)
				serialized = Codec.encode(result)(using op.value.q.topology.codec.asAnyF)
			} yield Response.of(value = Some(ByteString.copyFrom(serialized)))
		}
	}

	override def notify(request: NotifyRequest, ctx: Metadata): IO[Empty] = GrpcError.wrap {
		logErrors(s"notifying evalId ${request.evalId}") {
			val value = if (request.failure) {
				Failure(new RuntimeException("Evaluation failed"))
			} else {
				Success(request.value.map(_.toByteArray()))
			}
			incomingEvalRouter.invoke(
				EvalId(request.evalId),
				EdgeId(request.edge),
				value,
			).as(Empty())
		}
	}
	
	override def continue(request: ContinueRequest, ctx: Metadata): IO[Empty] = GrpcError.wrap {
		logErrors(s"contining evalId ${request.origin.map(_.evalId)}") {
			import Util.*
			val topologyId = TopologyId(request.topologyId)
			val taskId = TaskId(request.taskId)
			for {
				task <- requireLeader(taskId)
				topology <- IO.fromTry(topologies.get(topologyId))
				originProto <- require("origin", request.origin)
				deadlineProto <- require("deadline", request.deadline)
				origin = Origin(InstanceId(originProto.instanceId), EvalId(originProto.evalId))
				partitions <- IO.fromTry {
					requireNel("partitions", request.partitions.toList).flatMap { partitions =>
						partitions.traverse { partitionEnvs =>
							requireNel("partitionEnvs", partitionEnvs.envs.toList).flatMap { envs =>
								envs.traverse { env =>
									env.items.toList.traverse { item =>
										topology.builder.vars.lookup(item.varId).flatMap { v =>
											Codec.decode(v.codec, item.value).map(v.vid -> _)
										}
									}.map(_.toMap)
								}.map { envs =>
									val edgeId = EdgeId(partitionEnvs.edgeId)
									val partitionId = PartitionId(partitionEnvs.partitionId)
									Partitioned(partitionId, (edgeId, envs.map(Env.apply)))
								}
							}
						}
					}
				}
				continuation <- IO.fromTry(topology.continuationAfter(NodeId(request.afterNode)))
				_ <- task.enqueue(ServerTask.Continue(
					Instant.ofEpochSecond(deadlineProto.seconds, deadlineProto.nanos),
					origin,
					topology.id,
					continuation,
					partitions
				))
			} yield Empty()
		}
	}
}
