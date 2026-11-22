package corama.client

import corama.api.rpc
import io.grpc.Metadata
import cats.effect.kernel.Resource
import cats.effect.IO
import cats.effect.std.Dispatcher
import flogger.Log
import cats.effect.SyncIO
import flogger.SyncIOLogging

class ApiClient(val stub: rpc.CoramaFs2Grpc[IO, Metadata])

object ApiClient extends SyncIOLogging {
	def apply(config: ClientConfig)(using log: Log[SyncIO]): Resource[IO, ApiClient] = {
		for {
			dispatcher <- Dispatcher.sequential[IO]
			_ <- Resource.eval(log.debug(s"connecting to GRPC service on ${config.address}:${config.port}").to[IO])
			channel <- GrpcChannel(config.address, config.port)
			stub = rpc.CoramaFs2Grpc.stub(dispatcher, channel)
		} yield new ApiClient(rpc.CoramaFs2Grpc.stub(dispatcher, channel))
	}
}
