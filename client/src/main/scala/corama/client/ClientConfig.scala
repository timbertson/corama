package corama.client

import cats.effect.IO

case class ClientConfig(
	address: String,
	port: Int,
	retryPolicy: retry.RetryPolicy[IO, Any] = Retry.default
)
