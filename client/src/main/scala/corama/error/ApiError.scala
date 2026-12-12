package corama.error

import corama.InstanceId
import io.grpc.Status
import io.grpc.Status.Code
import awry.TaggedError
import cats.Show
import io.grpc.Metadata
import io.grpc.StatusRuntimeException

sealed trait ErrorTag {
	def grpcCode: Status.Code
	def setTrailers(trailers: Metadata): Unit = ()
}

type ApiError = TaggedError[ErrorTag]

object ApiError {
	import ErrorTag._
	def apply(tag: ErrorTag) = TaggedError(tag, tag)
	def notLeader(leader: Option[InstanceId]) = apply(NotLeader(leader))
	def notFound(msg: String) = TaggedError(s"Not found: $msg", NotFound)
	val timeout = apply(Timeout)
	val canceled = apply(Canceled)
}

object ErrorTag {
	implicit val show: Show[ErrorTag] = Show.show {
		case NotLeader(leader) => s"NotLeader (current: ${leader})"
		case Canceled => "Canceled"
		case NotFound => "NotFound"
		case Timeout => "Timeout"
		case Unknown => "Unknown"
	}

	val leaderHeader = Metadata.Key.of("x-corama-current-leader", Metadata.ASCII_STRING_MARSHALLER)

	case class NotLeader(val leader: Option[InstanceId]) extends ErrorTag {
		def grpcCode: Code = Code.UNAVAILABLE
		override def setTrailers(trailers: Metadata): Unit = {
			trailers.put(leaderHeader, leader.map(_.id).getOrElse(""))
		}
	}
	
	def extract(err: Throwable): ErrorTag = {
		err match {
			case err: StatusRuntimeException => err.getStatus().getCode() match {
				case Code.UNAVAILABLE => {
					val trailers = Option(err.getTrailers)
					val maybeEmptyLeaderHint = trailers.flatMap { trailers =>
						Option(trailers.get(leaderHeader))
					}
					maybeEmptyLeaderHint match {
						case None => Unknown
						case Some(hint) =>
							NotLeader(Option.when(hint.nonEmpty)(InstanceId(hint)))
					}
				}
				case Code.NOT_FOUND => NotFound
				case Code.DEADLINE_EXCEEDED => Timeout
				case Code.CANCELLED => Canceled
				case _ => Unknown
			}

			case _ => Unknown
		}
	}

	case object NotFound extends ErrorTag {
		def grpcCode: Code = Code.NOT_FOUND
	}

	case object Timeout extends ErrorTag {
		def grpcCode: Code = Code.DEADLINE_EXCEEDED
	}

	// Canceled can be triggered by notLeader, but also by other errors
	case object Canceled extends ErrorTag {
		def grpcCode: Code = Code.CANCELLED
	}

	case object Unknown extends ErrorTag {
		def grpcCode: Code = Code.UNKNOWN
	}
}
