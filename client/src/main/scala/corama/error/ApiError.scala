package corama.error

import corama.InstanceId
import io.grpc.Status
import io.grpc.Status.Code
import awry.TaggedError
import cats.Show

sealed trait ErrorTag {
	def grpcCode: Status.Code
}

type ApiError = TaggedError[ErrorTag]

object ApiError {
	import ErrorTag._
	private def apply(tag: ErrorTag) = TaggedError(tag, tag)
	def notLeader(leader: Option[InstanceId]) = apply(NotLeader(leader))
	def notFound(msg: String) = TaggedError(s"Not found: $msg", NotFound)
	val timeout = apply(Timeout)
}

object ErrorTag {
	implicit val show: Show[ErrorTag] = Show.show {
		case NotLeader(leader) => s"NotLeader (current: ${leader})"
		case NotFound => "NotFound"
		case Timeout => "Timeout"
		case Unknown => "Unknown"
	}

	case class NotLeader(val leader: Option[InstanceId]) extends ErrorTag {
		def grpcCode: Code = Code.UNAVAILABLE
	}

	case object NotFound extends ErrorTag {
		def grpcCode: Code = Code.NOT_FOUND
	}

	case object Timeout extends ErrorTag {
		def grpcCode: Code = Code.DEADLINE_EXCEEDED
	}

	case object Unknown extends ErrorTag {
		def grpcCode: Code = Code.UNKNOWN
	}
}
