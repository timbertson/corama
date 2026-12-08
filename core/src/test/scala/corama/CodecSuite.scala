package corama

import cats.syntax.all.*
import weaver.scalacheck.Checkers
import Fixtures.*
import cats.Show
import corama.internal.HexString
import org.scalacheck.Gen
import izumi.reflect.Tag

trait CodecSuite { self: CoramaSuite =>
	def testEncoded[A](desc: String, genEncoded: Gen[(Codec[A], Encoded[A])]) = {
		test(s"$desc codec roundtrip") {
			forall.withConfig(checkConfig
			)(genEncoded) { (codec, encoded) =>
				val decoded = Codec.decode(codec, encoded.bytes)
				val cls = encoded.value.getClass
				expect(
					clue(hint(cls))
					.as(clue(hint(HexString.slowDebug(encoded.bytes))))
					.as(clue(decoded)).toOption
					== Some(clue(encoded.value))
				)
			}
		}
	}

	def testCodec[A](genModel: Gen[A])(using codec: Codec[A])(using tag: Tag[A]) = {
		val genEncoded = genModel.map { model =>
			(codec, Encoded(model))
		}
		testEncoded(tag.toString, genEncoded)
	}
}

object BuiltinCodecSuite extends CoramaSuite with CodecSuite {
	testEncoded("builtin", genEncoded)
}
