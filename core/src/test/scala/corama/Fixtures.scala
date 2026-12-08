package corama

import org.scalacheck.Gen
import corama.error.Util.*

trait Fixtures {
	val genHandful = Gen.choose(1, 10)
	val genName = Gen.choose(2, 10).flatMap(n => Gen.stringOfN(n, Gen.alphaNumChar))
	val genDepotId = genName.map(DepotId.apply)
	val genPartitionId = Gen.choose(0, 100).map(PartitionId.apply)
	val genPStateId = genName.map(PStateId.apply)
	
	private def encodedAny[A](value: Gen[A])(using codec: Codec[A]): Gen[(Codec[Any], Encoded[Any])] =
		value.map { v => (codec.asAnyF, Encoded(v).asAnyF) }

	private def encodedListAny[A](value: Gen[A])(using codec: Codec[A]) =
		encodedAny(genHandful.flatMap(Gen.listOfN(_, value)))

	private def encodedTupleAny[A](value: Gen[A])(using codec: Codec[A]) =
		encodedAny(Gen.zip(value, value, value))

	val genEncoded: Gen[(Codec[Any], Encoded[Any])] = Gen.oneOf(
		encodedAny(genName),
		encodedListAny(genName),
		encodedTupleAny(genName),

		encodedAny(Gen.long),
		encodedListAny(Gen.long),
		encodedTupleAny(Gen.long),

		encodedAny(Gen.oneOf(true, false)),
		encodedListAny(Gen.oneOf(true, false)),

		encodedAny(Gen.choose(Short.MinValue, Short.MaxValue).map(_.toShort)),

		encodedAny(Gen.either(genName, Gen.long)),
		encodedTupleAny(Gen.either(genName, Gen.long)),
		encodedListAny(Gen.either(genName, Gen.long)),

		encodedAny(Gen.option(genName)),
		encodedTupleAny(Gen.option(genName)),
		encodedListAny(Gen.option(genName)),

		encodedListAny(Gen.const(())),
	)
}
object Fixtures extends Fixtures
