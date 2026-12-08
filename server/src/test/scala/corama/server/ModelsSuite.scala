package corama.server

import corama.CodecSuite
import corama.CoramaSuite
import corama.server.Fixtures.*
import org.scalacheck.Gen
import corama.Bytes

object ModelsSuite extends CoramaSuite with CodecSuite {
	testCodec(genReplicationUpdate)

	testCodec(genPStateUpdate)

	testCodec(genPStateKey)

	testCodec(Gen.option(genBytes.map(Bytes.Value.apply)))

	testCodec(Gen.option(Gen.stringOf(Gen.alphaChar)))

	testCodec(genDepotAppends)
}
