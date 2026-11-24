package corama.server

import org.scalacheck.Gen
import corama.Bytes

object StorageUtil {
	// keys are generated as `prefix ++ element` so that scans have real prefix
	// structure. The element length is fixed so Expected can recover the prefixes
	// from the keys (dropping the last elemLen bytes).
	val elemLen = 4

	val genUpdates: Gen[List[PStateUpdate]] = for {
		prefixCount <- Gen.choose(1, 5)
		prefixes <- Gen.listOfN(prefixCount, Fixtures.genBytesValue)

		genKey = for {
			prefix <- Gen.oneOf(prefixes)
			elem <- Gen.listOfN(elemLen, Gen.asciiPrintableChar.map(_.toByte)).map(_.toArray)
		} yield PStateKey(Bytes.Value(prefix.raw ++ elem))
		keyCount <- Gen.choose(10, 50)
		keySet <- Gen.listOfN(keyCount, genKey).map(_.toSet)

		genUpdate = for {
			key <- Gen.oneOf(keySet.toList)
			value <- Gen.option(Fixtures.genBytes)
		} yield PStateUpdate(key, value)
		updateCount <- Gen.choose(5, 100)
		updates <- Gen.listOfN(updateCount, genUpdate)
	} yield updates
}
