package corama.server

import org.scalacheck.Gen

object StorageUtil {
	val genUpdates: Gen[List[PStateUpdate]] = for {
		keyCount <- Gen.choose(10, 50)
		keys <- Gen.listOfN(keyCount, Fixtures.genBytesValue)
		keySet = keys.toSet
		genUpdate = for {
			key <- Gen.oneOf(keySet)
			value <- Gen.option(Fixtures.genBytes)
		} yield PStateUpdate(PStateKey(key), value)
		updateCount <- Gen.choose(5, 100)
		updates <- Gen.listOfN(updateCount, genUpdate)
	} yield updates
}
