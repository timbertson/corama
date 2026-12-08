package corama.server

import corama.CoramaSuite

object PropocalContextSuite extends CoramaSuite {
	test("discardUpToIncluding is a no-op when there are no committed entries".ignore)

	test("discardUpToIncluding drops all entries when all committed are < target".ignore)

	test("discardUpToIncluding drops all entries <= or uncommitted prior to the first greater item".ignore)

	test("discardUpToIncluding does not drop uncommitted items after the target".ignore)
}
