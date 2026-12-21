package org.lightcouch.tests;

import static org.junit.Assert.fail;

import org.junit.Test;
import org.lightcouch.CouchDbClient;
import org.lightcouch.Document;

/**
 * Regression test for the rev validation in
 * {@code CouchDbClientBase.find(Class, String, String)} and
 * {@code CouchDbDesign.getFromDb(String, String)}.
 *
 * Before the fix these methods silently dropped the rev parameter
 * (or sent an empty one), so no IllegalArgumentException was raised.
 */
public class RevValidationTest {

	private static CouchDbClient client() {
		return new CouchDbClient("lightcouch-db-test", true, "http", "localhost", 5984, null, null);
	}

	@Test
	public void findWithNullRev() {
		assertRejectsRev(null);
	}

	@Test
	public void findWithEmptyRev() {
		assertRejectsRev("");
	}

	@Test
	public void getFromDbWithNullRev() {
		assertRejectsRevForDesign(null);
	}

	@Test
	public void getFromDbWithEmptyRev() {
		assertRejectsRevForDesign("");
	}

	// ---- helpers: keep the four cases symmetrical and explicit ----

	private static void assertRejectsRev(String rev) {
		CouchDbClient dbc = client();
		try {
			dbc.find(Document.class, "rev-validation-doc", rev);
			fail("find() accepted rev=" + rev);
		} catch (IllegalArgumentException expected) {
			// expected: "rev may not be null." / "rev may not be empty."
		}
	}

	private static void assertRejectsRevForDesign(String rev) {
		CouchDbClient dbc = client();
		try {
			dbc.design().getFromDb("_design/rev-validation", rev);
			fail("getFromDb() accepted rev=" + rev);
		} catch (IllegalArgumentException expected) {
			// expected
		}
	}
}
