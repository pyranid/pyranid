/*
 * Copyright 2015-2022 Transmogrify LLC, 2022-2026 Revetware LLC.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may obtain a copy at https://www.apache.org/licenses/LICENSE-2.0
 */
package com.pyranid;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.sql.DataSource;
import java.nio.file.Path;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class SqliteLexicalIT {
	@TempDir Path directory;
	@Test
	void flatCommentsAndBracketIdentifiersPreserveTheirSeparateBoundaries() {
		DataSource source = new AbstractPortableJdbcIntegrationTests.DriverManagerDataSource("jdbc:sqlite:" + directory.resolve("lexical.db"), null, null);
		SqlCompilerIntegrationSupport.verifyFlatComments(source, DatabaseType.SQLITE);
		for (int capacity : new int[]{0, 16}) {
			Database database = Database.with(source, DatabaseType.SQLITE).parsedSqlCacheCapacity(capacity).build();
			assertEquals(42, database.query("SELECT [value:ignored] FROM (SELECT :value AS [value:ignored]) "
					+ "/* outer /* inner */ WHERE [value:ignored]=:value").bind("value", 42).fetchObject(Integer.class).orElseThrow());
		}
	}
	@Test
	void nativeMarkersCannotSilentlyShiftAnUpdateBinding() {
		DataSource source = new AbstractPortableJdbcIntegrationTests.DriverManagerDataSource(
				"jdbc:sqlite:" + directory.resolve("markers.db"), null, null);
		Database database = Database.with(source, DatabaseType.SQLITE).build();
		database.query("CREATE TABLE items(id INTEGER PRIMARY KEY, value TEXT)").execute();
		database.query("INSERT INTO items VALUES (1, 'original')").execute();
		for (String marker : List.of("@legacy", "$legacy", ":1", "#legacy", "$tag$$tag$")) {
			assertThrows(IllegalArgumentException.class, () -> database.query("UPDATE items SET value=" + marker + " WHERE id=:id")
					.bind("id", 1).execute());
			assertEquals("original", database.query("SELECT value FROM items WHERE id=1").fetchObject(String.class).orElseThrow());
		}
		assertEquals(17, database.query("SELECT 🚀$key FROM (SELECT :value AS 🚀$key)").bind("value", 17).fetchObject(Integer.class).orElseThrow());
	}

}
