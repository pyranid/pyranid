/*
 * Copyright 2015-2022 Transmogrify LLC, 2022-2026 Revetware LLC.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may obtain a copy at https://www.apache.org/licenses/LICENSE-2.0
 */
package com.pyranid;

import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.oracle.OracleContainer;
import org.testcontainers.utility.DockerImageName;

import javax.sql.DataSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Testcontainers
class OracleLexicalIT {
	@Container private static final OracleContainer DATABASE = new OracleContainer(DockerImageName.parse(
			System.getProperty("oracle.integration.image", "gvenzl/oracle-free:23-slim-faststart")).asCompatibleSubstituteFor("gvenzl/oracle-free"))
			.withUsername("pyranid").withPassword("pyranid");

	@Test
	void flatCommentsExposeFollowingNamedParameters() { SqlCompilerIntegrationSupport.verifyFlatComments(source(), DatabaseType.ORACLE); }

	@Test
	void nationalAlternativeQuotesProtectApostrophesAndLiteralParameterText() { SqlCompilerIntegrationSupport.verifyOracleNationalQuotes(source()); }

	@Test
	void jsonMembersAcceptNumericLiteralsAndBindNamedValues() throws Exception {
		String literal = "SELECT JSON_OBJECT('answer':42 RETURNING VARCHAR2) FROM dual";
		try (var connection = source().getConnection(); var statement = connection.prepareStatement(literal);
				 var result = statement.executeQuery()) {
			assertTrue(result.next());
			assertEquals("{\"answer\":42}", result.getString(1));
		}
		for (int capacity : new int[]{0, 16}) {
			Database db = Database.with(source(), DatabaseType.ORACLE).parsedSqlCacheCapacity(capacity).build();
			assertThrows(IllegalArgumentException.class, () -> db.query("SELECT JSON_OBJECT('answer' VALUE :1) FROM dual"));
			assertEquals("{\"answer\":42}", db.query(literal).fetchObject(String.class).orElseThrow());
			String sql = "SELECT CASE WHEN JSON_EQUAL(JSON_OBJECT(UPPER('answer'):42, 'outer':JSON{'items':[{'a':1}]}, "
					+ ":key:2, 'bound'::value RETURNING JSON), :expected) THEN 1 ELSE 0 END FROM dual";
			assertEquals(1, db.query(sql).bind("key", "two").bind("value", 7)
					.bind("expected", "{\"ANSWER\":42,\"outer\":{\"items\":[{\"a\":1}]},\"two\":2,\"bound\":7}")
					.fetchObject(Integer.class).orElseThrow());
			String expressions = "SELECT CASE WHEN JSON_EQUAL(JSON_OBJECT(q'!a:b!':1, 'c'||'d':2, 'e' /* keep */ :3, "
					+ "CASE WHEN :flag=1 THEN 'f' ELSE 'g' END:4, 'arr':JSON_ARRAY({'h':5})), :expected) THEN 1 ELSE 0 END FROM dual";
			assertEquals(1, db.query(expressions).bind("flag", 1)
					.bind("expected", "{\"a:b\":1,\"cd\":2,\"e\":3,\"f\":4,\"arr\":[{\"h\":5}]}")
					.fetchObject(Integer.class).orElseThrow());
		}
	}

	private static DataSource source() {
		return new AbstractPortableJdbcIntegrationTests.DriverManagerDataSource(DATABASE.getJdbcUrl(), DATABASE.getUsername(), DATABASE.getPassword());
	}
}
