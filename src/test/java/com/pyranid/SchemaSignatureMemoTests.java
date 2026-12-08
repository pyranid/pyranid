/*
 * Copyright 2015-2022 Transmogrify LLC, 2022-2026 Revetware LLC.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may obtain a copy of the License at https://www.apache.org/licenses/LICENSE-2.0
 */
package com.pyranid;

import org.hsqldb.jdbc.JDBCDataSource;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class SchemaSignatureMemoTests {
	@Test
	void theSameExecutionReadsASignatureOnceEvenWithFreshMetadataObjects() {
		DefaultResultSetMapper mapper = mapper();
		AtomicInteger reads = new AtomicInteger();
		var query = database().query("VALUES (1), (2)");
		for (int execution = 1; execution <= 2; execution++) {
			List<String> signatures = query.fetchList(row -> Optional.of(mapper.schemaSignatureFor(
					row.statementContext(), JdbcCallbackContext.delegate(ResultSet.class, row.resultSet()), metadata("id", reads))));
			assertEquals(2, signatures.size());
			assertEquals(signatures.get(0), signatures.get(1));
			assertEquals(execution, reads.get(), "A new execution must inspect its own schema");
		}
	}

	@Test
	void nestedAndUnrelatedCursorsAndDialectsCannotHitTheOuterExecutionMemo() {
		DefaultResultSetMapper mapper = mapper();
		Database db = database();
		var foreignContext = StatementContext.with(Statement.of("other", "VALUES (1)"),
				Database.with(new JDBCDataSource(), DatabaseType.POSTGRESQL).build()).build();
		ResultSet otherRows = (ResultSet) Proxy.newProxyInstance(ResultSet.class.getClassLoader(), new Class<?>[]{ResultSet.class},
				(proxy, method, args) -> { throw new AssertionError("Lookup must only compare cursor identity"); });
		AtomicInteger reads = new AtomicInteger();
		db.query("VALUES (1)").fetchObject(outer -> {
			var outerRows = JdbcCallbackContext.delegate(ResultSet.class, outer.resultSet());
			var context = outer.statementContext();
			String original = mapper.schemaSignatureFor(context, outerRows, metadata("original", reads));
			assertNotEquals(original, mapper.schemaSignatureFor(context, otherRows, metadata("other", reads)));
			assertNotEquals(original, mapper.schemaSignatureFor(foreignContext, outerRows, metadata("foreign", reads)));
			db.query("VALUES (2)").fetchObject(inner -> {
				assertNotEquals(original, mapper.schemaSignatureFor(inner.statementContext(),
						JdbcCallbackContext.delegate(ResultSet.class, inner.resultSet()), metadata("inner", reads)));
				return Optional.of(1);
			});
			assertEquals(original, mapper.schemaSignatureFor(context, outerRows, metadata("unread", reads)));
			return Optional.of(1);
		});
		assertEquals(4, reads.get());
	}

	@Test
	void mapperNormalizationAndFailedMetadataReadsCannotPoisonTheActiveSignature() {
		DefaultResultSetMapper root = mapper();
		DefaultResultSetMapper turkish = (DefaultResultSetMapper) ResultSetMapper.withNormalizationLocale(Locale.forLanguageTag("tr")).build();
		AtomicInteger reads = new AtomicInteger();
		database().query("VALUES (1)").fetchObject(row -> {
			var rows = JdbcCallbackContext.delegate(ResultSet.class, row.resultSet());
			var context = row.statementContext();
			var failing = (ResultSetMetaData) Proxy.newProxyInstance(ResultSetMetaData.class.getClassLoader(),
					new Class<?>[]{ResultSetMetaData.class}, (proxy, method, args) -> { throw new SQLException("metadata unavailable"); });
			assertEquals("metadata unavailable", assertThrows(SQLException.class, () -> root.schemaSignatureFor(context, rows, failing)).getMessage());
			var metadata = metadata("\u0130", reads);
			String rootSignature = root.schemaSignatureFor(context, rows, metadata);
			assertNotEquals(rootSignature, turkish.schemaSignatureFor(context, rows, metadata));
			assertEquals(rootSignature, root.schemaSignatureFor(context, rows, metadata));
			assertEquals(3, reads.get());
			return Optional.of(1);
		});
	}

	private static DefaultResultSetMapper mapper() {
		return (DefaultResultSetMapper) ResultSetMapper.withDefaultConfiguration();
	}

	private static Database database() {
		JDBCDataSource source = new JDBCDataSource();
		source.setUrl("jdbc:hsqldb:mem:schema_signatures");
		source.setUser("sa");
		return Database.with(source, DatabaseType.GENERIC).build();
	}

	private static ResultSetMetaData metadata(String label, AtomicInteger reads) {
		return (ResultSetMetaData) Proxy.newProxyInstance(ResultSetMetaData.class.getClassLoader(), new Class<?>[]{ResultSetMetaData.class},
				(proxy, method, args) -> switch (method.getName()) {
					case "getColumnCount" -> 1;
					case "getColumnLabel" -> {
						reads.incrementAndGet();
						yield label;
					}
					case "getColumnType" -> Types.INTEGER;
					case "getColumnTypeName" -> "INTEGER";
					default -> throw new AssertionError(method.getName());
				});
	}
}
