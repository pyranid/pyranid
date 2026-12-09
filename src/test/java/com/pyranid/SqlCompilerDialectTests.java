/*
 * Copyright 2015-2022 Transmogrify LLC, 2022-2026 Revetware LLC.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may obtain a copy at https://www.apache.org/licenses/LICENSE-2.0
 */
package com.pyranid;

import org.hsqldb.jdbc.JDBCDataSource;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

class SqlCompilerDialectTests {
	@Test
	void blockCommentsEndAtTheFirstCloserOnlyInNonNestingModes() {
		String sql = "SELECT /* outer /* inner :ignored ? */ :value";
		for (DatabaseType mode : List.of(DatabaseType.MYSQL,
				DatabaseType.GENERIC, DatabaseType.SQLITE))
			assertEquals(List.of("value"), SqlCompiler.parseNamedParameterSql(sql, mode).parameterNames, mode.name());
		for (DatabaseType mode : List.of(DatabaseType.POSTGRESQL,
				DatabaseType.DUCK_DB, DatabaseType.SQL_SERVER)) {
			IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> SqlCompiler.parseNamedParameterSql(sql, mode));
			assertTrue(failure.getMessage().contains("Unterminated block comment"));
		}
	}

	@Test
	void configuredDatabasesSelectTheRightCommentVariantWithAndWithoutCaching() {
		String sql = "UPDATE work SET value=:value /* outer /* inner :ignored ? */ WHERE id=:id";
		for (int capacity : new int[]{0, 16}) {
			for (DatabaseType type : DatabaseType.values()) {
				Capture capture = new Capture();
				Database database = Database.with(capture.source(), type).parsedSqlCacheCapacity(capacity).build();
				for (int pass = 0; pass < 2; pass++) {
					if (List.of(DatabaseType.POSTGRESQL, DatabaseType.DUCK_DB, DatabaseType.SQL_SERVER).contains(type)) {
						IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
								() -> database.query(sql).bind("value", "manual").bind("id", 7).execute());
						assertTrue(failure.getMessage().contains("Unterminated block comment"));
						assertEquals(0, capture.connections.get());
					} else {
						capture.values.clear();
						assertEquals(1L, database.query(sql).bind("value", "manual").bind("id", 7).execute());
						assertEquals(List.of("manual", 7), capture.values, type.name());
						assertEquals("UPDATE work SET value=? /* outer /* inner :ignored ? */ WHERE id=?", capture.sql.get(pass));
					}
				}
			}
		}
	}

	@Test
	void compilerAcceptsOnlyTheConfiguredDialectsNamedBindings() {
		String sql = "UPDATE work SET value=:value /* outer /* inner */ , other=:flat -- */\n WHERE id=:id";
		for (int capacity : new int[]{0, 16}) {
			SqlCompiler postgres = new SqlCompiler(DatabaseType.POSTGRESQL, capacity);
			SqlCompiler mysql = new SqlCompiler(DatabaseType.MYSQL, capacity);
			SqlCompiler generic = new SqlCompiler(DatabaseType.GENERIC, capacity);
			for (int pass = 0; pass < 2; pass++) {
				assertEquals(List.of("value", "id"), postgres.compile(sql).parameterNames);
				assertEquals(List.of("value", "flat", "id"), mysql.compile(sql).parameterNames);
				assertEquals(List.of("value", "flat", "id"), generic.compile(sql).parameterNames);
			}
			Capture capture = new Capture();
			Database database = Database.with(capture.source(), DatabaseType.POSTGRESQL).parsedSqlCacheCapacity(capacity).build();
			assertThrows(IllegalArgumentException.class,
					() -> database.query(sql).bind("flat", "not-selected"));
			assertEquals(0, capture.connections.get());
		}
		for (DatabaseType type : List.of(DatabaseType.GENERIC, DatabaseType.MYSQL, DatabaseType.MARIA_DB, DatabaseType.ORACLE, DatabaseType.SQLITE)) {
			Capture capture = new Capture();
			Database database = Database.with(capture.source(), type).build();
			assertThrows(IllegalArgumentException.class,
					() -> database.query("UPDATE work SET value=:value /* outer /* inner */ WHERE id=?").bind("value", "v").execute());
			assertEquals(0, capture.connections.get(), type.name());
		}
	}

	@Test
	void sqliteKeepsBracketIdentifiersAlongsideItsNonNestingCommentRules() {
		Capture capture = new Capture();
		Database database = Database.with(capture.source(), DatabaseType.SQLITE).build();
		String sql = "UPDATE [work/* :ignored] SET [value?]=:value /* outer /* inner */ WHERE [key:ignored]=:id";
		assertEquals(1L, database.query(sql).bind("value", "v").bind("id", 3).execute());
		assertEquals(List.of("v", 3), capture.values);
		assertEquals("UPDATE [work/* :ignored] SET [value?]=? /* outer /* inner */ WHERE [key:ignored]=?", capture.sql.get(0));
	}

	@Test
	void genericHsqlExecutionUsesTheFirstCommentCloser() {
		for (int capacity : new int[]{0, 16}) {
			JDBCDataSource source = new JDBCDataSource();
			source.setUrl("jdbc:hsqldb:mem:flat_comment_" + UUID.randomUUID()); source.setUser("sa"); source.setPassword("");
			Database database = Database.with(source, DatabaseType.GENERIC).parsedSqlCacheCapacity(capacity).build();
			assertEquals(42, database.query("VALUES /* outer /* inner :ignored ? */ (CAST(:value AS INTEGER))").bind("value", 42).fetchObject(Integer.class).orElseThrow());
		}
	}

	@Test
	void mysqlDoubleQuotedStringsSkipEscapedQuotesWithoutExposingLiteralParameters() {
		String sql = "UPDATE work SET value=\"x\\\"y :ignored ? /*\" WHERE id=:id";
		for (int capacity : new int[]{0, 16}) {
			for (DatabaseType type : List.of(DatabaseType.MYSQL, DatabaseType.MARIA_DB)) {
				Capture capture = new Capture();
				Database database = Database.with(capture.source(), type).parsedSqlCacheCapacity(capacity).build();
				for (int pass = 0; pass < 2; pass++) {
					capture.values.clear();
					assertEquals(1L, database.query(sql).bind("id", 11).execute());
					assertEquals(List.of(11), capture.values);
					assertEquals("UPDATE work SET value=\"x\\\"y :ignored ? /*\" WHERE id=?", capture.sql.get(pass));
				}
			}
			Capture capture = new Capture();
			Database database = Database.with(capture.source(), DatabaseType.POSTGRESQL).parsedSqlCacheCapacity(capacity).build();
			assertThrows(IllegalArgumentException.class, () -> database.query(sql).bind("id", 11).execute());
			assertEquals(0, capture.connections.get());
		}
	}

	@Test
	void mysqlDoubleQuoteHandlingKeepsDoubledQuotesAndEvenBackslashes() {
		for (String sql : List.of("SELECT \"x\"\"y :ignored ?\", :id", "SELECT \"path" + "\\\\" + "\", :id"))
			assertEquals(List.of("id"), SqlCompiler.parseNamedParameterSql(sql, DatabaseType.MYSQL).parameterNames);
	}

	@Test
	void oracleNationalAlternativeQuotesProtectAllDelimitersAndMixedCasePrefixes() {
		for (String literal : List.of("nq'[it's :ignored ? /*]'", "NQ'{it's :ignored ?}'", "nQ'(it's :ignored ?)'",
				"Nq'<it's :ignored ?>'", "nq'!it's :ignored ?!'")) {
			for (DatabaseType mode : DatabaseType.values())
				assertEquals(List.of("id"), SqlCompiler.parseNamedParameterSql("SELECT " + literal + ", :id", mode).parameterNames);
			Capture capture = new Capture();
			Database database = Database.with(capture.source(), DatabaseType.ORACLE).build();
			assertEquals(1L, database.query("UPDATE work SET value=" + literal + " WHERE id=:id").bind("id", 19).execute());
			assertEquals(List.of(19), capture.values);
		}
		for (DatabaseType mode : DatabaseType.values())
			assertEquals(List.of("id"), SqlCompiler.parseNamedParameterSql("SELECT xnq'[first' || :id || 'last]'", mode).parameterNames);
	}

	@Test
	void alreadyEscapedPostgresOperatorsAreRenderedOnceWithStableBindingOrder() {
		String sql = "SELECT data ?? 'a', data ? 'b', :doc::jsonb ?? :key, :doc::jsonb ??| ARRAY[:first], "
				+ ":doc::jsonb ??& ARRAY[:second], :doc::jsonb @?? :path, :doc::jsonb @? :path";
		String expected = "SELECT data ?? 'a', data ?? 'b', ?::jsonb ?? ?, ?::jsonb ??| ARRAY[?], "
				+ "?::jsonb ??& ARRAY[?], ?::jsonb @?? ?, ?::jsonb @?? ?";
		for (int capacity : new int[]{0, 16}) {
			Capture capture = new Capture();
			Database database = Database.with(capture.source(), DatabaseType.POSTGRESQL).parsedSqlCacheCapacity(capacity).build();
			for (int pass = 0; pass < 2; pass++) {
				capture.values.clear();
				assertEquals(1L, database.query(sql).bind("doc", "{}").bind("key", "a").bind("first", "a").bind("second", "a").bind("path", "$.a").execute());
				assertEquals(expected, capture.sql.get(pass));
				assertEquals(List.of("{}", "a", "{}", "a", "{}", "a", "{}", "$.a", "{}", "$.a"), capture.values);
			}
		}
	}

	@Test
	void postgresDistinguishesSliceBoundsFromNamedSubscripts() {
		String sql = "SELECT items[lo:hi], items /* [:ignored] */ [:idx], items -- :ignored\n [:next], "
				+ "items[: hi], items[:lo : :end], matrix[lo:hi][:col], "
				+ "items[greatest(lo, :min):hi], items[other[:pos]:hi], ARRAY[items[lo:hi],items[:a]], "
				+ "items[CASE WHEN :ok THEN :a ELSE :b END:hi], items[:idx::int], t. /* keyword field */ array[zone:hi], :tail";
		var parsed = SqlCompiler.parseNamedParameterSql(sql, DatabaseType.POSTGRESQL);
		assertEquals(List.of("idx", "next", "lo", "end", "col", "min", "pos", "a", "ok", "a", "b", "idx", "tail"),
				parsed.parameterNames);
		assertEquals("SELECT items[lo:hi], items /* [:ignored] */ [?], items -- :ignored\n [?], "
				+ "items[: hi], items[? : ?], matrix[lo:hi][?], "
				+ "items[greatest(lo, ?):hi], items[other[?]:hi], ARRAY[items[lo:hi],items[?]], "
				+ "items[CASE WHEN ? THEN ? ELSE ? END:hi], items[?::int], t. /* keyword field */ array[zone:hi], ?", String.join("?", parsed.sqlFragments));
	}

	@Test
	void postgresKeepsBindsAfterOperatorsAndBetweenModifiersInsideSubscripts() {
		for (String modifier : List.of("SYMMETRIC", "ASYMMETRIC")) {
			String predicate = "x BETWEEN " + modifier + " :min AND :max";
			String sql = "SELECT items[1 OPERATOR(pg_catalog.+) :delta], items[1 OPERATOR(+) :step], "
					+ "items[CASE WHEN " + predicate + " THEN :yes ELSE :no END:hi]";
			var parsed = SqlCompiler.parseNamedParameterSql(sql, DatabaseType.POSTGRESQL);
			assertEquals(List.of("delta", "step", "min", "max", "yes", "no"), parsed.parameterNames);
			assertEquals("SELECT items[1 OPERATOR(pg_catalog.+) ?], items[1 OPERATOR(+) ?], "
					+ "items[CASE WHEN x BETWEEN " + modifier + " ? AND ? THEN ? ELSE ? END:hi]",
					String.join("?", parsed.sqlFragments));
		}
	}

	@Test
	void postgresScansExpressionsInsideNestedArrayConstructors() {
		String sql = "SELECT ARRAY[[:doc::jsonb ? :key], [:doc::jsonb ?? :other]]::boolean[][]";
		var parsed = SqlCompiler.parseNamedParameterSql(sql, DatabaseType.POSTGRESQL);
		assertEquals(List.of("doc", "key", "doc", "other"), parsed.parameterNames);
		assertEquals("SELECT ARRAY[[?::jsonb ?? ?], [?::jsonb ?? ?]]::boolean[][]", String.join("?", parsed.sqlFragments));
		String commented = "SELECT aRrAy /* [ :ignored */ [[']', :a], -- ] :ignored\n [$$[ :ignored$$, :b]], [name:ignored]";
		assertEquals(List.of("a", "b"), SqlCompiler.parseNamedParameterSql(commented, DatabaseType.POSTGRESQL).parameterNames);
		assertThrows(IllegalArgumentException.class, () ->
				SqlCompiler.parseNamedParameterSql("SELECT ARRAY[[?, :b]]", DatabaseType.POSTGRESQL));
	}

	@Test
	void postgresQualifiedOperatorNamesEscapeQuestionMarksWithoutConsumingBindings() {
		var compact = SqlCompiler.parseNamedParameterSql("SELECT :doc::jsonb OPERATOR(pg_catalog.?) :key", DatabaseType.POSTGRESQL);
		assertEquals(List.of("doc", "key"), compact.parameterNames);
		assertEquals(List.of("SELECT ", "::jsonb OPERATOR(pg_catalog.??) ", ""), compact.sqlFragments);
		for (String operator : List.of("?", "?|", "?&", "@?", "??", "@??")) {
			String sql = "SELECT :doc oPeRaToR /* ( */ ( \"schema\"\".name\" /* ? */ . -- ?\n "
					+ operator + " /* ) */ ) :rhs";
			var parsed = SqlCompiler.parseNamedParameterSql(sql, DatabaseType.POSTGRESQL);
			assertEquals(List.of("doc", "rhs"), parsed.parameterNames);
			String escaped = operator.contains("??") ? operator : operator.replace("?", "??");
			assertEquals(List.of("SELECT ", " oPeRaToR /* ( */ ( \"schema\"\".name\" /* ? */ . -- ?\n "
					+ escaped + " /* ) */ ) ", ""), parsed.sqlFragments);
		}
		for (String sql : List.of("SELECT data OPERATOR(pg_catalog.?) ?", "SELECT data OPERATOR(pg_catalog.?) ?::text",
				"SELECT data OPERATOR(pg_catalog.?) /* RHS */ ? + 1", "SELECT fn(pg_catalog.?), :x",
				"SELECT someoperator(pg_catalog.?), :x", "SELECT operator(pg_catalog.abs(?)), :x",
				"SELECT app.operator(?), :x", "SELECT operator(1. + ?), :x", "SELECT \"OPERATOR\"(pg_catalog.?), :x")) {
			assertThrows(IllegalArgumentException.class, () -> SqlCompiler.parseNamedParameterSql(sql, DatabaseType.POSTGRESQL), sql);
		}
		assertThrows(IllegalArgumentException.class, () ->
				SqlCompiler.parseNamedParameterSql("SELECT data OPERATOR(pg_catalog.?) :key", DatabaseType.GENERIC));
		assertEquals(List.of("SELECT app.operator(t.*) ?? ", " FROM t"),
				SqlCompiler.parseNamedParameterSql("SELECT app.operator(t.*) ? :key FROM t", DatabaseType.POSTGRESQL).sqlFragments);
		for (String literal : List.of("E'it\\'s :ignored ?'", "$tag$:ignored ?$tag$", "U&'d\\0061t:ignored ?'")) {
			String sql = "SELECT app.operator(" + literal + "), :value";
			var parsed = SqlCompiler.parseNamedParameterSql(sql, DatabaseType.POSTGRESQL);
			assertEquals(List.of("value"), parsed.parameterNames);
			assertEquals(List.of(sql.substring(0, sql.indexOf(":value")), ""), parsed.sqlFragments);
		}
	}

	@Test
	void preEscapedArrayOperatorsStillAcceptNamedParametersSpelledLikeKeywords() {
		Capture capture = new Capture();
		Database database = Database.with(capture.source(), DatabaseType.POSTGRESQL).build();
		String sql = "SELECT :where ??| ARRAY[:and], :select ??& ARRAY[:group], :where ?? :and, :select ? :group";
		assertEquals(1L, database.query(sql).bind("where", "{}").bind("and", "a").bind("select", "{}").bind("group", "b").execute());
		assertEquals("SELECT ? ??| ARRAY[?], ? ??& ARRAY[?], ? ?? ?, ? ?? ?", capture.sql.get(0));
		assertEquals(List.of("{}", "a", "{}", "b", "{}", "a", "{}", "b"), capture.values);
	}

	@Test
	void escapedOperatorsStayProtectedInLiteralTextAndCannotEnablePositionalBinding() {
		Capture capture = new Capture();
		Database database = Database.with(capture.source(), DatabaseType.POSTGRESQL).build();
		String sql = "SELECT '?? :ignored', \"??\", $$??$$, nq'[??]' /* ?? */ WHERE data ?? :key -- ??\n";
		assertEquals(1L, database.query(sql).bind("key", "a").execute());
		assertEquals(sql.replace(":key", "?"), capture.sql.get(0));
		assertEquals(1L, database.query("SELECT data ???? :key").bind("key", "a").execute());
		assertEquals("SELECT data ???? ?", capture.sql.get(1), "Two escaped question marks must survive as two operator characters");
		for (DatabaseType type : DatabaseType.values()) {
			Capture rejected = new Capture();
			Database other = Database.with(rejected.source(), type).build();
			for (String positional : List.of("SELECT ??", "UPDATE work SET value=?? WHERE id=:id"))
				assertThrows(IllegalArgumentException.class, () -> other.query(positional).bind("id", 1).execute());
			if (type != DatabaseType.POSTGRESQL)
				assertThrows(IllegalArgumentException.class, () -> other.query("SELECT data ?? :key").bind("key", "a").execute());
			assertEquals(0, rejected.connections.get(), type.name());
		}
	}

	@Test
	void oracleJsonObjectSeparatorsPreserveCompactLiteralsAndBindOrder() {
		for (int capacity : new int[]{0, 16}) {
			var compiler = new SqlCompiler(DatabaseType.ORACLE, capacity);
			for (String literal : List.of("JSON_OBJECT('answer':42 RETURNING VARCHAR2)", "JSON{'a':[{'b':1e2}]}",
					"json_object('isn''t a parameter:9':42, 'b' : 0)")) {
				var parsed = compiler.compile("SELECT " + literal + " FROM dual");
				assertEquals(List.of(), parsed.parameterNames);
				assertEquals(List.of("SELECT " + literal + " FROM dual"), parsed.sqlFragments);
			}
			String quoted = "JSON_OBJECT(q'!a,b) :9!' /* keep */ :42, 'a'||'b':2, CASE WHEN :flag=1 THEN 'x' ELSE 'y' END:3)";
			var expressions = compiler.compile(quoted);
			assertEquals(List.of("flag"), expressions.parameterNames);
			assertEquals("JSON_OBJECT(q'!a,b) :9!' /* keep */  VALUE 42, 'a'||'b' VALUE 2, CASE WHEN ?=1 THEN 'x' ELSE 'y' END VALUE 3)",
					String.join("?", expressions.sqlFragments));
			String sql = "SELECT JSON_OBJECT(:key:42, 'child':JSON{'nested'::value}, 'last' VALUE :last), :outside FROM dual";
			var parsed = compiler.compile(sql);
			assertEquals(List.of("key", "value", "last", "outside"), parsed.parameterNames);
			assertEquals("SELECT JSON_OBJECT(? VALUE 42, 'child':JSON{'nested':?}, 'last' VALUE ?), ? FROM dual",
					String.join("?", parsed.sqlFragments));
		}
	}

	@Test
	void genuineOracleNumericBindsStillFailInsideAndAroundJsonConstructors() {
		for (String sql : List.of("SELECT :1, JSON_OBJECT('k':42) FROM dual", "SELECT JSON{'k':42}, :1 FROM dual",
				"SELECT JSON_OBJECT(:1 VALUE 42) FROM dual", "SELECT JSON_OBJECT(KEY /* prefix */ :1 VALUE 2) FROM dual",
				"SELECT JSON_OBJECT('k' VALUE :1) FROM dual", "SELECT JSON_OBJECT('k': :1) FROM dual",
				"SELECT JSON_OBJECT('k'::1) FROM dual", "SELECT JSON_OBJECT('k':42 + :1) FROM dual",
				"SELECT JSON_OBJECT(UPPER(:1):42) FROM dual", "SELECT JSON_OBJECT('k'||:1 VALUE 2) FROM dual", "SELECT JSON_OBJECT('a':42, :1 VALUE 2) FROM dual",
				"SELECT JSON_OBJECT(CASE WHEN 1=1 THEN :1 ELSE 'b' END:42) FROM dual",
				"SELECT JSON{'a':[:1]} FROM dual", "SELECT JSON[{'ok':42},:1] FROM dual",
				"SELECT JSON_OBJECT('a' : (SELECT :1 FROM dual)) FROM dual", "SELECT other_json_object(:1) FROM dual",
				"SELECT vendor#JSON_OBJECT('k':1) FROM dual", "SELECT JSON_OBJECTAGG('k':1) FROM dual")) {
			IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
					() -> SqlCompiler.parseNamedParameterSql(sql, DatabaseType.ORACLE), sql);
			assertTrue(failure.getMessage().startsWith("Native parameter at offset " + sql.indexOf(":1") + " "), sql);
		}
	}

	@Test
	void nativeHostMarkersCannotShiftOrAliasPyranidBindings() {
		for (int capacity : new int[]{0, 16}) {
			for (DatabaseType type : List.of(DatabaseType.SQLITE, DatabaseType.POSTGRESQL, DatabaseType.DUCK_DB, DatabaseType.ORACLE)) {
				Capture capture = new Capture();
				Database db = Database.with(capture.source(), type).parsedSqlCacheCapacity(capacity).build();
				List<String> markers = switch (type) {
					case SQLITE -> List.of("@legacy", "$legacy", ":1", "$12", "#old", ":🚀", "$tag$$tag$");
					case DUCK_DB -> List.of("$1", "$legacy");
					case POSTGRESQL -> List.of("$1", "$12");
					case ORACLE -> List.of(":1");
					default -> throw new AssertionError(type);
				};
				for (String marker : markers) {
					assertThrows(IllegalArgumentException.class, () -> db.query("SELECT " + marker + ", :value"));
					assertThrows(IllegalArgumentException.class, () -> db.query("SELECT :value, " + marker));
				}
				assertEquals(0, capture.connections.get());
			}
		}
	}

	@Test
	void nativeLookingSqlIsPreservedInIdentifiersLiteralsCommentsAndOtherDialects() {
		for (DatabaseType type : List.of(DatabaseType.SQLITE, DatabaseType.POSTGRESQL, DatabaseType.DUCK_DB)) {
			String sql = "SELECT simple$1, 'literal $1 @legacy :1', \"$1\", /* $1 */ :value";
			assertEquals(List.of("value"), SqlCompiler.parseNamedParameterSql(sql, type).parameterNames);
		}
		for (DatabaseType type : List.of(DatabaseType.MYSQL, DatabaseType.MARIA_DB, DatabaseType.SQL_SERVER)) {
			assertEquals(List.of("value"), SqlCompiler.parseNamedParameterSql("SELECT @legacy, @@version, :value", type).parameterNames);
		}
		assertEquals(List.of("x"), SqlCompiler.parseNamedParameterSql("SELECT $body$ $1 :ignore $body$, :x", DatabaseType.POSTGRESQL).parameterNames);
		assertEquals(List.of("id"), SqlCompiler.parseNamedParameterSql(
				"SELECT value FROM v$session@reporting WHERE id=:id", DatabaseType.ORACLE).parameterNames);
		assertTrue(SqlCompiler.parseNamedParameterSql("PREPARE p(int) AS SELECT $1", DatabaseType.POSTGRESQL).parameterNames.isEmpty());
	}

	@Test
	void mysqlRequiresWhitespaceOrControlAfterDoubleDashToBeginAComment() {
		for (DatabaseType type : List.of(DatabaseType.MYSQL, DatabaseType.MARIA_DB)) {
			String sql = "SELECT 10--:delta -- :ignored\n + :amount --\t:hidden";
			assertEquals(List.of("delta", "amount"), SqlCompiler.parseNamedParameterSql(sql, type).parameterNames);
			assertEquals(List.of("delta"), SqlCompiler.parseNamedParameterSql("SELECT :delta--", type).parameterNames);
			assertEquals(List.of("value"), SqlCompiler.parseNamedParameterSql("SELECT 1 --\u000b:hidden\n:value", type).parameterNames);
		}
		assertEquals(List.of("value"), SqlCompiler.parseNamedParameterSql("SELECT 10--:delta\n, :value", DatabaseType.POSTGRESQL).parameterNames);
	}

	private static final class Capture {
		final AtomicInteger connections = new AtomicInteger();
		final List<String> sql = new ArrayList<>();
		final List<Object> values = new ArrayList<>();
		DataSource source() {
			return proxy(DataSource.class, (method, args) -> {
				if (!method.getName().equals("getConnection")) return null;
				connections.incrementAndGet();
				return proxy(Connection.class, (jdbc, parameters) -> {
					if (!jdbc.getName().equals("prepareStatement")) return null;
					sql.add((String) parameters[0]);
					return proxy(PreparedStatement.class, (call, supplied) -> {
						if (call.getName().equals("setObject") || call.getName().equals("setString")) values.add(supplied[1]);
						if (call.getName().equals("executeLargeUpdate")) return 1L;
						if (call.getName().equals("executeUpdate")) return 1;
						return null;
					});
				});
			});
		}
	}
	@FunctionalInterface private interface Call { Object invoke(Method method, Object[] args) throws Throwable; }
	private static <T> T proxy(Class<T> type, Call call) {
		return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, (proxy, method, args) -> {
			Object result = call.invoke(method, args);
			if (result != null || !method.getReturnType().isPrimitive()) return result;
			if (method.getReturnType() == boolean.class) return false;
			if (method.getReturnType() == int.class) return 0;
			if (method.getReturnType() == long.class) return 0L;
			return null;
		}));
	}
}
