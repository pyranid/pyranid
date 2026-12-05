/*
 * Copyright 2026 Revetware LLC.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may obtain a copy of the License at https://www.apache.org/licenses/LICENSE-2.0
 */
package com.pyranid;

import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLData;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLInput;
import java.sql.SQLOutput;
import java.sql.Statement;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
class PostgreSqlGuardedJdbcIT {
	@Container
	private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer(DockerImageName.parse(
			System.getProperty("postgres.integration.image", "pgvector/pgvector:pg17")).asCompatibleSubstituteFor("postgres"));

	@Test
	void arraysAndRefcursorsKeepTheirConnectionGuardAndArraysCanBeRebound() {
		var source = new PGSimpleDataSource();
		source.setUrl(POSTGRES.getJdbcUrl());
		source.setUser(POSTGRES.getUsername());
		source.setPassword(POSTGRES.getPassword());
		Database database = Database.with(source, DatabaseType.POSTGRESQL).build();
		var retained = new AtomicReference<Array>();
		database.transaction(() -> database.useRawConnection(connection -> {
			Array bound = connection.createArrayOf("int4", new Integer[]{3, 4});
			try (var statement = connection.prepareStatement("SELECT ?::integer[]")) {
				statement.setArray(1, bound);
				try (var rows = statement.executeQuery()) {
					assertTrue(rows.next());
					Array read = rows.getArray(1);
					try (var values = read.getResultSet()) {
						assertSame(connection, values.getStatement().getConnection());
						assertThrows(IllegalStateException.class, values.getStatement().getConnection()::commit);
						assertTrue(values.next());
						assertEquals(3, values.getInt(2));
					}
					retained.set(read);
					read.free();
				}
			} finally {
				bound.free();
			}
			try (var statement = connection.createStatement()) {
				statement.execute("DECLARE guarded_nested_cursor CURSOR FOR SELECT 42");
				try (var rows = statement.executeQuery("SELECT 'guarded_nested_cursor'::refcursor")) {
					assertTrue(rows.next());
					try (var cursor = (ResultSet) rows.getObject(1)) {
						assertSame(connection, cursor.getStatement().getConnection());
						assertThrows(IllegalStateException.class, cursor.getStatement().getConnection()::rollback);
						assertTrue(cursor.next());
						assertEquals(42, cursor.getInt(1));
					}
				}
			}
			return Optional.empty();
		}));
		assertThrows(IllegalStateException.class, () -> retained.get().getArray());
	}

	public static final class Point implements SQLData {
		@Override public String getSQLTypeName() { return "guarded_point"; }
		@Override public void readSQL(SQLInput input, String type) { throw new AssertionError("Unexpected SQLData read"); }
		@Override public void writeSQL(SQLOutput output) { throw new AssertionError("Unexpected SQLData write"); }
	}

	public record Labeled(Integer id, String label) {}

	private static String rootMessage(Throwable failure) {
		while (failure.getCause() != null) failure = failure.getCause();
		assertInstanceOf(SQLFeatureNotSupportedException.class, failure);
		return failure.getMessage();
	}

	private static List<Object> readUnconvertedValues(ResultSet rows) throws SQLException {
		return List.of(rows.getObject("uid"), rows.getObject("doc").toString(), List.of((Object[]) rows.getArray("numbers").getArray()),
				rows.getObject("span") != null);
	}

	@Test
	void sqlDataTypeMapRefusesOnlyValuesItCouldConvert() {
		var source = new PGSimpleDataSource() {
			@Override public Connection getConnection() throws SQLException {
				Connection connection = super.getConnection();
				connection.setTypeMap(new HashMap<>(Map.of("guarded_point", Point.class)));
				return connection;
			}
		};
		source.setUrl(POSTGRES.getJdbcUrl());
		source.setUser(POSTGRES.getUsername());
		source.setPassword(POSTGRES.getPassword());
		Database database = Database.with(source, DatabaseType.POSTGRESQL).build();
		database.query("DROP TYPE IF EXISTS guarded_point CASCADE").execute();
		database.query("CREATE TYPE guarded_point AS (x int, y int)").execute();
		UUID uid = UUID.fromString("00000000-0000-0000-0000-000000000001");
		String sql = "SELECT 1 AS id, 'a' AS label, '00000000-0000-0000-0000-000000000001'::uuid AS uid, '{\"k\": 1}'::jsonb AS doc,"
				+ " ARRAY[3, 4]::int4[] AS numbers, interval '1 day' AS span";
		// uuid, jsonb, interval and int4[] are unrelated to the mapped composite type (R1-01).
		assertEquals(new Labeled(1, "a"), database.query(sql).fetchObject(Labeled.class).orElseThrow());
		assertEquals(uid, database.query("SELECT uid FROM (" + sql + ") AS row").fetchObject(UUID.class).orElseThrow());
		assertEquals("{\"k\": 1}", database.query("SELECT doc FROM (" + sql + ") AS row").fetchObject(String.class).orElseThrow());
		assertArrayEquals(new Integer[]{3, 4}, database.query("SELECT numbers FROM (" + sql + ") AS row").fetchObject(Integer[].class).orElseThrow());
		assertEquals(6, database.query(sql).fetchObject(Query.mapRowType()).orElseThrow().size());
		List<Object> expected = List.of(uid, "{\"k\": 1}", List.of(3, 4), true);
		assertEquals(expected, database.query(sql).fetchObject(row -> Optional.of(readUnconvertedValues(row.resultSet()))).orElseThrow());
		assertEquals(expected, database.useRawConnection(connection -> {
			try (var statement = connection.prepareStatement(sql); var rows = statement.executeQuery()) {
				assertTrue(rows.next());
				return Optional.of(readUnconvertedValues(rows));
			}
		}).orElseThrow());
		// Arrays of OTHER-typed elements are unrelated too.
		String uids = "SELECT ARRAY['00000000-0000-0000-0000-000000000001'::uuid] AS uids";
		String docs = "SELECT ARRAY['{\"k\": 1}'::jsonb] AS docs";
		assertArrayEquals(new Object[]{uid}, database.query(uids).fetchObject(Object[].class).orElseThrow());
		assertEquals(List.of("{\"k\": 1}"), List.of(database.query(docs).fetchObject(Object[].class).orElseThrow()).stream().map(String::valueOf).toList());
		assertEquals(List.of(uid, "{\"k\": 1}"), database.query(uids + ", ARRAY['{\"k\": 1}'::jsonb] AS docs").<List<Object>>fetchObject(row -> {
			var rows = row.resultSet();
			return Optional.of(List.of(((Object[]) rows.getArray("uids").getArray())[0], String.valueOf(((Object[]) rows.getArray("docs").getArray())[0])));
		}).orElseThrow());

		// The mapped type itself and arrays of it still need a typed raw connection.
		String points = "SELECT ROW(1, 2)::guarded_point AS point, ARRAY[ROW(1, 2)::guarded_point] AS points";
		assertEquals("Configured JDBC type conversions require a typed raw connection for column 1 (point: STRUCT guarded_point)",
				rootMessage(assertThrows(DatabaseException.class, () -> database.query(points).fetchObject(Query.mapRowType()))));
		String elements = "Configured JDBC type conversions require a typed raw connection for SQL ARRAY elements (STRUCT guarded_point)";
		assertEquals(elements, rootMessage(assertThrows(DatabaseException.class,
				() -> database.query("SELECT ARRAY[ROW(1, 2)::guarded_point] AS points").fetchObject(Object[].class))));
		assertEquals(elements, rootMessage(assertThrows(DatabaseException.class, () -> database.query(points)
				.fetchObject(row -> Optional.of(row.resultSet().getArray("points").getArray())))));
		// A returned array locator would read the elements later, so it is refused too.
		assertEquals(elements, rootMessage(assertThrows(DatabaseException.class,
				() -> database.query("SELECT ARRAY[ROW(1, 2)::guarded_point] AS points").fetchObject(Object.class))));
	}

	@Test
	void aCustomizedStatementCancelsWhileItRunsAndThrowsSQLExceptionAfterItFinishes() throws Exception {
		var source = new PGSimpleDataSource();
		source.setUrl(POSTGRES.getJdbcUrl());
		source.setUser(POSTGRES.getUsername());
		source.setPassword(POSTGRES.getPassword());
		Database database = Database.with(source, DatabaseType.POSTGRESQL).build();
		var captured = new AtomicReference<PreparedStatement>();
		var watchdog = java.util.concurrent.Executors.newSingleThreadScheduledExecutor();
		try {
			DatabaseException cancelled = assertThrows(DatabaseException.class, () -> database.query("SELECT pg_sleep(30)::text")
					.customize((ctx, ps) -> {
						captured.set(ps);
						watchdog.schedule(() -> { ps.cancel(); return null; }, 300, java.util.concurrent.TimeUnit.MILLISECONDS);
					})
					.fetchList(String.class));
			assertEquals(Optional.of("57014"), cancelled.getSqlState());
			// pgjdbc ignores a cancel on an idle statement; Pyranid reports the closed statement as JDBC specifies.
			Throwable late = RepeatingCancel.failureOnAnotherThread(() -> { captured.get().cancel(); return null; });
			assertEquals("Statement is closed", assertInstanceOf(SQLException.class, late).getMessage());
			assertEquals("Statement is closed", assertThrows(SQLException.class, captured.get()::cancel).getMessage());
		} finally {
			watchdog.shutdownNow();
		}
	}

	@Test
	void anotherThreadCancelsAStatementTheRawCallbackCreatedWhileTheCallbackRuns() throws Exception {
		var source = new PGSimpleDataSource();
		source.setUrl(POSTGRES.getJdbcUrl());
		source.setUser(POSTGRES.getUsername());
		source.setPassword(POSTGRES.getPassword());
		Database database = Database.with(source, DatabaseType.POSTGRESQL).build();
		database.query("CREATE TABLE cancel_marks (id integer)").execute();
		String sleep = "SELECT pg_sleep(30)";
		for (boolean transaction : List.of(false, true)) {
			for (boolean connectionClass : List.of(false, true)) {
				String scenario = (transaction ? "in a transaction, " : "") + (connectionClass
						? "useRawConnection(Connection.class, callback), prepareStatement" : "useRawConnection(callback), createStatement");
				var retained = new AtomicReference<Statement>();
				var cancelled = new AtomicReference<SQLException>();
				RawConnectionOperation<Connection, Void> operation = connection -> {
					Statement statement = connectionClass ? connection.prepareStatement(sleep) : connection.createStatement();
					retained.set(statement);
					try (var watchdog = new RepeatingCancel(statement)) {
						cancelled.set(assertThrows(SQLException.class, () -> {
							if (statement instanceof PreparedStatement prepared) prepared.executeQuery();
							else statement.executeQuery(sleep);
						}, scenario));
						assertTrue(watchdog.stop() > 0, scenario);
					}
					RepeatingCancel.closeAndAssertOnlyCancelCrossesThreads(statement, scenario);
					return Optional.empty();
				};
				Runnable work = () -> {
					database.query("INSERT INTO cancel_marks VALUES (1)").execute();
					if (connectionClass) database.useRawConnection(Connection.class, operation);
					else database.useRawConnection(operation);
				};
				if (transaction) {
					// The cancelled statement aborts the PostgreSQL transaction, so its commit fails and its insert is gone.
					assertThrows(DatabaseException.class, () -> database.transaction(work::run), scenario);
					assertEquals(Optional.of(0L), database.query("SELECT count(*) FROM cancel_marks").fetchObject(Long.class), scenario);
				} else {
					work.run();
					assertEquals(Optional.of(1L), database.query("SELECT count(*) FROM cancel_marks").fetchObject(Long.class), scenario);
				}
				assertEquals("57014", cancelled.get().getSQLState(), scenario);
				Throwable late = RepeatingCancel.failureOnAnotherThread(() -> { retained.get().cancel(); return null; });
				assertEquals("Pyranid-managed JDBC handle is no longer valid outside its callback",
						assertInstanceOf(IllegalStateException.class, late, scenario).getMessage(), scenario);
				Throwable lateRead = RepeatingCancel.failureOnAnotherThread(retained.get()::getQueryTimeout);
				assertEquals("Pyranid-managed JDBC handle is no longer valid outside its callback",
						assertInstanceOf(IllegalStateException.class, lateRead, scenario).getMessage(), scenario);
				database.query("DELETE FROM cancel_marks").execute();
			}
		}
	}
}
