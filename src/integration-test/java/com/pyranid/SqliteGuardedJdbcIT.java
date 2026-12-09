/*
 * Copyright 2026 Revetware LLC.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may obtain a copy of the License at https://www.apache.org/licenses/LICENSE-2.0
 */
package com.pyranid;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.sqlite.SQLiteDataSource;
import org.sqlite.SQLiteErrorCode;
import org.sqlite.SQLiteException;

import javax.sql.DataSource;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ParameterMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLData;
import java.sql.SQLException;
import java.sql.SQLInput;
import java.sql.SQLOutput;
import java.sql.Statement;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class SqliteGuardedJdbcIT {
	@Test
	void metadataUsesItsDeclaredInterfaceAndExpiresWithTheGuard() {
		var source = new SQLiteDataSource();
		source.setUrl("jdbc:sqlite::memory:");
		Database database = Database.with(source, DatabaseType.SQLITE).build();
		var retained = new AtomicReference<ResultSetMetaData>();
		database.useRawConnection(connection -> {
			try (var statement = connection.prepareStatement("SELECT ? AS answer")) {
				ParameterMetaData parameters = statement.getParameterMetaData();
				assertEquals(1, parameters.getParameterCount());
				assertFalse(parameters instanceof PreparedStatement);
				assertThrows(SQLException.class, () -> parameters.unwrap(PreparedStatement.class));
				assertSame(parameters, parameters.unwrap(ParameterMetaData.class));
				assertEquals("answer", statement.getMetaData().getColumnLabel(1));
				statement.setInt(1, 42);
				try (var rows = statement.executeQuery()) {
					ResultSetMetaData columns = rows.getMetaData();
					assertFalse(columns instanceof ResultSet);
					assertThrows(SQLException.class, () -> columns.unwrap(ResultSet.class));
					assertSame(columns, columns.unwrap(ResultSetMetaData.class));
					assertTrue(rows.next());
					assertEquals(42, rows.getInt(1));
					retained.set(columns);
				}
			}
			return Optional.empty();
		});
		assertThrows(IllegalStateException.class, () -> retained.get().getColumnCount());
	}

	public static final class Address implements SQLData {
		@Override public String getSQLTypeName() { return "ADDR_T"; }
		@Override public void readSQL(SQLInput input, String type) { throw new AssertionError("Unexpected SQLData read"); }
		@Override public void writeSQL(SQLOutput output) { throw new AssertionError("Unexpected SQLData write"); }
	}

	public record Named(Integer id, String name) {}

	private static SQLiteDataSource withMappedType(String typeName) {
		return new SQLiteDataSource() {
			@Override public Connection getConnection() throws SQLException {
				Connection connection = super.getConnection();
				connection.setTypeMap(new HashMap<>(Map.of(typeName, Address.class)));
				return connection;
			}
		};
	}

	@Test
	void sqlDataTypeMapRefusesOnlyTheColumnTypeItNames(@TempDir Path directory) {
		var source = withMappedType("ADDR_T");
		source.setUrl("jdbc:sqlite:" + directory.resolve("type-map.db"));
		Database database = Database.with(source, DatabaseType.SQLITE).build();
		database.query("CREATE TABLE people (id INTEGER, name TEXT, photo BLOB, addr ADDR_T)").execute();
		database.query("INSERT INTO people VALUES (1, 'a', x'0102', 'somewhere')").execute();
		// A BLOB column is unrelated to the mapped type, whether or not the target reads it.
		assertEquals(new Named(1, "a"), database.query("SELECT id, name, photo FROM people").fetchObject(Named.class).orElseThrow());
		assertArrayEquals(new byte[]{1, 2}, database.query("SELECT photo FROM people").fetchObject(byte[].class).orElseThrow());
		assertEquals(Set.of("id", "photo"),
				database.query("SELECT id, photo FROM people").fetchObject(Query.mapRowType()).orElseThrow().keySet());
		assertArrayEquals(new byte[]{1, 2}, database.query("SELECT photo FROM people")
				.<byte[]>fetchObject(row -> Optional.of((byte[]) row.resultSet().getObject(1))).orElseThrow());
		// A column declared with the mapped type's name is refused, and the refusal names it.
		DatabaseException refused = assertThrows(DatabaseException.class,
				() -> database.query("SELECT id, name, addr FROM people").fetchObject(Named.class));
		Throwable root = refused;
		while (root.getCause() != null) root = root.getCause();
		assertInstanceOf(java.sql.SQLFeatureNotSupportedException.class, root);
		assertTrue(root.getMessage().startsWith("Configured JDBC type conversions require a typed raw connection for column 3 (addr: "),
				root.getMessage());
		assertTrue(root.getMessage().endsWith(" ADDR_T)"), root.getMessage());
	}

	@Test
	void builtInMappingChecksConfiguredTypeNamesOnEachSqliteRow() {
		var source = withMappedType("TEXT");
		source.setUrl("jdbc:sqlite::memory:");
		for (boolean cached : List.of(true, false)) {
			Database database = Database.with(source, DatabaseType.SQLITE)
					.resultSetMapper(ResultSetMapper.withPlanCachingEnabled(cached).build()).build();
			assertEquals(List.of(Map.of("v", 1)), database.query("SELECT 1 AS v").fetchList(Query.mapRowType()));
			for (String order : List.of("ASC", "DESC")) {
				String sql = "WITH data(id, v) AS (VALUES (1, 7), (2, 'text')) SELECT v FROM data ORDER BY id " + order;
				DatabaseException failure = assertThrows(DatabaseException.class, () -> database.query(sql).fetchList(Query.mapRowType()),
						"order=" + order + ", cached=" + cached);
				Throwable cause = failure;
				while (cause.getCause() != null) cause = cause.getCause();
				assertInstanceOf(java.sql.SQLFeatureNotSupportedException.class, cause);
				assertTrue(cause.getMessage().contains("column 1 (v: "), cause.getMessage());
				assertTrue(cause.getMessage().endsWith(" TEXT)"), cause.getMessage());
			}
		}
	}

	private static final String EXPIRED = "Pyranid-managed JDBC handle is no longer valid outside its callback";

	/** CPU-bound work that runs for several seconds unless something interrupts it. */
	private static String countTo(long rows) {
		return "SELECT count(*) FROM (WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c LIMIT " + rows + ") SELECT x FROM c)";
	}

	private static void assertInterrupted(SQLException failure, String scenario) {
		assertEquals(SQLiteErrorCode.SQLITE_INTERRUPT, assertInstanceOf(SQLiteException.class, failure, scenario).getResultCode(), scenario);
	}

	@Test
	void anotherThreadCancelsAStatementTheRawCallbackCreatedWhileTheCallbackRuns(@TempDir Path directory) throws Exception {
		var source = new SQLiteDataSource();
		source.setUrl("jdbc:sqlite:" + directory.resolve("cancel.db"));
		Database database = Database.with(source, DatabaseType.SQLITE).build();
		database.query("CREATE TABLE marks (id INTEGER)").execute();
		String endless = countTo(100_000_000);
		for (boolean transaction : List.of(false, true)) {
			for (boolean connectionClass : List.of(false, true)) {
				String scenario = (transaction ? "in a transaction, " : "") + (connectionClass
						? "useRawConnection(Connection.class, callback), prepareStatement" : "useRawConnection(callback), createStatement");
				var retained = new AtomicReference<Statement>();
				RawConnectionOperation<Connection, SQLException> operation = connection -> {
					Statement statement = connectionClass ? connection.prepareStatement(endless) : connection.createStatement();
					retained.set(statement);
					SQLException interrupted;
					try (var watchdog = new RepeatingCancel(statement)) {
						interrupted = assertThrows(SQLException.class, () -> {
							if (statement instanceof PreparedStatement prepared) prepared.executeQuery();
							else statement.executeQuery(endless);
						}, scenario);
						assertTrue(watchdog.stop() > 0, scenario);
					}
					RepeatingCancel.closeAndAssertOnlyCancelCrossesThreads(statement, scenario);
					return Optional.of(interrupted);
				};
				Runnable work = () -> {
					database.query("DELETE FROM marks").execute();
					database.query("INSERT INTO marks VALUES (1)").execute();
					SQLException interrupted = (connectionClass ? database.useRawConnection(Connection.class, operation)
							: database.useRawConnection(operation)).orElseThrow();
					assertInterrupted(interrupted, scenario);
					// SQLite keeps the transaction after an interrupted read, so it continues and commits.
					database.query("INSERT INTO marks VALUES (2)").execute();
				};
				if (transaction) database.transaction(work::run);
				else work.run();
				assertEquals(List.of(1, 2), database.query("SELECT id FROM marks ORDER BY id").fetchList(Integer.class), scenario);
				Throwable late = RepeatingCancel.failureOnAnotherThread(() -> { retained.get().cancel(); return null; });
				assertEquals("Statement is closed", assertInstanceOf(SQLException.class, late, scenario).getMessage(), scenario);
				Throwable lateRead = RepeatingCancel.failureOnAnotherThread(retained.get()::getQueryTimeout);
				assertEquals(EXPIRED, assertInstanceOf(IllegalStateException.class, lateRead, scenario).getMessage(), scenario);
			}
		}
	}

	@Test
	void aDeadlineSweeperThatCatchesSQLExceptionSurvivesALateCancelAndStopsTheNextOverdueQuery(@TempDir Path directory) throws Exception {
		var source = new SQLiteDataSource();
		source.setUrl("jdbc:sqlite:" + directory.resolve("sweeper.db"));
		Database database = Database.with(source, DatabaseType.SQLITE).build();
		// Written to the JDBC contract: Statement.cancel() declares SQLException, so that is all the sweeper catches.
		var deadlines = new java.util.concurrent.ConcurrentHashMap<PreparedStatement, Long>();
		var refused = new java.util.concurrent.LinkedBlockingQueue<SQLException>();
		var scheduler = Executors.newSingleThreadScheduledExecutor();
		try {
			var sweeper = scheduler.scheduleWithFixedDelay(() -> {
				for (var entry : deadlines.entrySet()) {
					if (System.nanoTime() - entry.getValue() >= 0 && deadlines.remove(entry.getKey()) != null) {
						try {
							entry.getKey().cancel();
						} catch (SQLException closed) {
							refused.add(closed);
						}
					}
				}
			}, 5, 5, TimeUnit.MILLISECONDS);
			var finished = new AtomicReference<PreparedStatement>();
			assertEquals(List.of(1), database.query("SELECT 1").customize((ctx, ps) -> finished.set(ps)).fetchList(Integer.class));
			// The deadline passes after the query finished, as when a watchdog loses the race with completion.
			deadlines.put(finished.get(), System.nanoTime());
			SQLException late = refused.poll(5, TimeUnit.SECONDS);
			assertNotNull(late, "The sweeper did not report the late cancel");
			assertEquals("Statement is closed", late.getMessage());
			assertFalse(sweeper.isDone(), "The late cancel stopped the sweeper");

			long started = System.nanoTime();
			DatabaseException overdue = assertThrows(DatabaseException.class, () -> database.query(countTo(1_000_000_000))
					.customize((ctx, ps) -> deadlines.put(ps, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(200)))
					.fetchList(Long.class));
			assertTrue(TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - started) < 30, "The overdue query was not cancelled");
			Throwable cause = overdue;
			while (cause != null && !(cause instanceof SQLException)) cause = cause.getCause();
			assertInterrupted(assertInstanceOf(SQLException.class, cause, "overdue query"), "overdue query");
			assertFalse(sweeper.isDone());
			assertTrue(refused.isEmpty(), "The in-window cancel was refused: " + refused);
		} finally {
			scheduler.shutdownNow();
		}
	}

	@Test
	void aRowMapperCannotCancelFromAnotherThreadAndInterruptPyranidsOwnQuery(@TempDir Path directory) {
		var source = new SQLiteDataSource();
		source.setUrl("jdbc:sqlite:" + directory.resolve("mapper-cancel.db"));
		Database database = Database.with(source, DatabaseType.SQLITE).build();
		// On SQLite a cancel interrupts the whole connection, including the cursor this mapper is reading.
		List<Integer> mapped = database.query("SELECT x FROM (WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c LIMIT 3) SELECT x FROM c)")
				.fetchList(row -> {
					int x = row.resultSet().getInt(1);
					if (x == 1) {
						try (Statement created = row.resultSet().getStatement().getConnection().createStatement()) {
							Throwable refused = RepeatingCancel.failureOnAnotherThread(() -> { created.cancel(); return null; });
							assertEquals("Pyranid-managed JDBC handle may only be used on its callback's thread",
									assertInstanceOf(IllegalStateException.class, refused).getMessage());
						} catch (SQLException failure) {
							throw failure;
						} catch (Exception failure) {
							throw new AssertionError(failure);
						}
					}
					return Optional.of(x);
				});
		assertEquals(List.of(1, 2, 3), mapped);
	}

	@Test
	void aCancelledWriteThatEndsTheTransactionStopsItsLaterWork(@TempDir Path directory) {
		var source = new SQLiteDataSource();
		source.setUrl("jdbc:sqlite:" + directory.resolve("cancel-write.db"));
		Database database = Database.with(source, DatabaseType.SQLITE).build();
		database.query("CREATE TABLE marks (id INTEGER)").execute();
		database.query("CREATE TABLE numbers (x INTEGER)").execute();
		TransactionOutcome<Void> outcome = database.transactionWithOutcome(() -> {
			database.query("INSERT INTO marks VALUES (1)").execute();
			// SQLite rolls back the whole transaction when it interrupts a write. The callback swallows the failure.
			database.useRawConnection(connection -> {
				// Prepared before the watchdog starts: an interrupt that lands while SQLite parses fails the call before it
				// writes anything, so nothing would be rolled back.
				try (PreparedStatement statement = connection.prepareStatement(
						"INSERT INTO numbers WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c LIMIT 10000000) SELECT x FROM c");
						 var watchdog = new RepeatingCancel(statement)) {
					SQLException interrupted = assertThrows(SQLException.class, statement::executeUpdate);
					assertInterrupted(interrupted, "write");
					assertTrue(watchdog.stop() > 0, "write");
				}
				return Optional.empty();
			});
			database.query("INSERT INTO marks VALUES (2)").execute();
		});
		assertEquals(TransactionResult.ROLLED_BACK, outcome.getResult());
		assertEquals("SQLite rolled back the transaction before completion", outcome.getFailure().orElseThrow().getMessage());
		assertEquals(List.of(), database.query("SELECT id FROM marks").fetchList(Integer.class));
	}

	@Test
	void aCancelStillUnderWayWhenTheCallbackEndsCannotInterruptTheTransactionsLaterWork(@TempDir Path directory) throws Exception {
		for (boolean closes : List.of(true, false)) {
			String scenario = closes ? "the callback closes the statement" : "the callback leaves the statement open";
			var sqlite = new SQLiteDataSource();
			sqlite.setUrl("jdbc:sqlite:" + directory.resolve("slow-cancel-" + closes + ".db"));
			var cancelEntered = new CountDownLatch(1);
			var cancelReturned = new AtomicBoolean();
			var closedDuringCancel = new AtomicBoolean();
			// The driver's cancel reaches sqlite3_interrupt 300 ms late, as a networked driver's cancel can.
			DataSource slowCancel = (DataSource) Proxy.newProxyInstance(DataSource.class.getClassLoader(), new Class<?>[]{DataSource.class},
					(proxy, method, args) -> {
						Object result = call(sqlite, method, args);
						if (!(result instanceof Connection connection)) return result;
						return Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class}, (c, m, a) -> {
							Object value = call(connection, m, a);
							if (!m.getName().equals("createStatement")) return value;
							return Proxy.newProxyInstance(Statement.class.getClassLoader(), new Class<?>[]{Statement.class}, (st, sm, sa) -> {
								if (sm.getName().equals("close") && cancelEntered.getCount() == 0 && !cancelReturned.get())
									closedDuringCancel.set(true);
								if (!sm.getName().equals("cancel")) return call(value, sm, sa);
								cancelEntered.countDown();
								Thread.sleep(300);
								call(value, sm, sa);
								cancelReturned.set(true);
								return null;
							});
						});
					});
			Database database = Database.with(slowCancel, DatabaseType.SQLITE).build();
			ExecutorService watchdog = Executors.newSingleThreadExecutor();
			try {
				var retained = new AtomicReference<Statement>();
				var cancel = new AtomicReference<Future<?>>();
				TransactionOutcome<Long> outcome = database.transactionWithOutcome(() -> {
					database.useRawConnection(connection -> {
						Statement statement = connection.createStatement();
						retained.set(statement);
						cancel.set(watchdog.submit(() -> { statement.cancel(); return null; }));
						assertTrue(cancelEntered.await(5, TimeUnit.SECONDS), scenario);
						if (closes) statement.close();
						return Optional.empty();
					});
					assertTrue(cancelReturned.get(), "The callback returned while the driver was still cancelling: " + scenario);
					assertFalse(closedDuringCancel.get(), "The driver closed the statement while cancelling it: " + scenario);
					return database.query(countTo(10_000_000)).fetchObject(Long.class);
				});
				assertEquals(TransactionResult.COMMITTED, outcome.getResult(), () -> scenario + ": " + outcome.getFailure());
				assertEquals(Optional.of(10_000_000L), outcome.getAttemptedValue(), scenario);
				cancel.get().get(5, TimeUnit.SECONDS);
				Throwable late = RepeatingCancel.failureOnAnotherThread(() -> { retained.get().cancel(); return null; });
				assertEquals("Statement is closed", assertInstanceOf(SQLException.class, late, scenario).getMessage(), scenario);
			} finally {
				watchdog.shutdownNow();
			}
		}
	}

	private static Object call(Object target, Method method, Object[] args) throws Throwable {
		try { return method.invoke(target, args); }
		catch (InvocationTargetException failure) { throw failure.getCause(); }
	}
}
