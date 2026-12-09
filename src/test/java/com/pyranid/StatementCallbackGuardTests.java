/*
 * Copyright 2026 Revetware LLC.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may obtain a copy of the License at https://www.apache.org/licenses/LICENSE-2.0
 */
package com.pyranid;

import org.hsqldb.jdbc.JDBCConnection;
import org.hsqldb.jdbc.JDBCDataSource;
import org.junit.jupiter.api.Test;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Array;
import java.sql.CallableStatement;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLData;
import java.sql.SQLInput;
import java.sql.SQLOutput;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Timer;
import java.util.TimerTask;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class StatementCallbackGuardTests {
	private Database database() {
		JDBCDataSource source = new JDBCDataSource();
		source.setUrl("jdbc:hsqldb:mem:statementCallbackGuard");
		source.setUser("SA");
		return Database.with(source, DatabaseType.GENERIC).build();
	}

	private static void assertGuarded(Connection connection) throws SQLException {
		assertFalse(connection.isWrapperFor(JDBCConnection.class));
		assertThrows(SQLException.class, () -> connection.unwrap(JDBCConnection.class));
		assertThrows(IllegalStateException.class, connection::commit);
		assertSame(connection, connection.getMetaData().getConnection());
	}

	private static void assertGuarded(PreparedStatement statement) throws SQLException {
		assertGuarded(statement.getConnection());
		assertThrows(IllegalStateException.class, statement::close);
		assertThrows(IllegalStateException.class, statement::execute);
	}

	private static void assertGuarded(ResultSet rows) throws SQLException {
		Statement statement = rows.getStatement();
		assertGuarded(statement.getConnection());
		assertThrows(IllegalStateException.class, statement::close);
		assertThrows(IllegalStateException.class, rows::next);
		assertThrows(IllegalStateException.class, rows::close);
	}

	@Test
	void statementCustomizerAndDelegatingBindersEachReceiveTheirOwnScope() {
		var calls = new ArrayList<String>();
		var retained = new AtomicReference<PreparedStatement>();
		CustomParameterBinder surgical = new CustomParameterBinder() {
			@Override public Boolean appliesTo(TargetType type) { return true; }
			@Override public BindingResult bind(StatementContext<?> ctx, PreparedStatement stmt, Integer index, Object value) throws SQLException {
				assertGuarded(stmt);
				calls.add("bind");
				retained.set(stmt);
				return BindingResult.fallback();
			}
			@Override public BindingResult bindNull(StatementContext<?> ctx, PreparedStatement stmt, Integer index, TargetType type, Integer sqlType) throws SQLException {
				assertGuarded(stmt);
				calls.add("bindNull");
				retained.set(stmt);
				stmt.setInt(index, 6);
				return BindingResult.handled();
			}
		};
		PreparedStatementBinder defaults = PreparedStatementBinder.withCustomParameterBinders(List.of(surgical));
		PreparedStatementBinder outer = new PreparedStatementBinder() {
			@Override public <T> void bindParameter(StatementContext<T> ctx, PreparedStatement stmt, Integer index, Object value) throws SQLException {
				assertThrows(IllegalStateException.class, retained.get()::getConnection);
				assertGuarded(stmt);
				calls.add("outer");
				defaults.bindParameter(ctx, stmt, index, value);
				assertThrows(IllegalStateException.class, retained.get()::getConnection);
				assertGuarded(stmt);
				retained.set(stmt);
			}
		};
		Database db = database();
		db.transaction(() -> {
			Optional<Integer> result = db.query("VALUES (CAST(:first AS INTEGER) + CAST(:second AS INTEGER))")
					.bind("first", 4).bind("second", Parameters.listOf(Integer.class, null))
					.customize((ctx, stmt) -> {
						assertGuarded(stmt);
						retained.set(stmt);
					}).preparedStatementBinder(outer).fetchObject(Integer.class);
			assertEquals(Optional.of(10), result);
			assertEquals(List.of("outer", "bind", "outer", "bindNull"), calls);
			assertThrows(IllegalStateException.class, retained.get()::getConnection);
		});
	}

	@Test
	void rawRowsAndDelegatingMappersExpireEvenWhileTheTransactionAndOuterRowAreActive() {
		var mapped = new AtomicReference<ResultSet>();
		var projected = new AtomicReference<ResultSet>();
		var defaults = ResultSetMapper.withDefaultConfiguration();
		ResultSetMapper custom = new ResultSetMapper() {
			@Override public <T> Optional<T> map(StatementContext<T> ctx, ResultSet rows, Class<T> type, InstanceProvider provider) throws SQLException {
				if (mapped.get() != null) assertThrows(IllegalStateException.class, mapped.get()::getStatement);
				assertGuarded(rows);
				mapped.set(rows);
				return defaults.map(ctx, rows, type, provider);
			}
		};
		Database db = database();
		db.transaction(() -> {
			Query query = db.query("SELECT n FROM (VALUES (4), (6)) AS numbers(n) ORDER BY n").resultSetMapper(custom);
			assertEquals(List.of(4, 6), query.fetchList(Integer.class));
			assertEquals(List.of(4, 6), query.fetchStream(row -> {
				if (projected.get() != null) assertThrows(IllegalStateException.class, projected.get()::getStatement);
				ResultSet rows = row.resultSet();
				assertSame(rows, row.resultSet());
				assertGuarded(rows);
				projected.set(rows);
				Optional<Integer> value = row.as(Integer.class);
				assertThrows(IllegalStateException.class, mapped.get()::getStatement);
				assertEquals(value.orElseThrow().intValue(), rows.getInt(1));
				return value;
			}, stream -> stream.toList()));
			assertThrows(IllegalStateException.class, projected.get()::getStatement);
			assertThrows(IllegalStateException.class, mapped.get()::getStatement);
		});
	}

	@Test
	void cursorStatementAndArrayViewsExpireBetweenProjectedRows() {
		record Views(ResultSet cursor, Statement statement, Array array) {
			void assertExpired() {
				assertThrows(IllegalStateException.class, () -> cursor.getInt(1));
				assertThrows(IllegalStateException.class, statement::getQueryTimeout);
				assertThrows(IllegalStateException.class, array::getArray);
			}
		}
		var retained = new ArrayList<Views>();
		String sql = "SELECT n, CAST(ARRAY[n, n + 1] AS INTEGER ARRAY) FROM (VALUES (4), (6)) AS numbers(n) ORDER BY n";
		assertEquals(List.of(4, 6), database().query(sql).fetchList(row -> {
			if (!retained.isEmpty()) retained.get(0).assertExpired();
			ResultSet cursor = row.resultSet();
			Statement statement = cursor.getStatement();
			Array array = cursor.getArray(2);
			retained.add(new Views(cursor, statement, array));
			int value = cursor.getInt(1);
			assertEquals(0, statement.getQueryTimeout());
			assertThrows(IllegalStateException.class, statement::close);
			try {
				assertArrayEquals(new Object[]{value, value + 1}, (Object[]) array.getArray());
				try (ResultSet elements = array.getResultSet()) {
					assertTrue(elements.next());
					assertEquals(value, elements.getInt(2));
				}
			} finally {
				array.free();
			}
			return Optional.of(value);
		}));
		retained.get(1).assertExpired();
	}

	@Test
	void borrowedScalarGettersKeepTheDriversIndexedAndLabeledReadSemantics() {
		String sql = """
				SELECT * FROM (VALUES (
					TRUE, CAST(7 AS TINYINT), CAST(320 AS SMALLINT), 42000, CAST(42000000000 AS BIGINT),
					1.25, -12.5, 'value', X'0123', CAST(NULL AS INTEGER), CAST(NULL AS VARCHAR(16)),
					CAST(NULL AS VARBINARY(16))
				)) AS sample(flag, tiny, small, qty, big, fraction, decimal_value, label, payload, null_int, null_text, null_bytes)
				""";
		assertEquals(Optional.of("value"), database().query(sql).fetchObject(row -> {
			ResultSet rows = row.resultSet();
			assertTrue(rows.getBoolean(1));
			assertEquals((byte) 7, rows.getByte(2));
			assertEquals((short) 320, rows.getShort(3));
			assertEquals(42000, rows.getInt(4));
			assertEquals(42_000_000_000L, rows.getLong(5));
			assertEquals(1.25f, rows.getFloat(6));
			assertEquals(-12.5, rows.getDouble(7));
			assertEquals("value", rows.getString(8));
			assertArrayEquals(new byte[]{1, 0x23}, rows.getBytes(9));
			assertFalse(rows.wasNull());

			assertEquals(rows.getInt(4), rows.getInt("qty"));
			assertEquals(rows.getString(8), rows.getString("label"));
			assertArrayEquals(rows.getBytes(9), rows.getBytes("payload"));

			assertEquals(0, rows.getInt(10));
			assertTrue(rows.wasNull());
			assertNull(rows.getString(11));
			assertTrue(rows.wasNull());
			assertNull(rows.getBytes(12));
			assertTrue(rows.wasNull());

			assertThrows(SQLException.class, () -> rows.getInt(0));
			SQLException indexed = assertThrows(SQLException.class, () -> rows.getInt(8));
			SQLException labeled = assertThrows(SQLException.class, () -> rows.getInt("label"));
			assertEquals(labeled.getSQLState(), indexed.getSQLState());
			assertEquals("value", rows.getString(8));
			assertFalse(rows.wasNull());
			return Optional.of(rows.getString(8));
		}));
	}

	@Test
	void rowCursorIsThreadConfinedAndExpiresWhenTheMapperThrows() {
		Database db = database();
		var retained = new AtomicReference<ResultSet>();
		var failure = new IllegalArgumentException("invalid row");
		db.transaction(() -> {
			DatabaseException reported = assertThrows(DatabaseException.class, () -> db.query("VALUES (1)").fetchObject(row -> {
				ResultSet rows = row.resultSet();
				retained.set(rows);
				CompletableFuture.runAsync(() -> assertEquals(WRONG_THREAD,
						assertThrows(IllegalStateException.class, () -> rows.getInt(1)).getMessage())).join();
				assertEquals(1, rows.getInt(1));
				throw failure;
			}));
			assertSame(failure, reported.getCause());
			assertThrows(IllegalStateException.class, retained.get()::getStatement);
			assertEquals(Optional.of(2), db.query("VALUES (2)").fetchObject(Integer.class));
		});
	}
	@Test
	void publicDefaultBinderCannotExposeAMappedLocatorToACallerSuppliedStatement() {
		Array nativeArray = (Array) Proxy.newProxyInstance(Array.class.getClassLoader(), new Class<?>[]{Array.class},
				(proxy, method, args) -> { throw new AssertionError(method); });
		Object mapped = PyranidRawConnection.guardMappedValue(nativeArray);
		assertNotSame(nativeArray, mapped);
		AtomicReference<Object> bound = new AtomicReference<>();
		PreparedStatement supplied = (PreparedStatement) Proxy.newProxyInstance(PreparedStatement.class.getClassLoader(),
				new Class<?>[]{PreparedStatement.class}, (proxy, method, args) -> {
					if (!method.getName().equals("setObject")) throw new AssertionError(method);
					bound.set(args[1]);
					return null;
				});
		Database db = database();
		Optional<Integer> value = db.query("VALUES (1)").customize((ctx, actual) -> {
			PreparedStatementBinder.withDefaultConfiguration().bindParameter(ctx, supplied, 1, mapped);
			assertSame(mapped, bound.get());
		}).fetchObject(Integer.class);
		assertEquals(Optional.of(1), value);
	}

	@Test
	void customizedStatementCanCancelOnAnotherThreadUntilItsNormalOrStreamExecutionCloses() throws Exception {
		for (boolean streaming : List.of(false, true)) {
			var handle = new AtomicReference<PreparedStatement>();
			var executing = new CountDownLatch(1);
			var cancelled = new CountDownLatch(1);
			var cancellations = new AtomicInteger();
			var source = new JDBCDataSource() {
				@Override public Connection getConnection() throws SQLException {
					Connection connection = super.getConnection();
					return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
							(proxy, method, args) -> {
								Object result = invoke(connection, method, args);
								if (!(result instanceof PreparedStatement prepared)) return result;
								return Proxy.newProxyInstance(PreparedStatement.class.getClassLoader(), new Class<?>[]{PreparedStatement.class},
										(view, operation, parameters) -> {
											switch (operation.getName()) {
												case "execute", "executeQuery" -> {
													executing.countDown();
													assertTrue(cancelled.await(5, TimeUnit.SECONDS));
												}
												case "cancel" -> {
													cancellations.incrementAndGet();
													cancelled.countDown();
													return null;
												}
												case "close" -> assertEquals("Statement is closed", assertThrows(SQLException.class, handle.get()::cancel).getMessage());
											}
											return invoke(prepared, operation, parameters);
										});
							});
				}
			};
			source.setUrl("jdbc:hsqldb:mem:cancelCustomizedStatement");
			source.setUser("SA");
			Query query = Database.with(source, DatabaseType.GENERIC).build().query("VALUES (1)")
					.customize((ctx, prepared) -> handle.set(prepared));
			var finished = CompletableFuture.supplyAsync(() -> streaming
					? query.fetchStream(Integer.class, stream -> stream.toList()) : query.fetchList(Integer.class));
			assertTrue(executing.await(5, TimeUnit.SECONDS));
			assertThrows(IllegalStateException.class, handle.get()::getConnection);
			handle.get().cancel();
			assertEquals(List.of(1), finished.get(5, TimeUnit.SECONDS));
			assertEquals("Statement is closed", assertThrows(SQLException.class, handle.get()::cancel).getMessage());
			assertEquals(1, cancellations.get());
		}
	}

	@Test
	void aLateCancelOfACustomizedStatementThrowsTheSQLExceptionThatCancelDeclares() throws Exception {
		// A watchdog can lose the race with completion. It catches what Statement.cancel() declares, so it must get that.
		var source = new CancellingSource(false, new CountDownLatch(0));
		Database db = Database.with(source, DatabaseType.GENERIC).build();
		db.query("CREATE TABLE late_cancel (v INTEGER)").execute();
		ExecutorService watchdog = Executors.newSingleThreadExecutor();
		try {
			var captured = new ArrayList<PreparedStatement>();
			assertEquals(List.of(1), db.query("VALUES (1)").customize((ctx, ps) -> captured.add(ps)).fetchList(Integer.class));
			assertEquals(List.of(1), db.query("VALUES (1)").customize((ctx, ps) -> captured.add(ps))
					.fetchStream(Integer.class, stream -> stream.toList()));
			// Each chunk has its own statement, and the next chunk has not started when the consumer runs.
			var betweenChunks = new ArrayList<String>();
			db.query("INSERT INTO late_cancel (v) VALUES (:v)").batchChunkSize(1).customize((ctx, ps) -> captured.add(ps))
					.executeBatchIncrementally(List.of(Map.of("v", 1), Map.of("v", 2)),
							counts -> betweenChunks.add(cancelFailureOn(watchdog, captured.get(captured.size() - 1), SQLException.class)));
			assertEquals(List.of("Statement is closed", "Statement is closed"), betweenChunks);
			assertEquals(4, captured.size());
			for (PreparedStatement statement : captured) {
				assertEquals("Statement is closed", assertThrows(SQLException.class, statement::cancel).getMessage());
				assertEquals("Statement is closed", cancelFailureOn(watchdog, statement, SQLException.class));
			}
			assertEquals(0, source.cancellations.get());
			assertEquals(List.of(1, 2), db.query("SELECT v FROM late_cancel ORDER BY v").fetchList(Integer.class));
		} finally {
			watchdog.shutdownNow();
		}
	}

	@Test
	void aCustomizedStatementCancelsFromAnotherThreadWhileItsStreamIsRead() throws Exception {
		var handle = new AtomicReference<PreparedStatement>();
		var reading = new CountDownLatch(1);
		var cancelled = new CountDownLatch(1);
		var cancellations = new AtomicInteger();
		var source = new JDBCDataSource() {
			@Override public Connection getConnection() throws SQLException {
				Connection connection = super.getConnection();
				return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
						(proxy, method, args) -> {
							Object result = invoke(connection, method, args);
							if (!(result instanceof PreparedStatement prepared)) return result;
							return Proxy.newProxyInstance(PreparedStatement.class.getClassLoader(), new Class<?>[]{PreparedStatement.class},
									(view, operation, parameters) -> {
										switch (operation.getName()) {
											case "cancel" -> {
												cancellations.incrementAndGet();
												cancelled.countDown();
												return null;
											}
											case "executeQuery" -> {
												ResultSet rows = (ResultSet) invoke(prepared, operation, parameters);
												var served = new AtomicInteger();
												// The second next() waits for the cancel, as a long read would.
												return Proxy.newProxyInstance(ResultSet.class.getClassLoader(), new Class<?>[]{ResultSet.class}, (r, m, a) -> {
													if (m.getName().equals("next") && served.getAndIncrement() == 1) {
														reading.countDown();
														if (!cancelled.await(5, TimeUnit.SECONDS)) throw new SQLException("The statement was not cancelled");
														throw new SQLException("canceling statement due to user request", "57014");
													}
													return invoke(rows, m, a);
												});
											}
										}
										return invoke(prepared, operation, parameters);
									});
						});
			}
		};
		source.setUrl("jdbc:hsqldb:mem:cancelWhileStreamIsRead");
		source.setUser("SA");
		Query query = Database.with(source, DatabaseType.GENERIC).build().query("VALUES (1)").customize((ctx, ps) -> handle.set(ps));
		var finished = CompletableFuture.supplyAsync(() -> query.fetchStream(Integer.class, stream -> stream.toList()));
		assertTrue(reading.await(5, TimeUnit.SECONDS));
		handle.get().cancel();
		ExecutionException failure = assertThrows(ExecutionException.class, () -> finished.get(10, TimeUnit.SECONDS));
		assertEquals(Optional.of("57014"), assertInstanceOf(DatabaseException.class, failure.getCause()).getSqlState());
		assertEquals(1, cancellations.get());
		assertEquals("Statement is closed", assertThrows(SQLException.class, handle.get()::cancel).getMessage());
	}

	@Test
	void aCustomizedStatementStaysCancellableWhileItsResultsClose() throws Exception {
		// Some drivers close an unfinished result by reading the rest of it, for example after a stream's findFirst().
		for (boolean streaming : List.of(false, true)) {
			var handle = new AtomicReference<PreparedStatement>();
			var closingResults = new CountDownLatch(1);
			var cancelled = new CountDownLatch(1);
			var cancellations = new AtomicInteger();
			var source = new JDBCDataSource() {
				@Override public Connection getConnection() throws SQLException {
					Connection connection = super.getConnection();
					return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
							(proxy, method, args) -> {
								Object result = invoke(connection, method, args);
								if (!(result instanceof PreparedStatement prepared)) return result;
								return Proxy.newProxyInstance(PreparedStatement.class.getClassLoader(), new Class<?>[]{PreparedStatement.class},
										(view, operation, parameters) -> {
											switch (operation.getName()) {
												case "cancel" -> {
													cancellations.incrementAndGet();
													cancelled.countDown();
													return null;
												}
												case "executeQuery" -> {
													ResultSet rows = (ResultSet) invoke(prepared, operation, parameters);
													return Proxy.newProxyInstance(ResultSet.class.getClassLoader(), new Class<?>[]{ResultSet.class}, (r, m, a) -> {
														if (m.getName().equals("close")) {
															closingResults.countDown();
															if (!cancelled.await(5, TimeUnit.SECONDS)) throw new SQLException("The drain was not cancelled");
														}
														return invoke(rows, m, a);
													});
												}
											}
											return invoke(prepared, operation, parameters);
										});
							});
				}
			};
			source.setUrl("jdbc:hsqldb:mem:cancelWhileResultsClose");
			source.setUser("SA");
			Query query = Database.with(source, DatabaseType.GENERIC).build().query("VALUES (1)").customize((ctx, ps) -> handle.set(ps));
			var finished = CompletableFuture.supplyAsync(() -> streaming
					? query.fetchStream(Integer.class, stream -> stream.findFirst()) : query.fetchObject(Integer.class));
			assertTrue(closingResults.await(5, TimeUnit.SECONDS));
			handle.get().cancel();
			assertEquals(Optional.of(1), finished.get(5, TimeUnit.SECONDS), "streaming=" + streaming);
			assertEquals(1, cancellations.get());
			assertEquals("Statement is closed", assertThrows(SQLException.class, handle.get()::cancel).getMessage());
		}
	}

	@Test
	void aCustomizedStatementsCleanupWaitsForACancelThatIsUnderWay() throws Exception {
		var source = new CancellingSource(false, new CountDownLatch(1));
		Database db = Database.with(source, DatabaseType.GENERIC).build();
		ExecutorService watchdog = Executors.newSingleThreadExecutor();
		try {
			var owner = new AtomicReference<Thread>();
			var retained = new AtomicReference<PreparedStatement>();
			var cancel = new AtomicReference<Future<?>>();
			CompletableFuture<List<Integer>> query = CompletableFuture.supplyAsync(() -> db.query("VALUES (1)").customize((ctx, ps) -> {
				owner.set(Thread.currentThread());
				retained.set(ps);
				cancel.set(watchdog.submit(() -> { ps.cancel(); return null; }));
				try {
					assertTrue(source.cancelEntered.await(5, TimeUnit.SECONDS));
				} catch (InterruptedException e) {
					throw new AssertionError(e);
				}
			}).fetchList(Integer.class));
			assertTrue(source.cancelEntered.await(5, TimeUnit.SECONDS));
			awaitBlockedIn(owner.get(), "release", query);
			source.cancelMayReturn.countDown();
			assertEquals(List.of(1), query.get(5, TimeUnit.SECONDS));
			cancel.get().get(5, TimeUnit.SECONDS);
			assertEquals(0, source.closedDuringCancel.get());
			assertEquals("Statement is closed", cancelFailureOn(watchdog, retained.get(), SQLException.class));
			assertEquals(1, source.cancellations.get());
		} finally {
			watchdog.shutdownNow();
		}
	}

	@Test
	void aWatchdogThatKeepsCancellingCannotHoldOffACustomizedStatementsCleanup() throws Exception {
		// Each driver cancel takes 2 ms, and the watchdog asks again as soon as one returns, until it gets SQLException.
		var source = new CancellingSource(false, new CountDownLatch(0), 2);
		Database db = Database.with(source, DatabaseType.GENERIC).build();
		ExecutorService watchdog = Executors.newSingleThreadExecutor();
		try {
			var calls = new AtomicReference<Future<SQLException>>();
			source.owner = Thread.currentThread();
			assertEquals(List.of(1), db.query("VALUES (1)").customize((ctx, ps) -> {
				calls.set(watchdog.submit(() -> {
					while (true) {
						try {
							ps.cancel();
						} catch (SQLException stopped) {
							return stopped;
						}
					}
				}));
				long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
				while (source.cancellations.get() < 5) {
					if (System.nanoTime() > deadline) fail("The watchdog's cancels did not reach the driver");
					Thread.onSpinWait();
				}
			}).fetchList(Integer.class));
			assertTrue(source.cancelsStartedWhileOwnerWaits.get() <= 1,
					source.cancelsStartedWhileOwnerWaits.get() + " driver cancels started while cleanup waited");
			assertEquals("Statement is closed", calls.get().get(5, TimeUnit.SECONDS).getMessage());
		} finally {
			watchdog.shutdownNow();
		}
	}

	private static final String WRONG_THREAD = "Pyranid-managed JDBC handle may only be used on its callback's thread";
	private static final String RAW_WRONG_THREAD = WRONG_THREAD
			+ ". Another thread may only call Statement.cancel() on a statement the callback created";
	private static final String EXPIRED = "Pyranid-managed JDBC handle is no longer valid outside its callback";

	/**
	 * A data source whose statements count driver cancels. A cancel signals {@code cancelEntered} and returns only when
	 * {@code cancelMayReturn} opens. If {@code executionWaitsForCancel}, execution waits for a cancel and then fails with
	 * SQLState 57014, as a long query would; otherwise it runs normally.
	 */
	private static final class CancellingSource extends JDBCDataSource {
		final AtomicInteger cancellations = new AtomicInteger();
		final CountDownLatch cancelEntered = new CountDownLatch(1);
		final CountDownLatch cancelMayReturn;
		final AtomicInteger closedDuringCancel = new AtomicInteger();
		// Driver cancels that started while {@code owner} was blocked in PyranidRawConnection.closing() or a release().
		final AtomicInteger cancelsStartedWhileOwnerWaits = new AtomicInteger();
		volatile Thread owner;
		private final boolean executionWaitsForCancel;
		private final long cancelMillis;

		CancellingSource(boolean executionWaitsForCancel, CountDownLatch cancelMayReturn, long cancelMillis) {
			this.executionWaitsForCancel = executionWaitsForCancel;
			this.cancelMayReturn = cancelMayReturn;
			this.cancelMillis = cancelMillis;
			setUrl("jdbc:hsqldb:mem:cancelRawStatement-" + java.util.UUID.randomUUID());
			setUser("SA");
		}

		CancellingSource(boolean executionWaitsForCancel, CountDownLatch cancelMayReturn) {
			this(executionWaitsForCancel, cancelMayReturn, 0);
		}

		CancellingSource() {
			this(true, new CountDownLatch(0));
		}

		@Override public Connection getConnection() throws SQLException {
			Connection connection = super.getConnection();
			return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
					(proxy, method, args) -> {
						Object result = invoke(connection, method, args);
						if (!(result instanceof Statement statement)) return result;
						Class<?> type = result instanceof CallableStatement ? CallableStatement.class
								: result instanceof PreparedStatement ? PreparedStatement.class : Statement.class;
						var cancelled = new CountDownLatch(1);
						var cancelling = new java.util.concurrent.atomic.AtomicBoolean();
						return Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, (view, operation, parameters) -> {
							switch (operation.getName()) {
								case "cancel" -> {
									Thread owner = this.owner;
									if (owner != null && (blockedIn(owner, "closeStatement") || blockedIn(owner, "release")))
										this.cancelsStartedWhileOwnerWaits.incrementAndGet();
									cancelling.set(true);
									this.cancellations.incrementAndGet();
									this.cancelEntered.countDown();
									try {
										assertTrue(this.cancelMayReturn.await(5, TimeUnit.SECONDS));
										if (this.cancelMillis > 0) Thread.sleep(this.cancelMillis);
									} finally {
										cancelling.set(false);
									}
									cancelled.countDown();
									return null;
								}
								case "close" -> {
									if (cancelling.get()) this.closedDuringCancel.incrementAndGet();
								}
								default -> {
									if (this.executionWaitsForCancel && operation.getName().startsWith("execute")) {
										if (!cancelled.await(5, TimeUnit.SECONDS)) throw new SQLException("The statement was not cancelled");
										throw new SQLException("canceling statement due to user request", "57014");
									}
								}
							}
							return invoke(statement, operation, parameters);
						});
					});
		}
	}

	private static Throwable failureOn(ExecutorService thread, java.util.concurrent.Callable<?> call) {
		ExecutionException failure = assertThrows(ExecutionException.class, () -> thread.submit(call).get(5, TimeUnit.SECONDS));
		return failure.getCause();
	}

	private static String cancelFailureOn(ExecutorService thread, Statement statement, Class<? extends Throwable> type) {
		return assertInstanceOf(type, failureOn(thread, () -> { statement.cancel(); return null; })).getMessage();
	}

	private static String failureMessageOn(ExecutorService thread, java.util.concurrent.Callable<?> call) {
		return assertInstanceOf(IllegalStateException.class, failureOn(thread, call)).getMessage();
	}

	@FunctionalInterface
	private interface RawStatementCall {
		Optional<SQLException> run(Database db, RawConnectionOperation<Connection, SQLException> operation);
	}

	@FunctionalInterface
	private interface StatementFactory {
		Statement create(Connection connection) throws SQLException;
	}

	@Test
	void statementsCreatedInRawCallbacksCancelOnAnotherThreadOnlyUntilClosedOrTheCallbackReturns() throws Exception {
		Map<String, RawStatementCall> callers = new java.util.LinkedHashMap<>();
		callers.put("useRawConnection(callback)", Database::useRawConnection);
		callers.put("useRawConnection(Connection.class, callback)", (db, operation) -> db.useRawConnection(Connection.class, operation));
		callers.put("useRawConnection in a transaction", (db, operation) -> db.transaction(() -> db.useRawConnection(operation)));
		callers.put("readDatabaseMetaData", (db, operation) -> {
			var result = new AtomicReference<SQLException>();
			db.readDatabaseMetaData(metaData -> {
				try { result.set(operation.perform(metaData.getConnection()).orElseThrow()); }
				catch (SQLException | RuntimeException failure) { throw failure; }
				catch (Exception failure) { throw new AssertionError(failure); }
			});
			return Optional.of(result.get());
		});
		Map<String, StatementFactory> factories = new java.util.LinkedHashMap<>();
		factories.put("createStatement", Connection::createStatement);
		factories.put("prepareStatement", connection -> connection.prepareStatement("VALUES (1)"));
		factories.put("prepareCall", connection -> connection.prepareCall("VALUES (1)"));
		ExecutorService watchdog = Executors.newSingleThreadExecutor();
		try {
			for (var caller : callers.entrySet()) {
				for (var factory : factories.entrySet()) {
					String scenario = caller.getKey() + ", " + factory.getKey();
					var source = new CancellingSource();
					Database db = Database.with(source, DatabaseType.GENERIC).build();
					var retained = new AtomicReference<Statement>();
					SQLException failure = caller.getValue().run(db, connection -> {
						Statement statement = factory.getValue().create(connection);
						assertEquals(factory.getKey().equals("prepareCall"), statement instanceof CallableStatement, scenario);
						retained.set(statement);
						Future<?> cancel = watchdog.submit(() -> { statement.cancel(); return null; });
						SQLException executed = assertThrows(SQLException.class, () -> {
							if (statement instanceof PreparedStatement preparedStatement) preparedStatement.execute();
							else statement.execute("VALUES (1)");
						}, scenario);
						cancel.get(5, TimeUnit.SECONDS);
						assertEquals(RAW_WRONG_THREAD, failureMessageOn(watchdog, statement::getQueryTimeout), scenario);
						assertEquals(RAW_WRONG_THREAD, failureMessageOn(watchdog, statement::getConnection), scenario);
						assertEquals(RAW_WRONG_THREAD, failureMessageOn(watchdog, connection::createStatement), scenario);
						statement.close();
						// Once closed, the statement may be cached by the driver for other work, so no cancel reaches it.
						assertEquals("Statement is closed", cancelFailureOn(watchdog, statement, SQLException.class), scenario);
						assertEquals("Statement is closed", assertThrows(SQLException.class, statement::cancel).getMessage(), scenario);
						return Optional.of(executed);
					}).orElseThrow();
					assertEquals("57014", failure.getSQLState(), scenario);
					assertEquals("Statement is closed", cancelFailureOn(watchdog, retained.get(), SQLException.class), scenario);
					SQLException closed = assertThrows(SQLException.class, retained.get()::cancel, scenario);
					assertEquals("Statement is closed", closed.getMessage(), scenario);
					assertNull(closed.getSQLState(), scenario);
					assertEquals(EXPIRED, failureMessageOn(watchdog, retained.get()::getQueryTimeout), scenario);
					assertEquals(1, source.cancellations.get(), scenario);
				}
			}
		} finally {
			watchdog.shutdownNow();
		}
	}

	@Test
	void aStatementStillOpenWhenTheRawCallbackReturnsCannotBeCancelledAfterIt() throws Exception {
		var source = new CancellingSource(false, new CountDownLatch(0));
		Database db = Database.with(source, DatabaseType.GENERIC).build();
		ExecutorService watchdog = Executors.newSingleThreadExecutor();
		try {
			var retained = new AtomicReference<Statement>();
			db.useRawConnection(connection -> {
				Statement statement = connection.createStatement();
				retained.set(statement);
				statement.cancel();
				watchdog.submit(() -> { statement.cancel(); return null; }).get(5, TimeUnit.SECONDS);
				return Optional.empty();
			});
			assertEquals("Statement is closed", cancelFailureOn(watchdog, retained.get(), SQLException.class));
			assertEquals(2, source.cancellations.get());
		} finally {
			watchdog.shutdownNow();
		}
	}

	@Test
	void aTimerThatCatchesOnlySQLExceptionCanRunAgainAfterARawCallbackReturns() throws Exception {
		var source = new CancellingSource(false, new CountDownLatch(0));
		Database db = Database.with(source, DatabaseType.GENERIC).build();
		Statement retained = db.useRawConnection(connection -> {
			try (Statement statement = connection.createStatement()) {
				return Optional.of(statement);
			}
		}).orElseThrow();

		// An unchecked exception terminates the Timer thread and prevents its next task from running.
		var closeFailure = new AtomicReference<SQLException>();
		var twoRuns = new CountDownLatch(2);
		Timer timer = new Timer(true);
		try {
			timer.schedule(new TimerTask() {
				@Override public void run() {
					try { retained.cancel(); }
					catch (SQLException closed) { closeFailure.set(closed); }
					twoRuns.countDown();
				}
			}, 0, 10);
			assertTrue(twoRuns.await(5, TimeUnit.SECONDS), "The watchdog failed to run twice");
			assertNotNull(closeFailure.get());
			assertEquals("Statement is closed", closeFailure.get().getMessage());
			assertNull(closeFailure.get().getSQLState());
			assertEquals(0, source.cancellations.get());
		} finally {
			timer.cancel();
		}
	}

	/** True if {@code owner} is parked inside {@code method} of a raw connection or a customizer's cancel handle. */
	private static boolean blockedIn(Thread owner, String method) {
		Thread.State state = owner.getState();
		if (state != Thread.State.WAITING && state != Thread.State.TIMED_WAITING) return false;
		for (StackTraceElement frame : owner.getStackTrace())
			if ((frame.getClassName().equals(PyranidRawConnection.class.getName())
					|| frame.getClassName().equals(StatementCancellation.class.getName())) && frame.getMethodName().equals(method))
				return true;
		return false;
	}

	/** Waits until {@code owner} blocks in {@code method} (see {@link #blockedIn}), or fails if {@code done} first. */
	private static void awaitBlockedIn(Thread owner, String method, CompletableFuture<?> done) throws InterruptedException {
		long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
		while (System.nanoTime() < deadline) {
			assertFalse(done.isDone(), "The callback went past " + method + " while the driver was still cancelling");
			if (blockedIn(owner, method)) return;
			Thread.sleep(5);
		}
		fail("The callback's thread did not block in " + method);
	}

	@Test
	void aRawCallbackClosesOrReturnsOnlyAfterACancelThatIsUnderWayReturns() throws Exception {
		for (boolean closes : List.of(true, false)) {
			var source = new CancellingSource(true, new CountDownLatch(1));
			Database db = Database.with(source, DatabaseType.GENERIC).build();
			ExecutorService watchdog = Executors.newSingleThreadExecutor();
			try {
				var owner = new AtomicReference<Thread>();
				var retained = new AtomicReference<Statement>();
				var cancel = new AtomicReference<Future<?>>();
				CompletableFuture<Optional<Object>> callback = CompletableFuture.supplyAsync(() -> db.useRawConnection(connection -> {
					owner.set(Thread.currentThread());
					Statement statement = connection.createStatement();
					retained.set(statement);
					cancel.set(watchdog.submit(() -> { statement.cancel(); return null; }));
					assertTrue(source.cancelEntered.await(5, TimeUnit.SECONDS));
					if (closes) statement.close();
					return Optional.empty();
				}));
				assertTrue(source.cancelEntered.await(5, TimeUnit.SECONDS));
				awaitBlockedIn(owner.get(), closes ? "closeStatement" : "release", callback);
				source.cancelMayReturn.countDown();
				assertEquals(Optional.empty(), callback.get(5, TimeUnit.SECONDS));
				cancel.get().get(5, TimeUnit.SECONDS);
				assertEquals(0, source.closedDuringCancel.get());
				assertEquals("Statement is closed", cancelFailureOn(watchdog, retained.get(), SQLException.class));
				assertEquals(1, source.cancellations.get());
			} finally {
				watchdog.shutdownNow();
			}
		}
	}

	@Test
	void aWatchdogThatKeepsCancellingCannotHoldOffTheCallbacksCloseOrReturn() throws Exception {
		for (boolean closes : List.of(true, false)) {
			String scenario = closes ? "close" : "return";
			// Each driver cancel holds the lock for 2 ms, and the watchdog asks again as soon as one returns. An unfair lock
			// would let it win again and again while the callback's close or return waits.
			var source = new CancellingSource(false, new CountDownLatch(0), 2);
			Database db = Database.with(source, DatabaseType.GENERIC).build();
			ExecutorService watchdog = Executors.newSingleThreadExecutor();
			try {
				var calls = new AtomicReference<Future<Throwable>>();
				db.useRawConnection(connection -> {
					source.owner = Thread.currentThread();
					Statement statement = connection.createStatement();
					calls.set(watchdog.submit(() -> {
						while (true) {
							try { statement.cancel(); } catch (SQLException stopped) { return stopped; }
						}
					}));
					long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
					while (source.cancellations.get() < 5) {
						if (calls.get().isDone()) fail("The watchdog stopped: " + calls.get().get());
						if (System.nanoTime() > deadline) fail("The watchdog's cancels did not reach the driver");
						Thread.sleep(1);
					}
					if (closes) {
						statement.close();
						// Wait for the watchdog here, so it sees the close rather than the release after the callback returns.
						calls.get().get(5, TimeUnit.SECONDS);
					}
					return Optional.empty();
				});
				// The cancel already under way when the callback starts waiting finishes; no new one may start.
				assertTrue(source.cancelsStartedWhileOwnerWaits.get() <= 1, scenario + ": "
						+ source.cancelsStartedWhileOwnerWaits.get() + " driver cancels started while the callback waited");
				Throwable stopped = calls.get().get(5, TimeUnit.SECONDS);
				assertEquals("Statement is closed", assertInstanceOf(SQLException.class, stopped).getMessage());
			} finally {
				watchdog.shutdownNow();
			}
		}
	}

	@Test
	void statementsPyranidRunsCannotBeCancelledThroughCallbackViews() throws Exception {
		var source = new CancellingSource();
		ExecutorService watchdog = Executors.newSingleThreadExecutor();
		try {
			var bound = new AtomicReference<Statement>();
			PreparedStatementBinder binder = new PreparedStatementBinder() {
				@Override public <T> void bindParameter(StatementContext<T> ctx, PreparedStatement stmt, Integer index, Object value) {
					bound.set(stmt);
					assertEquals(WRONG_THREAD, cancelFailureOn(watchdog, stmt, IllegalStateException.class));
					assertEquals("Cannot call cancel on Pyranid's active PreparedStatement",
							assertThrows(IllegalStateException.class, stmt::cancel).getMessage());
					throw new IllegalArgumentException("bound");
				}
			};
			Database binding = Database.with(source, DatabaseType.GENERIC).preparedStatementBinder(binder).build();
			DatabaseException bindFailure = assertThrows(DatabaseException.class,
					() -> binding.query("VALUES (CAST(:v AS INTEGER))").bind("v", 1).fetchObject(Integer.class));
			assertEquals("bound", bindFailure.getCause().getMessage());
			assertEquals(EXPIRED, cancelFailureOn(watchdog, bound.get(), IllegalStateException.class));
			assertEquals(0, source.cancellations.get());
		} finally {
			watchdog.shutdownNow();
		}
	}

	@Test
	void statementsOtherCallbacksCreateStayOnTheirThreadEvenForCancel() throws Exception {
		var source = new CancellingSource(false, new CountDownLatch(0));
		ExecutorService watchdog = Executors.newSingleThreadExecutor();
		var refusals = new ArrayList<String>();
		StatementFactory refuseCrossThreadCancel = connection -> {
			try (Statement created = connection.createStatement()) {
				refusals.add(cancelFailureOn(watchdog, created, IllegalStateException.class));
			}
			return null;
		};
		try {
			PreparedStatementBinder binder = new PreparedStatementBinder() {
				@Override public <T> void bindParameter(StatementContext<T> ctx, PreparedStatement stmt, Integer index, Object value) throws SQLException {
					refuseCrossThreadCancel.create(stmt.getConnection());
					PreparedStatementBinder.withDefaultConfiguration().bindParameter(ctx, stmt, index, value);
				}
			};
			Database db = Database.with(source, DatabaseType.GENERIC).preparedStatementBinder(binder).build();
			assertEquals(Optional.of(1), db.query("VALUES (1)").fetchObject(row -> {
				refuseCrossThreadCancel.create(row.resultSet().getStatement().getConnection());
				return Optional.of(row.resultSet().getInt(1));
			}));
			assertEquals(Optional.of(2), db.query("VALUES (CAST(:v AS INTEGER))").bind("v", 2).fetchObject(Integer.class));
			assertEquals(Optional.of(3), db.query("VALUES (3)")
					.customize((ctx, prepared) -> refuseCrossThreadCancel.create(prepared.getConnection()))
					.fetchObject(Integer.class));
			assertEquals(List.of(WRONG_THREAD, WRONG_THREAD, WRONG_THREAD), refusals);
			assertEquals(0, source.cancellations.get());
		} finally {
			watchdog.shutdownNow();
		}
	}

	private static Object invoke(Object target, Method method, Object[] args) throws Throwable {
		try { return method.invoke(target, args); }
		catch (InvocationTargetException failure) { throw failure.getCause(); }
	}

	public static class MappedDatum implements SQLData {
		@Override public String getSQLTypeName() { return "APP.MAPPED_DATUM"; }
		@Override public void readSQL(SQLInput input, String name) { throw new AssertionError("unexpected SQLData read"); }
		@Override public void writeSQL(SQLOutput output) { throw new AssertionError("unexpected SQLData write"); }
	}

	@Test
	void nativeAndCallbackReadsShareOneTypeMapCheckPerEagerOrStreamingQuery() {
		var checks = new AtomicInteger();
		var source = new JDBCDataSource() {
			@Override public Connection getConnection() throws SQLException {
				Connection physical = super.getConnection();
				return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
						(proxy, method, args) -> {
							if (method.getName().equals("getTypeMap")) {
								checks.incrementAndGet();
								return Map.of("APP.MAPPED_DATUM", MappedDatum.class);
							}
							return invoke(physical, method, args);
						});
			}
		};
		source.setUrl("jdbc:hsqldb:mem:readTypeMap");
		source.setUser("SA");
		Database db = Database.with(source, DatabaseType.GENERIC).build();
		assertTrue(db.query("SELECT n FROM (VALUES (4)) AS numbers(n) WHERE 1=0").fetchObject(Integer.class).isEmpty());
		assertEquals(0, checks.get());
		Query query = db.query("SELECT n FROM (VALUES (4), (6)) AS numbers(n) ORDER BY n");
		assertEquals(List.of(4, 6), query.fetchList(Integer.class));
		assertEquals(1, checks.get());
		RowMapper<Integer> read = row -> Optional.of((Integer) row.resultSet().getObject(1));
		assertEquals(List.of(4, 6), query.fetchStream(read, rows -> rows.toList()));
		assertEquals(2, checks.get());
	}

	private static Database typeMappedDatabase(String name, Map<String, Class<?>> types) {
		var source = new JDBCDataSource() {
			@Override public Connection getConnection() throws SQLException {
				Connection physical = super.getConnection();
				return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
						(proxy, method, args) -> method.getName().equals("getTypeMap") ? types : invoke(physical, method, args));
			}
		};
		source.setUrl("jdbc:hsqldb:mem:" + name + "-" + java.util.UUID.randomUUID());
		source.setUser("SA");
		return Database.with(source, DatabaseType.GENERIC).build();
	}

	public record Note(Integer id, String body) {}

	public record IdOnly(Integer id) {}

	private static List<Object> readUnconvertedValues(ResultSet rows) throws SQLException {
		Array numbers = rows.getArray("numbers");
		List<Object> values = new ArrayList<>(List.of(rows.getObject("body") != null, List.of((Object[]) numbers.getArray())));
		try (ResultSet elements = numbers.getResultSet()) {
			while (elements.next()) values.add(elements.getObject(2));
		}
		values.add(rows.getObject("tag") == null);
		return values;
	}

	private static String rootMessage(Throwable failure) {
		while (failure.getCause() != null) failure = failure.getCause();
		return failure.getMessage();
	}

	@Test
	void converterMapLeavesValuesItCannotConvertReadable() {
		// The map names a user-defined type, so LOB, OTHER and built-in array columns read as they would without it.
		Database db = typeMappedDatabase("typeMapScope", Map.of("APP.MAPPED_DATUM", MappedDatum.class));
		db.query("CREATE TABLE notes (id INT, body CLOB, data BLOB, numbers INT ARRAY, tag OTHER)").execute();
		db.query("INSERT INTO notes (id, body, data, numbers) VALUES (1, 'hello', X'0102', ARRAY[3, 4])").execute();
		String all = "SELECT id, body, data, numbers, tag FROM notes";
		assertEquals(new Note(1, "hello"), db.query(all).fetchObject(Note.class).orElseThrow());
		assertArrayEquals(new byte[]{1, 2}, db.query("SELECT data FROM notes").fetchObject(byte[].class).orElseThrow());
		assertArrayEquals(new Integer[]{3, 4}, db.query("SELECT numbers FROM notes").fetchObject(Integer[].class).orElseThrow());
		assertEquals(List.of("id", "body", "data", "numbers", "tag"),
				List.copyOf(db.query(all).fetchObject(Query.mapRowType()).orElseThrow().keySet()));
		List<Object> expected = List.of(true, List.of(3, 4), 3, 4, true);
		assertEquals(expected, db.query(all).fetchObject(row -> Optional.of(readUnconvertedValues(row.resultSet()))).orElseThrow());
		assertEquals(expected, db.useRawConnection(connection -> {
			try (var statement = connection.prepareStatement(all); var rows = statement.executeQuery()) {
				assertTrue(rows.next());
				return Optional.of(readUnconvertedValues(rows));
			}
		}).orElseThrow());
	}

	@Test
	void converterMapRefusesAColumnWhoseTypeItNamesEvenFromANestedRow() {
		Database db = typeMappedDatabase("typeMapRefusal", Map.of("APP.OTHER", MappedDatum.class));
		db.query("CREATE TABLE tags (id INT, tag OTHER)").execute();
		db.query("INSERT INTO tags (id) VALUES (1)").execute();
		String sql = "SELECT id, tag FROM tags";
		String refusal = "Configured JDBC type conversions require a typed raw connection for column 2 (TAG: OTHER)";
		assertEquals(refusal, rootMessage(assertThrows(DatabaseException.class, () -> db.query(sql).fetchObject(IdOnly.class))));
		assertEquals(refusal, rootMessage(assertThrows(DatabaseException.class, () -> db.query(sql).fetchObject(row -> row.as(IdOnly.class)))));
		// Row.as() inside another query's mapper still checks the row's own result.
		assertEquals(refusal, rootMessage(assertThrows(DatabaseException.class, () -> db.query(sql).fetchObject(row ->
				db.query("VALUES (1)").fetchObject(inner -> row.as(IdOnly.class))))));
		assertEquals(refusal, rootMessage(assertThrows(DatabaseException.class, () -> db.query(sql).fetchObject(row ->
				Optional.ofNullable(row.resultSet().getObject("tag"))))));
		assertEquals(refusal, rootMessage(assertThrows(DatabaseException.class, () -> db.useRawConnection(connection -> {
			try (var statement = connection.prepareStatement(sql); var rows = statement.executeQuery()) {
				assertTrue(rows.next());
				assertEquals(1, rows.getObject(1));
				return Optional.ofNullable(rows.getObject(2));
			}
		}))));
		assertEquals(new IdOnly(1), db.query("SELECT id FROM tags").fetchObject(IdOnly.class).orElseThrow());
		// The first column is checked too.
		assertEquals("Configured JDBC type conversions require a typed raw connection for column 1 (TAG: OTHER)",
				rootMessage(assertThrows(DatabaseException.class, () -> db.query("SELECT tag, id FROM tags").fetchObject(IdOnly.class))));
		// A mapper that catches the refusal cannot retry its way past it.
		AtomicInteger refusals = new AtomicInteger();
		assertEquals(refusal, rootMessage(assertThrows(DatabaseException.class, () -> db.query(sql).fetchObject(row -> {
			assertThrows(java.sql.SQLFeatureNotSupportedException.class, () -> row.as(IdOnly.class));
			refusals.incrementAndGet();
			return Optional.of(row.as(IdOnly.class));
		}))));
		assertEquals(1, refusals.get());
		// Rows from Statement.getResultSet() are checked like rows from executeQuery().
		assertEquals(refusal, rootMessage(assertThrows(DatabaseException.class, () -> db.useRawConnection(connection -> {
			try (Statement statement = connection.createStatement()) {
				assertTrue(statement.execute(sql));
				ResultSet rows = statement.getResultSet();
				assertTrue(rows.next());
				return Optional.ofNullable(rows.getObject(2));
			}
		}))));
		assertEquals(refusal, rootMessage(assertThrows(DatabaseException.class, () -> db.useRawConnection(connection -> {
			try (PreparedStatement statement = connection.prepareStatement(sql)) {
				assertTrue(statement.execute());
				ResultSet rows = statement.getResultSet();
				assertTrue(rows.next());
				return Optional.ofNullable(rows.getObject("tag"));
			}
		}))));
	}

	@Test
	void converterMapRefusesArrayElementsOfATypeItNames() {
		// HSQLDB names an INT ARRAY column "INTEGER ARRAY" and its elements "INTEGER", so this map names only the elements.
		Database db = typeMappedDatabase("typeMapElements", Map.of("APP.INTEGER", MappedDatum.class));
		db.query("CREATE TABLE lists (numbers INT ARRAY)").execute();
		db.query("INSERT INTO lists (numbers) VALUES (ARRAY[3, 4])").execute();
		String sql = "SELECT numbers FROM lists";
		String refusal = "Configured JDBC type conversions require a typed raw connection for SQL ARRAY elements (INTEGER)";
		// Built-in mapping names the statement, as it does for a refused column.
		for (Class<?> target : List.of(Integer[].class, Object.class, Map.class)) {
			DatabaseException failure = assertThrows(DatabaseException.class, () -> db.query(sql).fetchObject(target));
			assertTrue(failure.getMessage().startsWith("Unable to map JDBC ResultSet row to ") && failure.getMessage().contains(sql),
					failure.getMessage());
			assertEquals(refusal, rootMessage(failure));
		}
		assertEquals(refusal, rootMessage(assertThrows(DatabaseException.class, () -> db.query(sql).fetchObject(row ->
				Optional.of(row.resultSet().getArray(1).getArray())))));
	}

	@Test
	void mappedArraysReadWithoutATypeMapWhenTheDriverCannotReportOne() {
		// No tested driver refuses getTypeMap, so this proxy stands in for one; it also refuses every explicit-map overload.
		var source = new JDBCDataSource() {
			@Override public Connection getConnection() throws SQLException {
				return withoutTypeMaps(Connection.class, super.getConnection());
			}
		};
		source.setUrl("jdbc:hsqldb:mem:noTypeMaps-" + java.util.UUID.randomUUID());
		source.setUser("SA");
		Database db = Database.with(source, DatabaseType.GENERIC).build();
		List<Object> elements = db.transaction(() -> {
			Array numbers = (Array) db.query("VALUES (ARRAY[3, 4])").fetchObject(Object.class).orElseThrow();
			return Optional.of(List.of((Object[]) numbers.getArray()));
		}).orElseThrow();
		assertEquals(List.of(3, 4), elements);
	}

	@SuppressWarnings("unchecked")
	private static <T> T withoutTypeMaps(Class<T> type, T target) {
		return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, (proxy, method, args) -> {
			if (method.getName().equals("getTypeMap") || (args != null && args.length > 0 && args[args.length - 1] instanceof Map))
				throw new java.sql.SQLFeatureNotSupportedException(method.getName() + " with a type map");
			Object result = invoke(target, method, args);
			if (result instanceof Array array) return withoutTypeMaps(Array.class, array);
			Class<?> returned = method.getReturnType();
			if (result != null && returned.isInterface() && returned.getPackageName().equals("java.sql"))
				return withoutTypeMaps((Class<Object>) returned, result);
			return result;
		}));
	}
}
