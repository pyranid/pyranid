/*
 * Copyright 2015-2022 Transmogrify LLC, 2022-2026 Revetware LLC.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.pyranid;

import org.hsqldb.jdbc.JDBCDataSource;
import org.hsqldb.jdbc.JDBCResultSet;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.UUID;
import java.util.function.Function;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Only the end of the result ends a stream: after a failed step, or after the stream closed early, the next step refuses
 * rather than reporting that no rows are left, and a callback that then returns normally fails.
 */
class StreamIterationAfterFailureTests {
	private static final List<DatabaseType> TYPES = List.of(DatabaseType.GENERIC, DatabaseType.POSTGRESQL);
	private static final String STREAMED = "SELECT id FROM t ORDER BY id";

	@Test
	void transactionalParallelStreamSumsAllRowsAndClosesTheCursorOnItsOpeningThread() {
		var fixture = new Fixture(DatabaseType.GENERIC);
		fixture.database.query("INSERT INTO t SELECT * FROM UNNEST(SEQUENCE_ARRAY(6, 8000, 1))").execute();
		var outcome = fixture.database.transactionWithOutcome(() -> {
			int sum = fixture.database.query(STREAMED).fetchStream(Integer.class,
					rows -> rows.parallel().mapToInt(Integer::intValue).sum());
			fixture.database.query("INSERT INTO processed VALUES (:sum)").bind("sum", sum).execute();
		});

		assertEquals(TransactionResult.COMMITTED, outcome.getResult(), () -> outcome.getFailure().toString());
		assertEquals(List.of(32_004_000), fixture.processed());
		assertSame(Thread.currentThread(), fixture.resultOpenedBy);
		assertSame(fixture.resultOpenedBy, fixture.resultClosedBy);
	}

	@Test
	void transactionalCursorCannotSplitOrPrefetchRowsForAnotherThread() {
		var fixture = new Fixture(DatabaseType.GENERIC);
		fixture.database.transaction(() -> {
			fixture.database.query(STREAMED).fetchStream(Integer.class, rows -> {
				assertNull(rows.parallel().spliterator().trySplit());
				assertEquals(0, fixture.nextCalls);
				return null;
			});
		});
	}

	@Test
	void failedFetchRefusesTheNextStepWithThatFailureAsCause() {
		for (var type : TYPES)
			for (boolean transactional : new boolean[]{true, false}) {
				var shape = type + (transactional ? " transaction" : " standalone");
				var fixture = new Fixture(type);
				var driverFailure = new SQLException("fetch failed", "HY000");
				fixture.failNextCall = 3;
				fixture.failure = driverFailure;
				var delivered = new ArrayList<Integer>();
				var caught = new ArrayList<RuntimeException>();
				// A callback that skips database failures and keeps iterating, writing each row it processes.
				Function<Stream<Integer>, Void> callback = stream -> {
					Iterator<Integer> rows = stream.iterator();
					while (true) {
						try {
							if (!rows.hasNext()) break;
							int row = rows.next();
							delivered.add(row);
							if (transactional) fixture.database.query("INSERT INTO processed VALUES (:id)").bind("id", row).execute();
						} catch (DatabaseException failure) {
							caught.add(failure);
							if (caught.size() > 1) fail(shape + ": the same database failure was thrown again");
						}
					}
					return null;
				};
				IllegalStateException escaped;
				if (transactional) {
					var outcome = fixture.database.transactionWithOutcome(() -> {
						fixture.database.query(STREAMED).fetchStream(Integer.class, callback);
					});
					assertEquals(TransactionResult.ROLLED_BACK, outcome.getResult(), shape);
					escaped = assertInstanceOf(IllegalStateException.class, outcome.getFailure().orElseThrow(), shape);
					assertEquals(List.of(), fixture.processed(), shape);
				} else {
					escaped = assertThrows(IllegalStateException.class,
							() -> fixture.database.query(STREAMED).fetchStream(Integer.class, callback), shape);
				}
				assertEquals(List.of(1, 2), delivered, shape);
				assertEquals(1, caught.size(), shape);
				var stepFailure = caught.get(0);
				assertTrue(contains(stepFailure, driverFailure), shape);
				assertEquals("Stream iteration failed and cannot continue", escaped.getMessage(), shape);
				assertSame(stepFailure, escaped.getCause(), shape);
				// The stream ended with the failed step, so the metrics report the step's failure, not the misuse after it.
				assertEquals(List.of(MetricsCollector.StreamTerminalOutcome.ITERATION_FAILURE), fixture.outcomes, shape);
				assertSame(stepFailure, fixture.outcomeFailures.get(0), shape);
			}
	}

	@Test
	void failedMappingRefusesOnceThenReportsNoRowsAndTheCallbackFails() {
		for (var type : TYPES) {
			var fixture = new Fixture(type);
			var mapperFailure = new IllegalArgumentException("bad row");
			RowMapper<Integer> mapper = row -> {
				int id = row.resultSet().getInt("id");
				if (id == 2) throw mapperFailure;
				return Optional.of(id);
			};
			var steps = new ArrayList<Throwable>();
			var escaped = assertThrows(IllegalStateException.class, () -> fixture.database.query(STREAMED).fetchStream(mapper, stream -> {
				Iterator<Integer> rows = stream.iterator();
				assertEquals(1, rows.next());
				steps.add(assertThrows(DatabaseException.class, rows::hasNext, type.name()));
				steps.add(assertThrows(IllegalStateException.class, rows::next, type.name()));
				// The refusal was reported, so every loop can end; the callback still cannot succeed.
				assertFalse(rows.hasNext(), type.name());
				assertThrows(NoSuchElementException.class, rows::next, type.name());
				return "returned";
			}), type.name());
			var failure = steps.get(0);
			assertTrue(contains(failure, mapperFailure), type.name());
			assertEquals("Stream iteration failed and cannot continue", steps.get(1).getMessage(), type.name());
			assertSame(failure, steps.get(1).getCause(), type.name());
			assertEquals("Stream callback returned normally after iterating past a failed step", escaped.getMessage(), type.name());
			assertSame(failure, escaped.getCause(), type.name());
			assertEquals(List.of(MetricsCollector.StreamTerminalOutcome.ITERATION_FAILURE), fixture.outcomes, type.name());
			assertSame(failure, fixture.outcomeFailures.get(0), type.name());
		}
	}

	@Test
	void loopThatCatchesEveryExceptionEndsAndItsCallbackFails() {
		for (var type : TYPES)
			for (boolean transactional : new boolean[]{true, false}) {
				var shape = type + (transactional ? " transaction" : " standalone");
				var fixture = new Fixture(type);
				var driverFailure = new SQLException("fetch failed", "HY000");
				fixture.failNextCall = 3;
				fixture.failure = driverFailure;
				var delivered = new ArrayList<Integer>();
				var caught = new ArrayList<RuntimeException>();
				Function<Stream<Integer>, String> callback = stream -> {
					Iterator<Integer> rows = stream.iterator();
					while (true) {
						try {
							if (!rows.hasNext()) break;
							int row = rows.next();
							delivered.add(row);
							if (transactional) fixture.database.query("INSERT INTO processed VALUES (:id)").bind("id", row).execute();
						} catch (RuntimeException failure) {
							caught.add(failure);
							if (caught.size() > 2) fail(shape + ": the loop did not end");
						}
					}
					return "returned";
				};
				IllegalStateException escaped;
				if (transactional) {
					var outcome = fixture.database.transactionWithOutcome(() -> {
						fixture.database.query(STREAMED).fetchStream(Integer.class, callback);
					});
					assertEquals(TransactionResult.ROLLED_BACK, outcome.getResult(), shape);
					escaped = assertInstanceOf(IllegalStateException.class, outcome.getFailure().orElseThrow(), shape);
					assertEquals(List.of(), fixture.processed(), shape);
				} else {
					escaped = assertThrows(IllegalStateException.class,
							() -> fixture.database.query(STREAMED).fetchStream(Integer.class, callback), shape);
				}
				assertEquals(List.of(1, 2), delivered, shape);
				assertEquals(2, caught.size(), shape);
				var stepFailure = assertInstanceOf(DatabaseException.class, caught.get(0), shape);
				assertTrue(contains(stepFailure, driverFailure), shape);
				assertSame(stepFailure, assertInstanceOf(IllegalStateException.class, caught.get(1), shape).getCause(), shape);
				assertEquals("Stream callback returned normally after iterating past a failed step", escaped.getMessage(), shape);
				assertSame(stepFailure, escaped.getCause(), shape);
				assertEquals(List.of(MetricsCollector.StreamTerminalOutcome.ITERATION_FAILURE), fixture.outcomes, shape);
				assertSame(stepFailure, fixture.outcomeFailures.get(0), shape);
			}
	}

	@Test
	void callbackThatStopsIteratingAfterTheFailureMayReturnNormally() {
		for (var type : TYPES)
			for (boolean transactional : new boolean[]{true, false}) {
				// A PostgreSQL transaction on HSQLDB fails Pyranid's pre-commit validation for reasons unrelated to streams.
				if (transactional && type == DatabaseType.POSTGRESQL) continue;
				var shape = type + (transactional ? " transaction" : " standalone");
				var fixture = new Fixture(type);
				fixture.failNextCall = 3;
				fixture.failure = new SQLException("fetch failed", "HY000");
				Function<Stream<Integer>, String> callback = stream -> {
					try {
						stream.forEach(row -> {
							if (transactional) fixture.database.query("INSERT INTO processed VALUES (:id)").bind("id", row).execute();
						});
						return "complete";
					} catch (DatabaseException failure) {
						return "stopped";
					}
				};
				if (transactional) {
					var outcome = fixture.database.transactionWithOutcome(() -> {
						assertEquals("stopped", fixture.database.query(STREAMED).fetchStream(Integer.class, callback), shape);
					});
					assertEquals(TransactionResult.COMMITTED, outcome.getResult(), shape);
					assertEquals(List.of(1, 2), fixture.processed(), shape);
				} else {
					assertEquals("stopped", fixture.database.query(STREAMED).fetchStream(Integer.class, callback), shape);
				}
				assertEquals(List.of(MetricsCollector.StreamTerminalOutcome.ITERATION_FAILURE), fixture.outcomes, shape);
			}
	}

	@Test
	void streamClosedBeforeItsLastRowRefusesIteration() {
		for (var type : TYPES) {
			var fixture = new Fixture(type);
			var escaped = assertThrows(IllegalStateException.class, () -> fixture.database.query(STREAMED).fetchStream(Integer.class, stream -> {
				Iterator<Integer> rows = stream.iterator();
				assertEquals(1, rows.next());
				stream.close();
				assertEquals("Stream is closed", assertThrows(IllegalStateException.class, rows::hasNext, type.name()).getMessage());
				assertThrows(NoSuchElementException.class, rows::next, type.name());
				return null;
			}), type.name());
			assertEquals("Stream callback returned normally after iterating a closed stream", escaped.getMessage(), type.name());
			assertNull(escaped.getCause(), type.name());
			assertEquals(List.of(MetricsCollector.StreamTerminalOutcome.CALLBACK_FAILURE), fixture.outcomes, type.name());
		}
	}

	@Test
	void iteratorCanDeliverAPrefetchedRowAfterCloseUntilItNeedsToAdvanceTheCursor() {
		for (boolean advanceAgain : new boolean[]{false, true}) {
			var fixture = new Fixture(DatabaseType.GENERIC);
			var outcome = fixture.database.transactionWithOutcome(() -> {
				fixture.database.query(STREAMED).fetchStream(Integer.class, stream -> {
					Iterator<Integer> rows = stream.iterator();
					assertTrue(rows.hasNext());
					stream.close();
					assertNotNull(fixture.resultClosedBy);
					assertTrue(rows.hasNext());
					int row = rows.next();
					assertEquals(1, row);
					assertEquals(1, fixture.nextCalls);
					fixture.database.query("INSERT INTO processed VALUES (:id)").bind("id", row).execute();
					if (advanceAgain)
						assertEquals("Stream is closed", assertThrows(IllegalStateException.class, rows::hasNext).getMessage());
					return null;
				});
			});
			if (advanceAgain) {
				assertEquals(TransactionResult.ROLLED_BACK, outcome.getResult());
				var failure = assertInstanceOf(IllegalStateException.class, outcome.getFailure().orElseThrow());
				assertEquals("Stream callback returned normally after iterating a closed stream", failure.getMessage());
				assertEquals(List.of(), fixture.processed());
			} else {
				assertEquals(TransactionResult.COMMITTED, outcome.getResult());
				assertEquals(List.of(1), fixture.processed());
			}
		}
	}

	@Test
	void callbackThatClosesTheStreamAndLeavesTheLoopReturnsNormally() {
		for (var type : TYPES) {
			var fixture = new Fixture(type);
			var first = fixture.database.query(STREAMED).fetchStream(Integer.class, stream -> {
				Iterator<Integer> rows = stream.iterator();
				int row = rows.next();
				stream.close();
				return row;
			});
			assertEquals(1, first, type.name());
			assertEquals(List.of(MetricsCollector.StreamTerminalOutcome.EARLY_CLOSE), fixture.outcomes, type.name());
		}
	}

	@Test
	void iteratorThatEscapesTheCallbackRefusesIterationUnlessItWasExhausted() {
		for (var type : TYPES) {
			var fixture = new Fixture(type);
			Iterator<Integer> partial = fixture.database.query(STREAMED).fetchStream(Integer.class, stream -> {
				Iterator<Integer> rows = stream.iterator();
				rows.next();
				return rows;
			});
			assertEquals("Stream is closed", assertThrows(IllegalStateException.class, partial::hasNext, type.name()).getMessage());
			assertFalse(partial.hasNext(), type.name());
			assertThrows(NoSuchElementException.class, partial::next, type.name());
			Iterator<Integer> exhausted = fixture.database.query(STREAMED).fetchStream(Integer.class, stream -> {
				Iterator<Integer> rows = stream.iterator();
				while (rows.hasNext()) rows.next();
				return rows;
			});
			assertFalse(exhausted.hasNext(), type.name());
		}
	}

	@Test
	void exhaustedStreamKeepsAnsweringFalse() {
		for (var type : TYPES) {
			var fixture = new Fixture(type);
			fixture.database.query(STREAMED).fetchStream(Integer.class, stream -> {
				Iterator<Integer> rows = stream.iterator();
				var all = new ArrayList<Integer>();
				while (rows.hasNext()) all.add(rows.next());
				assertEquals(List.of(1, 2, 3, 4, 5), all, type.name());
				assertFalse(rows.hasNext(), type.name());
				assertFalse(rows.hasNext(), type.name());
				assertThrows(NoSuchElementException.class, rows::next, type.name());
				return null;
			});
			assertEquals(List.of(MetricsCollector.StreamTerminalOutcome.COMPLETED_NORMALLY), fixture.outcomes, type.name());
		}
	}

	@Test
	void failureClosingTheExhaustedCursorAlsoEndsIteration() {
		for (var type : TYPES) {
			var fixture = new Fixture(type);
			var closeFailure = new SQLException("close failed", "HY000");
			fixture.failResultClose = closeFailure;
			var thrown = new ArrayList<RuntimeException>();
			var escaped = assertThrows(IllegalStateException.class, () -> fixture.database.query(STREAMED).fetchStream(Integer.class, stream -> {
				Iterator<Integer> rows = stream.iterator();
				while (true) {
					try {
						if (!rows.hasNext()) break;
						rows.next();
					} catch (DatabaseException failure) {
						thrown.add(failure);
						if (thrown.size() > 1) fail(type + ": the same cleanup failure was thrown again");
					}
				}
				return null;
			}), type.name());
			assertEquals(1, thrown.size(), type.name());
			assertTrue(contains(thrown.get(0), closeFailure), type.name());
			assertSame(thrown.get(0), escaped.getCause(), type.name());
		}
	}

	@Test
	void streamClosedAfterItsLastRowButBeforeTheEndWasReportedRefusesIteration() {
		for (var type : TYPES) {
			var fixture = new Fixture(type);
			var escaped = assertThrows(IllegalStateException.class, () -> fixture.database.query(STREAMED).fetchStream(Integer.class, stream -> {
				Iterator<Integer> rows = stream.iterator();
				for (int id = 1; id <= 5; id++) assertEquals(id, rows.next(), type.name());
				// The cursor learns that row 5 was the last only from the next ResultSet.next(), which never ran.
				stream.close();
				assertEquals("Stream is closed", assertThrows(IllegalStateException.class, rows::hasNext, type.name()).getMessage());
				return null;
			}), type.name());
			assertEquals("Stream callback returned normally after iterating a closed stream", escaped.getMessage(), type.name());
			assertEquals(List.of(MetricsCollector.StreamTerminalOutcome.CALLBACK_FAILURE), fixture.outcomes, type.name());
		}
	}

	@Test
	void undeclaredCheckedFailureFromAMapperOrTheDriverEndsTheStream() {
		for (var type : TYPES)
			for (boolean fromMapper : new boolean[]{true, false}) {
				var shape = type + (fromMapper ? " mapper" : " driver");
				var fixture = new Fixture(type);
				var checked = new IOException("checked failure");
				RowMapper<Integer> mapper = row -> {
					int id = row.resultSet().getInt("id");
					if (fromMapper && id == 2) throw Fixture.<RuntimeException>sneaky(checked);
					return Optional.of(id);
				};
				if (!fromMapper) {
					fixture.sneakyNextCall = 3;
					fixture.sneakyNextFailure = checked;
				}
				var delivered = new ArrayList<Integer>();
				var caught = new ArrayList<RuntimeException>();
				var outcome = fixture.database.transactionWithOutcome(() -> {
					fixture.database.query(STREAMED).fetchStream(mapper, stream -> {
						Iterator<Integer> rows = stream.iterator();
						while (true) {
							try {
								if (!rows.hasNext()) break;
								int row = rows.next();
								delivered.add(row);
								fixture.database.query("INSERT INTO processed VALUES (:id)").bind("id", row).execute();
							} catch (DatabaseException failure) {
								caught.add(failure);
								if (caught.size() > 1) fail(shape + ": the same failure was thrown again");
							}
						}
						return null;
					});
				});
				assertEquals(TransactionResult.ROLLED_BACK, outcome.getResult(), shape);
				var escaped = assertInstanceOf(IllegalStateException.class, outcome.getFailure().orElseThrow(), shape);
				assertEquals(fromMapper ? List.of(1) : List.of(1, 2), delivered, shape);
				assertEquals(List.of(), fixture.processed(), shape);
				assertEquals(1, caught.size(), shape);
				assertTrue(contains(caught.get(0), checked), shape);
				assertSame(caught.get(0), escaped.getCause(), shape);
				assertEquals(List.of(MetricsCollector.StreamTerminalOutcome.ITERATION_FAILURE), fixture.outcomes, shape);
				assertSame(caught.get(0), fixture.outcomeFailures.get(0), shape);
			}
	}

	@Test
	void undeclaredCheckedFailureClosesTheStreamAtOnceLikeAnyOtherFailure() {
		for (var type : TYPES)
			for (boolean fromMapper : new boolean[]{true, false})
				for (boolean closeFails : new boolean[]{false, true}) {
					var shape = type + (fromMapper ? " mapper" : " driver") + (closeFails ? ", close fails" : "");
					var fixture = new Fixture(type);
					var checked = new IOException("checked failure");
					var closeFailure = new SQLException("close failed", "HY000");
					RowMapper<Integer> mapper = row -> {
						int id = row.resultSet().getInt("id");
						if (fromMapper && id == 2) throw Fixture.<RuntimeException>sneaky(checked);
						return Optional.of(id);
					};
					if (!fromMapper) {
						fixture.sneakyNextCall = 3;
						fixture.sneakyNextFailure = checked;
					}
					if (closeFails) fixture.failResultClose = closeFailure;
					var caught = new ArrayList<DatabaseException>();
					var closedWhenCaught = new ArrayList<Boolean>();
					var suspects = new ArrayList<Throwable>();
					fixture.database.transaction(() -> {
						fixture.database.query(STREAMED).fetchStream(mapper, stream -> {
							Iterator<Integer> rows = stream.iterator();
							try {
								while (rows.hasNext()) rows.next();
							} catch (DatabaseException failure) {
								// The callback stops here, which it may do; the stream must already be closed.
								caught.add(failure);
								closedWhenCaught.add(fixture.resultClosedBy != null);
								suspects.add(firstSuspectFailure(fixture.database));
							}
							return null;
						});
						// A PostgreSQL transaction on HSQLDB fails Pyranid's pre-commit validation once a failure is recorded.
						if (type == DatabaseType.POSTGRESQL) fixture.database.currentTransaction().orElseThrow().setRollbackOnly(true);
					});
					assertEquals(1, caught.size(), shape);
					var failure = caught.get(0);
					assertTrue(contains(failure, checked), shape);
					assertEquals(List.of(true), closedWhenCaught, shape + ": the stream stayed open after the failure");
					assertSame(failure, suspects.get(0), shape + ": the failure was not recorded on the transaction");
					if (fromMapper)
						assertTrue(failure.getMessage().startsWith("Unable to project JDBC ResultSet row"), shape + ": " + failure.getMessage());
					else
						assertTrue(failure.getMessage().startsWith("checked failure"), shape + ": " + failure.getMessage());
					if (closeFails)
						assertTrue(Arrays.stream(failure.getSuppressed()).anyMatch(suppressed -> contains(suppressed, closeFailure)),
								shape + ": the close failure is not suppressed beneath the step's failure");
				}
	}

	private static Throwable firstSuspectFailure(Database database) {
		try {
			Field field = Transaction.class.getDeclaredField("firstSuspectFailure");
			field.setAccessible(true);
			return (Throwable) field.get(database.currentTransaction().orElseThrow());
		} catch (ReflectiveOperationException e) {
			throw new AssertionError(e);
		}
	}

	private static boolean contains(Throwable root, Throwable value) {
		for (Throwable current = root; current != null; current = current.getCause())
			if (current == value) return true;
		return false;
	}

	private static final class Fixture {
		private final Database database;
		private final List<MetricsCollector.StreamTerminalOutcome> outcomes = new ArrayList<>();
		private final List<Throwable> outcomeFailures = new ArrayList<>();
		private int failNextCall;
		private int nextCalls;
		private SQLException failure;
		private SQLException failResultClose;
		private Thread resultOpenedBy;
		private Thread resultClosedBy;
		private int sneakyNextCall;
		private Exception sneakyNextFailure;

		private Fixture(DatabaseType type) {
			JDBCDataSource nativeSource = new JDBCDataSource();
			nativeSource.setUrl("jdbc:hsqldb:mem:stream_iteration_" + UUID.randomUUID());
			nativeSource.setUser("sa");
			nativeSource.setPassword("");
			DataSource source = proxy(DataSource.class, (method, args) -> {
				Object result = invoke(nativeSource, method, args);
				return result instanceof Connection connection ? wrapConnection(connection) : result;
			});
			this.database = Database.with(source, type).metricsCollector(new MetricsCollector() {
				@Override
				public void didCloseStream(StatementContext<?> ctx, StreamTerminalOutcome outcome, Long rowsConsumed, Duration streamDuration, Throwable throwable) {
					outcomes.add(outcome);
					outcomeFailures.add(throwable);
				}
			}).build();
			this.database.query("CREATE TABLE t (id INTEGER PRIMARY KEY)").execute();
			this.database.query("CREATE TABLE processed (id INTEGER PRIMARY KEY)").execute();
			for (int id = 1; id <= 5; id++) this.database.query("INSERT INTO t VALUES (:id)").bind("id", id).execute();
		}

		private List<Integer> processed() {
			return this.database.query("SELECT id FROM processed ORDER BY id").fetchList(Integer.class);
		}

		// Only the streamed query's rows are faulted, so the setup and the check of what was written read normally.
		private Connection wrapConnection(Connection connection) {
			return proxy(Connection.class, (method, args) -> {
				Object result = invoke(connection, method, args);
				return result instanceof PreparedStatement statement && method.getName().equals("prepareStatement")
						&& STREAMED.equals(args[0]) ? wrapStatement(statement) : result;
			});
		}

		private PreparedStatement wrapStatement(PreparedStatement statement) {
			return proxy(PreparedStatement.class, (method, args) -> {
				Object result = invoke(statement, method, args);
				if (result instanceof ResultSet) this.resultOpenedBy = Thread.currentThread();
				if (result instanceof JDBCResultSet rows && this.sneakyNextFailure != null) return sneakyRows(rows);
				return result instanceof ResultSet rows ? wrapRows(rows) : result;
			});
		}

		// A proxy would wrap an undeclared checked exception in UndeclaredThrowableException, so a driver that breaks
		// ResultSet.next()'s declaration is modeled by a subclass over the same HSQLDB result.
		private ResultSet sneakyRows(JDBCResultSet rows) {
			return new JDBCResultSet(null, rows.result, rows.result.metaData) {
				@Override
				public boolean next() throws SQLException {
					if (++nextCalls == sneakyNextCall) throw Fixture.<RuntimeException>sneaky(sneakyNextFailure);
					return super.next();
				}

				@Override
				public void close() throws SQLException {
					resultClosedBy = Thread.currentThread();
					SQLException closeFailure = failResultClose;
					failResultClose = null;
					super.close();
					if (closeFailure != null) throw closeFailure;
				}
			};
		}

		@SuppressWarnings("unchecked")
		private static <E extends Throwable> E sneaky(Throwable failure) throws E {
			throw (E) failure;
		}

		private ResultSet wrapRows(ResultSet rows) {
			return proxy(ResultSet.class, (method, args) -> {
				if (method.getName().equals("next") && ++this.nextCalls == this.failNextCall) throw this.failure;
				if (method.getName().equals("close")) this.resultClosedBy = Thread.currentThread();
				if (method.getName().equals("close") && this.failResultClose != null) {
					SQLException closeFailure = this.failResultClose;
					this.failResultClose = null;
					rows.close();
					throw closeFailure;
				}
				return invoke(rows, method, args);
			});
		}
	}

	private interface Call {
		Object run(Method method, Object[] args) throws Throwable;
	}

	private static <T> T proxy(Class<T> type, Call call) {
		return type.cast(Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, (proxy, method, args) -> call.run(method, args)));
	}

	private static Object invoke(Object target, Method method, Object[] args) throws Throwable {
		try {
			return method.invoke(target, args);
		} catch (InvocationTargetException failure) {
			throw failure.getCause();
		}
	}
}
