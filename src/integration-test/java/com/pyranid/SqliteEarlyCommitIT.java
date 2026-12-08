/*
 * Copyright 2026 Revetware LLC.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at https://www.apache.org/licenses/LICENSE-2.0
 */
package com.pyranid;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.sqlite.SQLiteConnection;
import org.sqlite.SQLiteDataSource;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/** A commit that ends a managed SQLite transaction before completion. */
class SqliteEarlyCommitIT {
	private static final String COMMITTED_EARLY = "SQLite committed the transaction before completion";
	private static final String UNOBSERVED = "Cannot establish that no work committed on the SQLite transaction connection";
	private static final RetryPolicy RETRY_ANY_FAILURE = RetryPolicy.ofMaxAttempts(3, RetryPolicy.Backoff.fixed(Duration.ZERO),
			failure -> true);

	@Test
	void unguardedCommitAndBeginBeforeAFailureIsInDoubt(@TempDir Path directory) {
		var database = database(directory, false);
		var outcome = database.transactionWithOutcome(() -> {
			database.query("INSERT INTO entries VALUES (2)").execute();
			commitAndBegin(database, SQLiteConnection.class);
			throw new IllegalStateException("failed after the callback");
		});
		assertEquals(TransactionResult.IN_DOUBT, outcome.getResult());
		// Nothing refused a step, so the completion rollback reports the commit.
		var failure = outcome.getFailure().orElseThrow();
		assertEquals("failed after the callback", failure.getMessage());
		assertEquals(List.of(COMMITTED_EARLY), List.of(failure.getSuppressed()).stream().map(Throwable::getMessage).toList());
		assertEquals(List.of(1, 2), ids(database));
	}

	@Test
	void unguardedCommitAndBeginBeforeRollbackOnlyIsInDoubt(@TempDir Path directory) {
		var database = database(directory, false);
		var outcome = database.transactionWithOutcome(() -> {
			database.query("INSERT INTO entries VALUES (2)").execute();
			commitAndBegin(database, SQLiteConnection.class);
			database.currentTransaction().orElseThrow().setRollbackOnly(true);
		});
		assertEquals(TransactionResult.IN_DOUBT, outcome.getResult());
		assertEquals(COMMITTED_EARLY, outcome.getFailure().orElseThrow().getMessage());
		assertEquals(List.of(1, 2), ids(database));
	}

	@Test
	void managedStepAfterAnObservedCommitIsRefused(@TempDir Path directory) {
		var database = database(directory, false);
		var refused = new ArrayList<RuntimeException>();
		var outcome = database.transactionWithOutcome(() -> {
			database.query("INSERT INTO entries VALUES (2)").execute();
			commitAndBegin(database, SQLiteConnection.class);
			refused.add(assertThrows(DatabaseException.class, () -> database.query("INSERT INTO entries VALUES (3)").execute()));
			throw refused.get(0);
		});
		assertEquals(TransactionResult.IN_DOUBT, outcome.getResult());
		assertEquals(COMMITTED_EARLY, refused.get(0).getMessage());
		assertSame(refused.get(0), outcome.getFailure().orElseThrow());
		assertEquals(List.of(1, 2), ids(database));
	}

	@Test
	void retryDoesNotReplayAnAttemptWhoseWorkCommittedEarly(@TempDir Path directory) {
		var database = database(directory, false);
		database.query("CREATE TABLE counter (n INTEGER NOT NULL)").execute();
		database.query("INSERT INTO counter VALUES (0)").execute();
		var attempts = new AtomicInteger();
		var failure = assertThrows(RuntimeException.class, () -> database.transactionWithRetry(RETRY_ANY_FAILURE, () -> {
			database.query("UPDATE counter SET n = n + 1").execute();
			if (attempts.incrementAndGet() == 1) {
				commitAndBegin(database, SQLiteConnection.class);
				throw new DatabaseException("retryable application failure");
			}
		}));
		assertEquals("retryable application failure", failure.getMessage());
		assertEquals(1, attempts.get());
		assertEquals(1, database.query("SELECT n FROM counter").fetchObject(Integer.class).orElseThrow());
	}

	@Test
	void normalReturnAfterAnObservedCommitIsRefusedAndRollsBackTheRest(@TempDir Path directory) {
		var database = database(directory, false);
		var outcome = database.transactionWithOutcome(() -> {
			database.query("INSERT INTO entries VALUES (2)").execute();
			database.useRawConnection(SQLiteConnection.class, connection -> {
				try (var statement = connection.createStatement()) {
					statement.execute("COMMIT");
					statement.execute("BEGIN");
					statement.execute("INSERT INTO entries VALUES (3)");
				}
				return Optional.empty();
			});
		});
		assertEquals(TransactionResult.IN_DOUBT, outcome.getResult());
		var refusal = (DatabaseException) outcome.getFailure().orElseThrow();
		assertEquals(COMMITTED_EARLY, refusal.getMessage());
		assertTrue(refusal.isTransactionOutcomeIndeterminate());
		assertEquals(0, refusal.getSuppressed().length, () -> List.of(refusal.getSuppressed()).toString());
		assertEquals(List.of(1, 2), ids(database));
	}

	@Test
	void oneRefusalReportsTheCommitEverywhere(@TempDir Path directory) {
		// The managed COMMIT leaves no transaction, so the completion rollback fails. That failure joins the one refusal.
		var database = database(directory, false);
		var refusals = new ArrayList<RuntimeException>();
		var outcome = database.transactionWithOutcome(() -> {
			database.query("INSERT INTO entries VALUES (2)").execute();
			database.query("COMMIT").execute();
			var transaction = database.currentTransaction().orElseThrow();
			refusals.add(assertThrows(DatabaseException.class, () -> database.query("SELECT 1").fetchObject(Integer.class)));
			refusals.add(assertThrows(DatabaseException.class, transaction::createSavepoint));
			refusals.add(assertThrows(DatabaseException.class, () -> database.useRawConnection(connection -> {
				try (var statement = connection.createStatement()) {
					statement.execute("BEGIN");
				}
				return Optional.empty();
			})));
			transaction.setRollbackOnly(true);
		});
		assertEquals(TransactionResult.IN_DOUBT, outcome.getResult());
		var refusal = outcome.getFailure().orElseThrow();
		assertEquals(COMMITTED_EARLY, refusal.getMessage());
		for (var each : refusals) assertSame(refusal, each);
		var suppressed = List.of(refusal.getSuppressed());
		assertEquals(List.of("Unable to roll back transaction"), suppressed.stream().map(Throwable::getMessage).toList());
		assertTrue(suppressed.get(0).getCause().getMessage().contains("no transaction is active"), suppressed.get(0).getCause().getMessage());
		assertEquals(List.of(1, 2), ids(database));
	}

	@Test
	void guardedRawConnectionRefusesItsNextStatementAfterACommit(@TempDir Path directory) {
		int shapes = 0;
		for (var next : List.of("BEGIN", "INSERT INTO entries VALUES (3)", "SELECT 1")) {
			var database = database(directory.resolve("shape" + shapes++), false);
			var refused = new ArrayList<RuntimeException>();
			var outcome = database.transactionWithOutcome(() -> {
				database.query("INSERT INTO entries VALUES (2)").execute();
				database.useRawConnection(connection -> {
					try (var statement = connection.createStatement()) {
						statement.execute("COMMIT");
						refused.add(assertThrows(DatabaseException.class, () -> statement.execute(next)));
					}
					return Optional.empty();
				});
			});
			assertEquals(TransactionResult.IN_DOUBT, outcome.getResult(), next);
			assertEquals(COMMITTED_EARLY, refused.get(0).getMessage(), next);
			assertSame(refused.get(0), outcome.getFailure().orElseThrow(), next);
			assertEquals(List.of(1, 2), ids(database), next);
		}
	}

	@Test
	void managedCommitTextEndsTheTransaction(@TempDir Path directory) {
		int shapes = 0;
		for (var next : List.of("BEGIN", "savepoint", "withSavepoint", "SELECT")) {
			var database = database(directory.resolve("shape" + shapes++), false);
			var refused = new ArrayList<RuntimeException>();
			var outcome = database.transactionWithOutcome(() -> {
				database.query("INSERT INTO entries VALUES (2)").execute();
				database.query("COMMIT").execute();
				var transaction = database.currentTransaction().orElseThrow();
				refused.add(assertThrows(DatabaseException.class, () -> {
					switch (next) {
						case "BEGIN" -> database.query("BEGIN").execute();
						case "savepoint" -> transaction.createSavepoint();
						case "withSavepoint" -> transaction.withSavepoint(() -> {});
						default -> database.query("SELECT 1").fetchObject(Integer.class);
					}
				}));
			});
			assertEquals(TransactionResult.IN_DOUBT, outcome.getResult(), next);
			assertEquals(COMMITTED_EARLY, refused.get(0).getMessage(), next);
			assertSame(refused.get(0), outcome.getFailure().orElseThrow(), next);
			assertEquals(List.of(1, 2), ids(database), next);
		}
	}

	@Test
	void withoutTheListenerUnguardedJdbcLeavesARollbackInDoubt(@TempDir Path directory) {
		int shapes = 0;
		for (boolean commits : List.of(true, false)) {
			for (boolean rollbackOnly : List.of(false, true)) {
				var shape = (commits ? "commit and begin" : "read") + (rollbackOnly ? ", rollback-only" : ", escaped");
				var database = database(directory.resolve("shape" + shapes++), true);
				var outcome = database.transactionWithOutcome(() -> {
					database.query("INSERT INTO entries VALUES (2)").execute();
					if (commits) {
						commitAndBegin(database, WrappedConnection.class);
					} else {
						database.useRawConnection(WrappedConnection.class, connection -> {
							try (var statement = connection.createStatement()) {
								statement.executeQuery("SELECT 1").close();
							}
							return Optional.empty();
						});
					}
					if (!rollbackOnly) throw new IllegalStateException("failed after the callback");
					database.currentTransaction().orElseThrow().setRollbackOnly(true);
				});
				assertEquals(TransactionResult.IN_DOUBT, outcome.getResult(), shape);
				// The completion rollback succeeds and then says why that shows nothing.
				var failure = outcome.getFailure().orElseThrow();
				if (rollbackOnly) {
					assertEquals(UNOBSERVED, failure.getMessage(), shape);
				} else {
					assertEquals("failed after the callback", failure.getMessage(), shape);
					assertEquals(List.of(UNOBSERVED), List.of(failure.getSuppressed()).stream().map(Throwable::getMessage).toList(), shape);
				}
				assertEquals(commits ? List.of(1, 2) : List.of(1), ids(database), shape);
			}
		}
	}

	@Test
	void withoutTheListenerManagedAndGuardedWorkStillRollsBack(@TempDir Path directory) {
		// Only an unguarded handle can commit unseen. Without one, a successful rollback still shows that nothing committed.
		var database = database(directory, true);
		var attempts = new AtomicInteger();
		var result = database.transactionWithRetry(RETRY_ANY_FAILURE, () -> {
			database.query("INSERT INTO entries VALUES (2)").execute();
			database.useRawConnection(connection -> {
				try (var statement = connection.createStatement()) {
					statement.execute("INSERT INTO entries VALUES (3)");
				}
				return Optional.empty();
			});
			if (attempts.incrementAndGet() == 1) throw new DatabaseException("retryable application failure");
		});
		assertEquals(2, result.getAttemptCount());
		assertEquals(TransactionResult.COMMITTED, result.getCompletion().getResult());
		assertEquals(List.of(1, 2, 3), ids(database));
	}

	@Test
	void withoutTheListenerOwnCommitSettlesTheOutcome(@TempDir Path directory) {
		// Pyranid's own commit ends the transaction either way, so the connection is restored and kept, not discarded.
		var calls = new ArrayList<String>();
		var database = database(directory, true, calls);
		calls.clear();
		var outcome = database.transactionWithOutcome(() -> {
			database.query("INSERT INTO entries VALUES (2)").execute();
			database.useRawConnection(WrappedConnection.class, connection -> {
				try (var statement = connection.createStatement()) {
					statement.executeQuery("SELECT 1").close();
				}
				return Optional.empty();
			});
		});
		assertEquals(TransactionResult.COMMITTED, outcome.getResult());
		assertTrue(outcome.getFailure().isEmpty());
		assertFalse(calls.contains("abort"), calls::toString);
		assertEquals(List.of("commit", "setAutoCommit", "close"), calls.subList(calls.indexOf("commit"), calls.size()));
		assertEquals(List.of(1, 2), ids(database));
	}

	@Test
	void commitAfterTheTransactionEndedIsReported(@TempDir Path directory) {
		// A read-only COMMIT ends the transaction without the commit hook, and a check finds it gone. A write that then
		// autocommits is reported as a commit, by every later step and by the completion, and the completion still rolls back
		// what began after it, even where a pool would commit a transaction left open.
		int shapes = 0;
		for (boolean rollbackOnly : List.of(false, true)) {
			forEachSource(directory.resolve("shape" + shapes++), (source, database) -> {
				var shape = source + (rollbackOnly ? ", rollback-only" : ", escaped");
				var refusals = new ArrayList<RuntimeException>();
				var outcome = database.transactionWithOutcome(() -> {
					database.useRawConnection(SQLiteConnection.class, connection -> {
						try (var statement = connection.createStatement()) {
							statement.execute("COMMIT");
							var ended = assertThrows(DatabaseException.class, () -> database.query("SELECT 1").fetchObject(Integer.class));
							assertEquals("SQLite ended the transaction before completion", ended.getMessage(), shape);
							statement.execute("INSERT INTO entries VALUES (2)");
							statement.execute("BEGIN");
							statement.execute("INSERT INTO entries VALUES (3)");
						}
						return Optional.empty();
					});
					refusals.add(assertThrows(DatabaseException.class, () -> database.query("SELECT 1").fetchObject(Integer.class)));
					if (!rollbackOnly) throw new IllegalStateException("failed after the callback");
					database.currentTransaction().orElseThrow().setRollbackOnly(true);
				});
				assertEquals(TransactionResult.IN_DOUBT, outcome.getResult(), shape);
				var refusal = refusals.get(0);
				assertEquals(COMMITTED_EARLY, refusal.getMessage(), shape);
				var failure = outcome.getFailure().orElseThrow();
				if (rollbackOnly) assertSame(refusal, failure, shape);
				else assertEquals(List.of(refusal), List.of(failure.getSuppressed()), shape);
				assertEquals(List.of(1, 2), ids(database), shape);
			});
		}
	}

	@Test
	void rollbackAfterACommitDoesNotHideTheCommit(@TempDir Path directory) {
		// The completion still rolls back, which discards what the callback began after its rollback, even where a pool would
		// commit a transaction left open.
		int shapes = 0;
		for (boolean rollbackOnly : List.of(false, true)) {
			forEachSource(directory.resolve("shape" + shapes++), (source, database) -> {
				var shape = source + (rollbackOnly ? ", rollback-only" : ", escaped");
				var refusals = new ArrayList<RuntimeException>();
				var outcome = database.transactionWithOutcome(() -> {
					database.query("INSERT INTO entries VALUES (2)").execute();
					database.useRawConnection(SQLiteConnection.class, connection -> {
						try (var statement = connection.createStatement()) {
							statement.execute("COMMIT");
							statement.execute("BEGIN");
							statement.execute("INSERT INTO entries VALUES (3)");
							statement.execute("ROLLBACK");
							statement.execute("BEGIN");
							statement.execute("INSERT INTO entries VALUES (4)");
						}
						return Optional.empty();
					});
					refusals.add(assertThrows(DatabaseException.class, () -> database.query("SELECT 1").fetchObject(Integer.class)));
					if (!rollbackOnly) throw new IllegalStateException("failed after the callback");
					database.currentTransaction().orElseThrow().setRollbackOnly(true);
				});
				assertEquals(TransactionResult.IN_DOUBT, outcome.getResult(), shape);
				var refusal = refusals.get(0);
				assertEquals(COMMITTED_EARLY, refusal.getMessage(), shape);
				var failure = outcome.getFailure().orElseThrow();
				if (rollbackOnly) assertSame(refusal, failure, shape);
				else assertEquals(List.of(refusal), List.of(failure.getSuppressed()), shape);
				assertEquals(List.of(1, 2), ids(database), shape);
			});
		}
	}

	@Test
	void commitInsideASavepointIsReportedOnce(@TempDir Path directory) {
		// The savepoint rollback, the release and the completion each report the commit. They share one refusal, so the
		// failure carries it once.
		var database = database(directory, false);
		var outcome = database.transactionWithOutcome(() -> {
			database.query("INSERT INTO entries VALUES (2)").execute();
			database.currentTransaction().orElseThrow().withSavepoint(() -> {
				commitAndBegin(database, SQLiteConnection.class);
				throw new IllegalStateException("failed inside the savepoint");
			});
		});
		assertEquals(TransactionResult.IN_DOUBT, outcome.getResult());
		var failure = outcome.getFailure().orElseThrow();
		assertEquals("failed inside the savepoint", failure.getMessage());
		assertEquals(List.of(COMMITTED_EARLY), List.of(failure.getSuppressed()).stream().map(Throwable::getMessage).toList());
		assertEquals(List.of(1, 2), ids(database));
	}

	@Test
	void refusedUnwrapIsNotUnguardedJdbc(@TempDir Path directory) {
		// Without the listener, an unguarded handle leaves a rollback in doubt. A refused unwrap hands out no handle, so the
		// attempt still rolls back and is retried.
		var database = database(directory, true);
		var attempts = new AtomicInteger();
		var result = database.transactionWithRetry(RETRY_ANY_FAILURE, () -> {
			database.query("INSERT INTO entries VALUES (2)").execute();
			var transaction = database.currentTransaction().orElseThrow();
			var refused = assertThrows(DatabaseException.class, () -> transaction.withSavepoint(() -> {
				database.useRawConnection(SQLiteConnection.class, connection -> {
					throw new AssertionError("the callback received a handle");
				});
			}));
			assertTrue(String.valueOf(refused.getCause()).contains("Driver connection hidden"), refused::toString);
			if (attempts.incrementAndGet() == 1) throw new DatabaseException("retryable application failure");
		});
		assertEquals(2, result.getAttemptCount());
		assertEquals(TransactionResult.COMMITTED, result.getCompletion().getResult());
		assertEquals(List.of(1, 2), ids(database));
	}

	@Test
	void withTheListenerUnguardedJdbcWithoutACommitStillRollsBack(@TempDir Path directory) {
		var database = database(directory, false);
		var attempts = new AtomicInteger();
		var result = database.transactionWithRetry(RETRY_ANY_FAILURE, () -> {
			database.query("INSERT INTO entries VALUES (2)").execute();
			database.useRawConnection(SQLiteConnection.class, connection -> {
				try (var statement = connection.createStatement()) {
					statement.execute("INSERT INTO entries VALUES (3)");
				}
				return Optional.empty();
			});
			if (attempts.incrementAndGet() == 1) throw new DatabaseException("retryable application failure");
		});
		assertEquals(2, result.getAttemptCount());
		assertEquals(TransactionResult.COMMITTED, result.getCompletion().getResult());
		assertEquals(List.of(1, 2, 3), ids(database));
	}

	@Test
	void ownCommitAndReleasedSavepointsAreNotEarlyCommits(@TempDir Path directory) {
		var database = database(directory, false);
		var outcome = database.transactionWithOutcome(() -> {
			var transaction = database.currentTransaction().orElseThrow();
			var savepoint = transaction.createSavepoint();
			database.query("INSERT INTO entries VALUES (2)").execute();
			transaction.releaseSavepoint(savepoint);
			transaction.withSavepoint(() -> database.query("INSERT INTO entries VALUES (3)").execute());
		});
		assertEquals(TransactionResult.COMMITTED, outcome.getResult());
		assertEquals(List.of(1, 2, 3), ids(database));
	}

	private static void commitAndBegin(Database database, Class<? extends Connection> connectionType) {
		database.useRawConnection(connectionType, connection -> {
			try (var statement = connection.createStatement()) {
				statement.execute("COMMIT");
				statement.execute("BEGIN");
			}
			return Optional.empty();
		});
	}

	private interface WrappedConnection extends Connection {}

	/** Stands in for a pool wrapper that hides Xerial's connection, so Pyranid cannot install its rollback listener. */
	private static Connection hidingNativeConnection(Connection connection, List<String> calls) {
		return (Connection) Proxy.newProxyInstance(WrappedConnection.class.getClassLoader(), new Class<?>[]{WrappedConnection.class},
				(proxy, method, args) -> {
					if (List.of("commit", "rollback", "setAutoCommit", "abort", "close").contains(method.getName()))
						calls.add(method.getName());
					if (method.getName().equals("unwrap")) {
						if (args[0] == WrappedConnection.class) return proxy;
						throw new SQLException("Driver connection hidden");
					}
					if (method.getName().equals("isWrapperFor")) return args[0] == WrappedConnection.class;
					try {
						return method.invoke(connection, args);
					} catch (InvocationTargetException failure) {
						throw failure.getCause();
					}
				});
	}

	private static Database database(Path directory, boolean hideNativeConnection) {
		return database(directory, hideNativeConnection, new ArrayList<>());
	}

	private static Database database(Path directory, boolean hideNativeConnection, List<String> calls) {
		try {
			Files.createDirectories(directory);
		} catch (java.io.IOException e) {
			throw new java.io.UncheckedIOException(e);
		}
		var source = new SQLiteDataSource() {
			@Override public Connection getConnection() throws SQLException {
				Connection connection = super.getConnection();
				return hideNativeConnection ? hidingNativeConnection(connection, calls) : connection;
			}
		};
		source.setUrl("jdbc:sqlite:" + directory.resolve("entries.db"));
		var database = Database.with(source, DatabaseType.SQLITE).build();
		database.query("CREATE TABLE entries (id INTEGER PRIMARY KEY)").execute();
		database.query("INSERT INTO entries VALUES (1)").execute();
		return database;
	}

	/** Runs a check on a plain source and on a pool, which gets back a connection cleanup reset rather than discarded. */
	private static void forEachSource(Path directory, java.util.function.BiConsumer<String, Database> check) {
		check.accept("plain", database(directory.resolve("plain"), false));
		var file = directory.resolve("pooled");
		try {
			Files.createDirectories(file);
		} catch (java.io.IOException e) {
			throw new java.io.UncheckedIOException(e);
		}
		var config = new HikariConfig();
		config.setJdbcUrl("jdbc:sqlite:" + file.resolve("entries.db"));
		config.setMaximumPoolSize(1);
		try (var pool = new HikariDataSource(config)) {
			var database = Database.with(pool, DatabaseType.SQLITE).build();
			database.query("CREATE TABLE entries (id INTEGER PRIMARY KEY)").execute();
			database.query("INSERT INTO entries VALUES (1)").execute();
			check.accept("pooled", database);
		}
	}

	private static List<Integer> ids(Database database) {
		return database.query("SELECT id FROM entries ORDER BY id").fetchList(Integer.class);
	}
}
