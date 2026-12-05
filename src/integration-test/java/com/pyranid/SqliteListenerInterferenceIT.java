/*
 * Copyright 2026 Revetware LLC.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * You may obtain a copy of the License at https://www.apache.org/licenses/LICENSE-2.0
 */
package com.pyranid;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.sqlite.SQLiteCommitListener;
import org.sqlite.SQLiteConnection;
import org.sqlite.SQLiteDataSource;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.*;

class SqliteListenerInterferenceIT {
	@TempDir Path directory;
	private IllegalStateException listenerFailure = new IllegalStateException("peer rollback listener failed");
	private final AssertionError listenerError = new AssertionError("peer rollback listener error");
	private Database database;
	private int rollbackNotifications;
	private boolean queryOnly;
	private boolean hideNativeConnection;
	private boolean throwError;

	@BeforeEach
	void openDatabaseWithThrowingPeerListener() {
		var peer = new SQLiteCommitListener() {
			// Xerial dispatches from a HashSet snapshot. Register in its first bucket, before the managed listener.
			@Override public int hashCode() { return 0; }
			@Override public void onRollback() {
				rollbackNotifications++;
				if (throwError) throw listenerError;
				throw listenerFailure;
			}
			@Override public void onCommit() {}
		};
		var source = new SQLiteDataSource() {
			@Override public Connection getConnection() throws SQLException {
				Connection connection = super.getConnection();
				if (queryOnly) {
					try (var statement = connection.createStatement()) {
						statement.execute("PRAGMA query_only = ON");
					}
				}
				connection.unwrap(SQLiteConnection.class).addCommitListener(peer);
				return hideNativeConnection ? hidingNativeConnection(connection) : connection;
			}
		};
		source.setUrl("jdbc:sqlite:" + directory.resolve("entries.db"));
		database = Database.with(source, DatabaseType.SQLITE).build();
		database.query("CREATE TABLE entries (id INTEGER PRIMARY KEY)").execute();
		database.query("INSERT INTO entries VALUES (1)").execute();
	}

	// A pool may expose its own connection subtype while hiding the underlying Xerial connection.
	private interface PoolConnection extends Connection {}

	private static Connection hidingNativeConnection(Connection connection) {
		return (Connection) Proxy.newProxyInstance(PoolConnection.class.getClassLoader(), new Class<?>[]{PoolConnection.class},
				(proxy, method, args) -> {
					if (method.getName().equals("unwrap")) throw new SQLException("Native connection hidden");
					if (method.getName().equals("isWrapperFor")) return false;
					try {
						return method.invoke(connection, args);
					} catch (InvocationTargetException failure) {
						throw failure.getCause();
					}
				});
	}

	@Test
	void managedWriteAfterMissedRollbackCannotAutocommit() {
		assertManagedWriteRefusedAfterListenerFailure();
	}

	@Test
	void opaqueWrapperRejectsManagedWorkAfterUncheckedListenerFailure() {
		hideNativeConnection = true;
		assertManagedWriteRefusedAfterListenerFailure();
	}

	private void assertManagedWriteRefusedAfterListenerFailure() {
		var outcome = database.transactionWithOutcome(() -> {
			database.query("INSERT INTO entries VALUES (2)").execute();
			DatabaseException original = assertThrows(DatabaseException.class,
					() -> database.query("INSERT OR ROLLBACK INTO entries VALUES (1)").execute());
			assertSame(listenerFailure, original.getCause());
			database.query("INSERT INTO entries VALUES (3)").execute();
		});
		assertEquals(List.of(1), storedIds());
		assertEquals(TransactionResult.IN_DOUBT, outcome.getResult());
		assertInstanceOf(DatabaseException.class, outcome.getFailure().orElseThrow());
	}

	@Test
	void caughtListenerErrorIsRetainedWhenLaterWorkIsRefused() {
		throwError = true;
		var outcome = database.transactionWithOutcome(() -> {
			database.query("INSERT INTO entries VALUES (2)").execute();
			assertSame(listenerError, assertThrows(AssertionError.class,
					() -> database.query("INSERT OR ROLLBACK INTO entries VALUES (1)").execute()));
			database.query("INSERT INTO entries VALUES (3)").execute();
		});
		assertEquals(List.of(1), storedIds());
		assertEquals(TransactionResult.IN_DOUBT, outcome.getResult());
		var refusal = assertInstanceOf(DatabaseException.class, outcome.getFailure().orElseThrow());
		assertEquals("SQLite ended the transaction before completion", refusal.getMessage());
		assertSame(listenerError, refusal.getCause());
	}

	@Test
	void ownerCompletionChecksContinuityForBothCommitAndRollbackOnlyWithoutRetry() {
		var retryPolicy = RetryPolicy.ofMaxAttempts(2, RetryPolicy.Backoff.fixed(Duration.ZERO), failure -> {
			throw new AssertionError("An uncertain SQLite outcome reached the retry policy", failure);
		});
		for (boolean rollbackOnly : List.of(false, true)) {
			List<TransactionResult> completions = new ArrayList<>();
			AtomicReference<DatabaseException> original = new AtomicReference<>();
			DatabaseException refusal = assertThrows(DatabaseException.class, () -> database.transactionWithRetry(retryPolicy, () -> {
				Transaction tx = database.currentTransaction().orElseThrow();
				tx.addPostTransactionOperation(completions::add);
				database.query("INSERT INTO entries VALUES (2)").execute();
				original.set(assertThrows(DatabaseException.class,
						() -> database.query("INSERT OR ROLLBACK INTO entries VALUES (1)").execute()));
				tx.setRollbackOnly(rollbackOnly);
			}));
			assertEquals("SQLite ended the transaction before completion", refusal.getMessage());
			assertSame(original.get(), refusal.getCause());
			assertSame(listenerFailure, original.get().getCause());
			assertEquals(List.of(TransactionResult.IN_DOUBT), completions);
			assertEquals(List.of(1), storedIds());
		}
	}

	@Test
	void completionChecksAgainOnceAnInterruptThatBlockedTheCheckHasCleared() {
		assertCompletionChecksAgainAfterInterrupt();
	}

	@Test
	void opaqueWrapperCompletionChecksAgainOnceAnInterruptHasCleared() {
		hideNativeConnection = true;
		assertCompletionChecksAgainAfterInterrupt();
	}

	private void assertCompletionChecksAgainAfterInterrupt() {
		String countTo1000 = "WITH RECURSIVE numbers(value) AS (SELECT 1 UNION ALL SELECT value + 1 FROM numbers LIMIT 1000) SELECT value FROM numbers";
		String interruptedWrite = "WITH RECURSIVE numbers(value) AS (SELECT 1 UNION ALL SELECT value + 1 FROM numbers LIMIT 1000) "
				+ "INSERT INTO entries SELECT value + 100 FROM numbers";
		AtomicReference<DatabaseException> original = new AtomicReference<>();
		var outcome = database.transactionWithOutcome(() -> {
			database.query("INSERT INTO entries VALUES (2)").execute();
			var blocked = assertThrows(DatabaseException.class, () -> database.query(countTo1000).fetchStream(Long.class, numbers -> {
				var iterator = numbers.iterator();
				iterator.next();
				// SQLite ends the whole transaction, and the rollback notification does not reach Pyranid.
				original.set(assertThrows(DatabaseException.class,
						() -> database.query(interruptedWrite).customize((context, statement) -> statement.cancel()).execute()));
				iterator.next(); // The open stream keeps the interrupt pending, so this row's check is blocked.
				return null;
			}));
			assertEquals("Cannot verify SQLite transaction continuity until the lock or interrupt clears", blocked.getMessage());
			database.currentTransaction().orElseThrow().setRollbackOnly(true); // The stream has closed; the interrupt cleared.
		});
		assertEquals(TransactionResult.IN_DOUBT, outcome.getResult());
		var refusal = outcome.getFailure().orElseThrow();
		assertEquals("SQLite ended the transaction before completion", refusal.getMessage());
		assertSame(original.get(), refusal.getCause());
		assertEquals(List.of(1), storedIds());
	}

	@Test
	void guardedStatementRejectsNextWriteInsideTheSameCallback() {
		assertGuardedStatementRejectsNextWrite(database::useRawConnection);
	}

	@Test
	void standardConnectionClassRejectsNextWriteInsideTheSameCallback() {
		assertGuardedStatementRejectsNextWrite(operation -> database.useRawConnection(Connection.class, operation));
	}

	@Test
	void standardConnectionClassGuardsAnOpaquePoolConnection() {
		hideNativeConnection = true;
		assertGuardedStatementRejectsNextWrite(operation -> database.useRawConnection(Connection.class, operation));
	}

	private void assertGuardedStatementRejectsNextWrite(Consumer<RawConnectionOperation<Connection, Void>> access) {
		var outcome = database.transactionWithOutcome(() -> {
			database.query("INSERT INTO entries VALUES (2)").execute();
			access.accept(connection -> {
				try (var statement = connection.createStatement()) {
					// Xerial's Statement.executeUpdate(String) propagates the SQL error even when the listener throws.
					assertThrows(SQLException.class, () -> statement.executeUpdate("INSERT OR ROLLBACK INTO entries VALUES (1)"));
					assertEquals(1, rollbackNotifications);
					statement.executeUpdate("INSERT INTO entries VALUES (3)");
				}
				return Optional.empty();
			});
		});
		assertEquals(List.of(1), storedIds());
		assertEquals(TransactionResult.IN_DOUBT, outcome.getResult());
		assertInstanceOf(DatabaseException.class, outcome.getFailure().orElseThrow());
	}

	@Test
	void xerialConnectionCanAutocommitButSubsequentManagedWritesAreRefused() {
		assertManagedWriteRefusedAfterUnguardedWrite(SQLiteConnection.class);
	}

	@Test
	void opaqueWrapperRejectsSubsequentManagedWritesAfterUnguardedWrite() {
		hideNativeConnection = true;
		assertManagedWriteRefusedAfterUnguardedWrite(PoolConnection.class);
	}

	private void assertManagedWriteRefusedAfterUnguardedWrite(Class<? extends Connection> connectionType) {
		var outcome = database.transactionWithOutcome(() -> {
			database.query("INSERT INTO entries VALUES (2)").execute();
			try {
				database.useRawConnection(connectionType, connection -> {
					try (var statement = connection.createStatement()) {
						assertThrows(SQLException.class, () -> statement.executeUpdate("INSERT OR ROLLBACK INTO entries VALUES (1)"));
						assertEquals(1, rollbackNotifications);
						statement.executeUpdate("INSERT INTO entries VALUES (3)");
					}
					return Optional.empty();
				});
			} catch (DatabaseException ignored) {
				// A continuity check can refuse the operation as soon as its callback returns.
			}
			database.query("INSERT INTO entries VALUES (4)").execute();
		});
		assertEquals(List.of(1, 3), storedIds());
		assertEquals(TransactionResult.IN_DOUBT, outcome.getResult());
		assertInstanceOf(DatabaseException.class, outcome.getFailure().orElseThrow());
	}

	@Test
	void managedCallInsideTheUnguardedCallbackCannotAutocommitAfterMissedRollback() {
		assertManagedReentryRefusedInsideUnguardedCallback(SQLiteConnection.class);
	}

	@Test
	void opaqueWrapperRejectsManagedReentryInsideUnguardedCallback() {
		hideNativeConnection = true;
		assertManagedReentryRefusedInsideUnguardedCallback(PoolConnection.class);
	}

	private void assertManagedReentryRefusedInsideUnguardedCallback(Class<? extends Connection> connectionType) {
		var outcome = database.transactionWithOutcome(() -> {
			database.query("INSERT INTO entries VALUES (2)").execute();
			database.useRawConnection(connectionType, connection -> {
				try (var statement = connection.createStatement()) {
					assertThrows(SQLException.class, () -> statement.executeUpdate("INSERT OR ROLLBACK INTO entries VALUES (1)"));
					assertEquals(1, rollbackNotifications);
					database.query("INSERT INTO entries VALUES (3)").execute();
				}
				return Optional.empty();
			});
		});
		assertEquals(List.of(1), storedIds());
		assertEquals(TransactionResult.IN_DOUBT, outcome.getResult());
		assertInstanceOf(DatabaseException.class, outcome.getFailure().orElseThrow());
	}

	@Test
	void rollbackCaughtByCustomizerCannotAutocommitItsPendingStatement() {
		var outcome = database.transactionWithOutcome(() -> {
			database.query("INSERT INTO entries VALUES (2)").execute();
			database.query("INSERT INTO entries VALUES (3)").customize((context, prepared) -> {
				try (var statement = prepared.getConnection().createStatement()) {
					assertThrows(SQLException.class, () -> statement.executeUpdate("INSERT OR ROLLBACK INTO entries VALUES (1)"));
					assertEquals(1, rollbackNotifications);
					assertThrows(DatabaseException.class, () -> statement.executeUpdate("INSERT INTO entries VALUES (4)"));
				}
			}).execute();
		});
		assertEquals(List.of(1), storedIds());
		assertEquals(TransactionResult.IN_DOUBT, outcome.getResult());
		assertInstanceOf(DatabaseException.class, outcome.getFailure().orElseThrow());
	}

	@Test
	void rowResultSetConnectionRejectsASecondWriteAfterTheFirstRollsBackTheTransaction() {
		var outcome = database.transactionWithOutcome(() -> {
			database.query("INSERT INTO entries VALUES (2)").execute();
			database.query("SELECT 1").fetchObject(row -> {
				try (var statement = row.resultSet().getStatement().getConnection().createStatement()) {
					assertThrows(SQLException.class, () -> statement.executeUpdate("INSERT OR ROLLBACK INTO entries VALUES (1)"));
					assertEquals(1, rollbackNotifications);
					assertThrows(DatabaseException.class, () -> statement.executeUpdate("INSERT INTO entries VALUES (3)"));
				}
				return Optional.of(1);
			});
		});
		assertEquals(List.of(1), storedIds());
		assertEquals(TransactionResult.IN_DOUBT, outcome.getResult());
		assertInstanceOf(DatabaseException.class, outcome.getFailure().orElseThrow());
	}

	@Test
	void ordinaryConstraintAbortLeavesTheTransactionAndBothUserSavepointsUsable() {
		database.transaction(() -> {
			database.query("INSERT INTO entries VALUES (2)").execute();
			Transaction transaction = database.currentTransaction().orElseThrow();
			var outer = transaction.createSavepoint();
			database.query("INSERT INTO entries VALUES (3)").execute();
			var inner = transaction.createSavepoint();
			database.query("INSERT INTO entries VALUES (4)").execute();
			DatabaseException duplicate = assertThrows(DatabaseException.class,
					() -> database.query("INSERT OR ABORT INTO entries VALUES (1)").execute());
			assertTrue(duplicate.isUniqueConstraintViolation());
			assertEquals(List.of(1, 2, 3, 4), storedIds());
			transaction.rollback(inner);
			transaction.releaseSavepoint(inner);
			assertEquals(List.of(1, 2, 3), storedIds());
			transaction.rollback(outer);
			transaction.releaseSavepoint(outer);
			database.query("INSERT INTO entries VALUES (5)").execute();
		});
		assertEquals(List.of(1, 2, 5), storedIds());
	}

	@Test
	void opaqueWrapperAllowsManagedWritesAfterApplicationMappingFailure() {
		hideNativeConnection = true;
		var mappingFailure = new IllegalStateException("unexpected entry");
		database.transaction(() -> {
			database.query("INSERT INTO entries VALUES (2)").execute();
			DatabaseException failure = assertThrows(DatabaseException.class,
					() -> database.query("SELECT id FROM entries").fetchList(row -> { throw mappingFailure; }));
			assertSame(mappingFailure, failure.getCause());
			database.query("INSERT INTO entries VALUES (3)").execute();
		});
		assertEquals(List.of(1, 2, 3), storedIds());
	}

	@Test
	void queryOnlyConnectionCanReadAndCommitAfterARefusedWrite() {
		queryOnly = true;
		var outcome = database.transactionWithOutcome(() -> {
			assertThrows(DatabaseException.class, () -> database.query("INSERT INTO entries VALUES (2)").execute());
			assertEquals(List.of(1), storedIds());
		});
		assertEquals(TransactionResult.COMMITTED, outcome.getResult());
		assertTrue(outcome.getFailure().isEmpty());
	}

	@Test
	void renderingThePeerFailureCannotCommitAReentrantWrite() {
		var diagnosticRefusal = new AtomicReference<DatabaseException>();
		var statementFailure = new AtomicReference<DatabaseException>();
		listenerFailure = new IllegalStateException("peer rollback listener failed") {
			private boolean attempted;

			@Override public String getMessage() {
				if (!attempted) {
					attempted = true;
					try {
						database.query("INSERT INTO entries VALUES (3)").execute();
					} catch (DatabaseException refusal) {
						diagnosticRefusal.set(refusal);
					}
				}
				return super.getMessage();
			}
		};

		var outcome = database.transactionWithOutcome(() -> {
			database.query("INSERT INTO entries VALUES (2)").execute();
			statementFailure.set(assertThrows(DatabaseException.class,
					() -> database.query("INSERT OR ROLLBACK INTO entries VALUES (1)").execute()));
		});

		assertEquals(List.of(1), storedIds());
		assertNotNull(diagnosticRefusal.get());
		assertEquals(TransactionResult.IN_DOUBT, outcome.getResult());
		assertSame(listenerFailure, statementFailure.get().getCause());
		assertSame(statementFailure.get(), outcome.getFailure().orElseThrow().getCause());
	}

	private List<Integer> storedIds() {
		return database.query("SELECT id FROM entries ORDER BY id").fetchList(Integer.class);
	}
}
