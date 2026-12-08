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
import org.sqlite.Function;
import org.sqlite.SQLiteCommitListener;
import org.sqlite.SQLiteConfig;
import org.sqlite.SQLiteConnection;
import org.sqlite.SQLiteDataSource;
import org.sqlite.SQLiteErrorCode;
import org.sqlite.SQLiteException;
import org.sqlite.SQLiteOpenMode;
import org.sqlite.jdbc4.JDBC4Connection;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.*;

class SqliteRollbackMonitorIT {
	@Test
	void staleRollbackCannotUndoAnotherTransactionsWork(@TempDir Path directory) {
		assertForeignSavepointRejected(directory, Transaction::rollback);
	}

	@Test
	void staleReleaseCannotRemoveAnotherTransactionsSavepoint(@TempDir Path directory) {
		assertForeignSavepointRejected(directory, Transaction::releaseSavepoint);
	}

	private static void assertForeignSavepointRejected(Path directory, BiConsumer<Transaction, Savepoint> operation) {
		var database = databaseWithShortBusyTimeout("jdbc:sqlite:" + directory.resolve("entries.db"));
		var stale = database.transaction(() -> Optional.of(database.currentTransaction().orElseThrow().createSavepoint())).orElseThrow();
		var outcome = database.transactionWithOutcome(() -> {
			var transaction = database.currentTransaction().orElseThrow();
			var current = transaction.createSavepoint();
			// Xerial gives the first savepoint on each physical connection the same SQL name.
			assertEquals(stale.getSavepointName(), current.getSavepointName());
			database.query("INSERT INTO entries VALUES (1)").execute();
			var failure = assertThrows(IllegalArgumentException.class, () -> operation.accept(transaction, stale));
			assertTrue(failure.getMessage().contains("different transaction"), failure::getMessage);
			transaction.releaseSavepoint(current);
			database.query("INSERT INTO entries VALUES (2)").execute();
		});
		assertEquals(TransactionResult.COMMITTED, outcome.getResult());
		assertTrue(outcome.getFailure().isEmpty());
		assertEquals(List.of(1, 2), ids(database));
	}

	@Test
	void unexpectedProbeDiagnosticRefusesTheWriteAndPreservesBothFailures(@TempDir Path directory) {
		var probeFailure = new SQLException("unrelated failure preparing PRAGMA", "S1000", 1);
		var database = databaseWithFailingProbe(directory, probeFailure);
		AtomicReference<DatabaseException> duplicate = new AtomicReference<>();
		var outcome = database.transactionWithOutcome(() -> {
			database.query("INSERT INTO entries VALUES (2)").execute();
			duplicate.set(assertThrows(DatabaseException.class,
					() -> database.query("INSERT OR ABORT INTO entries VALUES (1)").execute()));
			database.query("INSERT INTO entries VALUES (3)").execute();
		});

		// The refusal escapes, and the completion rollback succeeds, which shows the transaction was still open.
		assertEquals(TransactionResult.ROLLED_BACK, outcome.getResult());
		var refusal = assertInstanceOf(DatabaseException.class, outcome.getFailure().orElseThrow());
		assertEquals("Cannot verify SQLite transaction continuity", refusal.getMessage());
		assertSame(duplicate.get(), refusal.getCause());
		assertTrue(List.of(refusal.getSuppressed()).contains(probeFailure));
		assertEquals(List.of(1), database.query("SELECT id FROM entries ORDER BY id").fetchList(Integer.class));
	}

	@Test
	void rollbackToExistingSavepointRecoversAfterAnInconclusiveProbe(@TempDir Path directory) {
		var probeFailure = new SQLException("unrelated failure preparing PRAGMA", "S1000", 1);
		var database = databaseWithFailingProbe(directory, probeFailure);
		var outcome = database.transactionWithOutcome(() -> {
			database.query("INSERT INTO entries VALUES (2)").execute();
			var transaction = database.currentTransaction().orElseThrow();
			var savepoint = transaction.createSavepoint();
			database.query("INSERT INTO entries VALUES (3)").execute();
			var duplicate = assertThrows(DatabaseException.class,
					() -> database.query("INSERT OR ABORT INTO entries VALUES (1)").execute());
			var refusal = assertThrows(DatabaseException.class, () -> database.query("INSERT INTO entries VALUES (4)").execute());
			assertSame(duplicate, refusal.getCause());
			assertTrue(List.of(refusal.getSuppressed()).contains(probeFailure));
			transaction.rollback(savepoint);
			transaction.releaseSavepoint(savepoint);
			database.query("INSERT INTO entries VALUES (5)").execute();
		});

		assertEquals(TransactionResult.COMMITTED, outcome.getResult());
		assertTrue(outcome.getFailure().isEmpty());
		assertEquals(List.of(1, 2, 5), database.query("SELECT id FROM entries ORDER BY id").fetchList(Integer.class));
	}

	private static Database databaseWithFailingProbe(Path directory, SQLException probeFailure) {
		var file = directory.resolve("entries.db").toString();
		var source = new SQLiteDataSource() {
			@Override public Connection getConnection() throws SQLException {
				return new JDBC4Connection("jdbc:sqlite:" + file, file, new Properties()) {
					@Override public PreparedStatement prepareStatement(String sql) throws SQLException {
						if ("PRAGMA temp.synchronous = OFF".equals(sql)) throw probeFailure;
						return super.prepareStatement(sql);
					}
				};
			}
		};
		var database = Database.with(source, DatabaseType.SQLITE).build();
		database.query("CREATE TABLE entries (id INTEGER PRIMARY KEY)").execute();
		database.query("INSERT INTO entries VALUES (1)").execute();
		return database;
	}

	@Test
	void hikariPreventsAManagedWriteAfterAMissedRollbackAndCanServeTheNextTransaction(@TempDir Path directory) {
		var throwOnFirstRollback = new AtomicBoolean(true);
		var peerFailure = new IllegalStateException("peer rollback listener failed");
		var peer = new SQLiteCommitListener() {
			// Xerial iterates a HashSet snapshot. Install in its first bucket before Pyranid adds its listener.
			@Override public int hashCode() { return 0; }
			@Override public void onCommit() {}
			@Override public void onRollback() {
				if (throwOnFirstRollback.getAndSet(false)) throw peerFailure;
			}
		};
		var source = new SQLiteDataSource() {
			@Override public Connection getConnection() throws SQLException {
				var connection = super.getConnection();
				connection.unwrap(SQLiteConnection.class).addCommitListener(peer);
				return connection;
			}
		};
		source.setUrl("jdbc:sqlite:" + directory.resolve("entries.db"));
		var config = new HikariConfig();
		config.setDataSource(source);
		config.setMaximumPoolSize(1);
		try (var pool = new HikariDataSource(config)) {
			var database = Database.with(pool, DatabaseType.SQLITE).build();
			database.query("CREATE TABLE entries (id INTEGER PRIMARY KEY)").execute();
			database.query("INSERT INTO entries VALUES (1)").execute();
			var outcome = database.transactionWithOutcome(() -> {
				// A read marks Hikari's commit state dirty, so its close() sends a rollback that SQLite rejects.
				database.query("SELECT count(*) FROM entries").fetchObject(Long.class);
				database.query("INSERT INTO entries VALUES (2)").execute();
				var duplicate = assertThrows(DatabaseException.class,
						() -> database.query("INSERT OR ROLLBACK INTO entries VALUES (1)").execute());
				assertSame(peerFailure, duplicate.getCause());
				database.query("INSERT INTO entries VALUES (3)").execute();
			});
			assertEquals(TransactionResult.IN_DOUBT, outcome.getResult());
			assertEquals("SQLite ended the transaction before completion", outcome.getFailure().orElseThrow().getMessage());

			var next = database.transactionWithOutcome(() -> {
				database.query("INSERT INTO entries VALUES (4)").execute();
				database.currentTransaction().orElseThrow().setRollbackOnly(true);
			});
			assertEquals(TransactionResult.ROLLED_BACK, next.getResult());
			assertTrue(next.getFailure().isEmpty());
			var failed = database.transactionWithOutcome(() -> {
				database.query("INSERT INTO entries VALUES (5)").execute();
				database.query("INSERT INTO entries VALUES (1)").execute();
			});
			assertEquals(TransactionResult.ROLLED_BACK, failed.getResult());
			var committed = database.transactionWithOutcome(() -> { database.query("INSERT INTO entries VALUES (6)").execute(); });
			assertEquals(TransactionResult.COMMITTED, committed.getResult());
			assertEquals(List.of(1, 6), database.query("SELECT id FROM entries ORDER BY id").fetchList(Integer.class));
		}
	}

	@Test
	void partiallyInstalledListenerReportsBeginFailureAndReleasesAcquiredConnection() throws SQLException {
		List<String> events = new ArrayList<>();
		var original = new IllegalStateException("listener installation failed");
		AtomicReference<Throwable> beginFailure = new AtomicReference<>();
		try (var connection = new JDBC4Connection("jdbc:sqlite::memory:", ":memory:", new Properties()) {
			@Override public void addCommitListener(SQLiteCommitListener listener) {
				super.addCommitListener(listener);
				events.add("installed");
				throw original;
			}
			@Override public void removeCommitListener(SQLiteCommitListener listener) {
				super.removeCommitListener(listener);
				events.add("detached");
			}
		}) {
			var source = new SQLiteDataSource() {
				@Override public Connection getConnection() { return connection; }
			};
			MetricsCollector collector = new MetricsCollector() {
				@Override public void didAcquireTransactionConnection(Transaction tx, DatabaseType type, Duration duration) {
					events.add("acquired");
				}
				@Override public void didFailToAcquireTransactionConnection(Transaction tx, DatabaseType type, Duration duration, Throwable failure) {
					events.add("acquisition failed");
				}
				@Override public void didFailToBeginPhysicalTransaction(Transaction tx, TransactionIsolation isolation,
						PhysicalTransactionBeginFailurePhase phase, DatabaseType type, Throwable failure) {
					events.add(phase.name());
					beginFailure.set(failure);
				}
				@Override public void didReleaseTransactionConnection(Transaction tx, DatabaseType type, Duration duration) {
					events.add("released");
				}
			};
			Database database = Database.with(source, DatabaseType.SQLITE).metricsCollector(collector).build();
			var outcome = database.transactionWithOutcome(() -> database.query("SELECT 1").fetchObject(Integer.class));

			assertEquals(TransactionResult.ROLLED_BACK, outcome.getResult());
			assertSame(original, beginFailure.get());
			assertSame(original, outcome.getFailure().orElseThrow().getCause());
			assertEquals(List.of("acquired", "installed", "INSTALL_SQLITE_ROLLBACK_LISTENER", "detached", "released"), events);
			assertTrue(connection.isClosed());
		}
	}

	private static final String PENDING_CHECK = "Cannot verify SQLite transaction continuity until the lock or interrupt clears";
	private static final String COMMITTED_EARLY = "SQLite committed the transaction before completion";
	private static final String COUNT_TO_1000 =
			"WITH RECURSIVE numbers(value) AS (SELECT 1 UNION ALL SELECT value + 1 FROM numbers LIMIT 1000) SELECT value FROM numbers";

	@Test
	void blockedProbeRefusesTransientlyAndChecksAgainAtTheNextOperation(@TempDir Path directory) {
		var blockedBy = new AtomicReference<SQLiteErrorCode>();
		var database = databaseWithBlockableProbe(directory, blockedBy, new AtomicBoolean());
		var outcome = database.transactionWithOutcome(() -> {
			database.query("INSERT INTO entries VALUES (2)").execute();
			var duplicate = assertThrows(DatabaseException.class,
					() -> database.query("INSERT OR ABORT INTO entries VALUES (1)").execute());

			blockedBy.set(SQLiteErrorCode.SQLITE_BUSY);
			var busy = assertThrows(DatabaseException.class, () -> database.query("INSERT INTO entries VALUES (3)").execute());
			assertEquals(PENDING_CHECK, busy.getMessage());
			assertEquals(SQLiteErrorCode.SQLITE_BUSY, assertInstanceOf(SQLiteException.class, busy.getCause()).getResultCode());
			assertTrue(busy.isTransient());
			assertTrue(List.of(busy.getSuppressed()).contains(duplicate));

			blockedBy.set(SQLiteErrorCode.SQLITE_INTERRUPT);
			var interrupted = assertThrows(DatabaseException.class, () -> database.query("SELECT count(*) FROM entries").fetchObject(Long.class));
			assertEquals(PENDING_CHECK, interrupted.getMessage());
			assertFalse(interrupted.isTransient());
			assertTrue(List.of(interrupted.getSuppressed()).contains(duplicate));

			blockedBy.set(null);
			database.query("INSERT INTO entries VALUES (4)").execute();
		});

		assertEquals(TransactionResult.COMMITTED, outcome.getResult());
		assertTrue(outcome.getFailure().isEmpty());
		assertEquals(List.of(1, 2, 4), ids(database));
	}

	@Test
	void completionRollbackSettlesACheckThatALockBlocked(@TempDir Path directory) {
		var blockedBy = new AtomicReference<SQLiteErrorCode>();
		var database = databaseWithBlockableProbe(directory, blockedBy, new AtomicBoolean());
		AtomicReference<DatabaseException> duplicate = new AtomicReference<>();
		var escaped = database.transactionWithOutcome(() -> {
			database.query("INSERT INTO entries VALUES (2)").execute();
			blockedBy.set(SQLiteErrorCode.SQLITE_BUSY);
			duplicate.set(assertThrows(DatabaseException.class,
					() -> database.query("INSERT OR ABORT INTO entries VALUES (1)").execute()));
			throw duplicate.get();
		});
		assertEquals(TransactionResult.ROLLED_BACK, escaped.getResult());
		assertSame(duplicate.get(), escaped.getFailure().orElseThrow());

		// A rollback-only completion succeeds, because SQLite accepts ROLLBACK only inside a transaction.
		database.transaction(() -> {
			database.query("INSERT INTO entries VALUES (3)").execute();
			assertThrows(DatabaseException.class, () -> database.query("INSERT OR ABORT INTO entries VALUES (1)").execute());
			database.currentTransaction().orElseThrow().setRollbackOnly(true);
		});

		blockedBy.set(null);
		assertEquals(List.of(1), ids(database));
	}

	@Test
	void commitWithABlockedCheckRollsBackAndTheAttemptCanBeRetried(@TempDir Path directory) {
		var blockedBy = new AtomicReference<SQLiteErrorCode>();
		var database = databaseWithBlockableProbe(directory, blockedBy, new AtomicBoolean());
		var attempts = new AtomicInteger();
		var result = database.transactionWithRetry(
				RetryPolicy.ofMaxAttempts(2, RetryPolicy.Backoff.fixed(Duration.ofMillis(1)), DatabaseException::isTransient), () -> {
					database.query("INSERT INTO entries VALUES (2)").execute();
					assertThrows(DatabaseException.class, () -> database.query("INSERT OR ABORT INTO entries VALUES (1)").execute());
					blockedBy.set(attempts.incrementAndGet() == 1 ? SQLiteErrorCode.SQLITE_BUSY : null);
				});

		assertEquals(2, result.getAttemptCount());
		assertTrue(result.getFailures().get(0).isTransient());
		assertEquals(PENDING_CHECK, result.getFailures().get(0).getMessage());
		assertEquals(TransactionResult.COMMITTED, result.getCompletion().getResult());
		assertEquals(List.of(1, 2), ids(database));
	}

	@Test
	void failedRollbackLeavesABlockedCheckInDoubt(@TempDir Path directory) {
		var blockedBy = new AtomicReference<SQLiteErrorCode>();
		var failRollback = new AtomicBoolean();
		var database = databaseWithBlockableProbe(directory, blockedBy, failRollback);
		var outcome = database.transactionWithOutcome(() -> {
			database.query("INSERT INTO entries VALUES (2)").execute();
			blockedBy.set(SQLiteErrorCode.SQLITE_BUSY);
			failRollback.set(true);
			database.query("INSERT OR ABORT INTO entries VALUES (1)").execute();
		});
		blockedBy.set(null);
		failRollback.set(false);

		assertEquals(TransactionResult.IN_DOUBT, outcome.getResult());
		var failure = outcome.getFailure().orElseThrow();
		assertTrue(List.of(failure.getSuppressed()).stream()
				.anyMatch(suppressed -> "Unable to roll back transaction".equals(suppressed.getMessage())));
		assertEquals(List.of(1), ids(database));
	}

	@Test
	void completionRollsBackWithoutCheckingAgainAfterABlockedCheck(@TempDir Path directory) {
		var blockedBy = new AtomicReference<SQLiteErrorCode>();
		var probes = new AtomicInteger();
		var database = databaseWithBlockableProbe(directory, blockedBy, new AtomicBoolean(), probes);
		// SQLite accepts ROLLBACK only inside a transaction, so the physical rollback settles the check. Under a real busy lock,
		// checking first would wait out the busy timeout again.
		for (var code : List.of(SQLiteErrorCode.SQLITE_BUSY, SQLiteErrorCode.SQLITE_LOCKED, SQLiteErrorCode.SQLITE_INTERRUPT)) {
			for (var refusal : List.of("refused step", "refused commit", "caught refusal, refused commit")) {
				var shape = code.name() + ", " + refusal;
				var outcome = database.transactionWithOutcome(() -> {
					database.query("INSERT INTO entries VALUES (3)").execute();
					assertThrows(DatabaseException.class, () -> database.query("INSERT OR ABORT INTO entries VALUES (1)").execute());
					blockedBy.set(code);
					probes.set(0);
					if (!refusal.equals("refused commit")) {
						var refused = assertThrows(DatabaseException.class, () -> database.query("INSERT INTO entries VALUES (2)").execute());
						if (refusal.equals("refused step")) throw refused;
					}
				});
				blockedBy.set(null);
				assertEquals(TransactionResult.ROLLED_BACK, outcome.getResult(), shape);
				assertEquals(PENDING_CHECK, outcome.getFailure().orElseThrow().getMessage(), shape);
				// A caught refusal leaves the commit to check again.
				assertEquals(refusal.startsWith("caught") ? 2 : 1, probes.get(), shape);
				assertEquals(List.of(1), ids(database), shape);
			}
		}
	}

	@Test
	void completionRollsBackWithoutCheckingWhateverTheCheckWouldFind(@TempDir Path directory) {
		var blockedBy = new AtomicReference<SQLiteErrorCode>();
		var probes = new AtomicInteger();
		var database = databaseWithBlockableProbe(directory, blockedBy, new AtomicBoolean(), probes);
		// A failure requires a check, but completion's rollback settles it, so no check runs. That includes a check that would
		// have failed in an unknown way, such as SQLITE_NOMEM: the successful rollback still shows the transaction was open.
		for (var code : List.of(SQLiteErrorCode.SQLITE_BUSY, SQLiteErrorCode.SQLITE_LOCKED, SQLiteErrorCode.SQLITE_INTERRUPT,
				SQLiteErrorCode.SQLITE_NOMEM, SQLiteErrorCode.SQLITE_IOERR)) {
			for (boolean rollbackOnly : List.of(false, true)) {
				var shape = code.name() + (rollbackOnly ? ", rollback-only" : ", escaped");
				var duplicate = new AtomicReference<DatabaseException>();
				var outcome = database.transactionWithOutcome(() -> {
					database.query("INSERT INTO entries VALUES (2)").execute();
					duplicate.set(assertThrows(DatabaseException.class, () -> database.query("INSERT OR ABORT INTO entries VALUES (1)").execute()));
					blockedBy.set(code);
					probes.set(0);
					if (!rollbackOnly) throw duplicate.get();
					database.currentTransaction().orElseThrow().setRollbackOnly(true);
				});
				blockedBy.set(null);
				assertEquals(TransactionResult.ROLLED_BACK, outcome.getResult(), shape);
				assertEquals(0, probes.get(), shape);
				if (rollbackOnly) assertTrue(outcome.getFailure().isEmpty(), shape);
				else assertSame(duplicate.get(), outcome.getFailure().orElseThrow(), shape);
				assertEquals(List.of(1), ids(database), shape);
			}
		}
	}

	@Test
	void savepointRecoveryRollsBackWithoutChecking(@TempDir Path directory) {
		var blockedBy = new AtomicReference<SQLiteErrorCode>();
		var probes = new AtomicInteger();
		var database = databaseWithBlockableProbe(directory, blockedBy, new AtomicBoolean(), probes);
		// SQLite accepts ROLLBACK TO only inside the transaction that holds the savepoint, so the rollback settles the check.
		for (var code : List.of(SQLiteErrorCode.SQLITE_BUSY, SQLiteErrorCode.SQLITE_LOCKED, SQLiteErrorCode.SQLITE_INTERRUPT,
				SQLiteErrorCode.SQLITE_NOMEM)) {
			var outcome = database.transactionWithOutcome(() -> {
				var transaction = database.currentTransaction().orElseThrow();
				var savepoint = transaction.createSavepoint();
				database.query("INSERT INTO entries VALUES (2)").execute();
				assertThrows(DatabaseException.class, () -> database.query("INSERT OR ABORT INTO entries VALUES (1)").execute());
				blockedBy.set(code);
				probes.set(0);
				transaction.rollback(savepoint);
				transaction.releaseSavepoint(savepoint);
				var failure = assertThrows(DatabaseException.class, () -> transaction.withSavepoint(() -> {
					database.query("INSERT INTO entries VALUES (3)").execute();
					database.query("INSERT OR ABORT INTO entries VALUES (1)").execute();
				}));
				assertEquals(List.of(), List.of(failure.getSuppressed()), code.name());
				assertEquals(0, probes.get(), code.name());
				blockedBy.set(null);
				database.query("INSERT INTO entries VALUES (4)").execute();
			});
			assertEquals(TransactionResult.COMMITTED, outcome.getResult(), () -> code.name() + ": " + outcome.getFailure().orElse(null));
			assertEquals(List.of(1, 4), ids(database), code.name());
			database.query("DELETE FROM entries WHERE id = 4").execute();
		}
	}

	@Test
	void savepointRollbackAfterACommitBehindPyranidSaysHowTheTransactionEnded(@TempDir Path directory) throws IOException {
		// With the listener, the commit itself refuses the savepoint rollback before it runs. Behind a wrapper nothing sees the
		// commit, and nothing requires a check until the savepoint rollback fails. The check that follows explains it.
		for (var ending : List.of("unguarded COMMIT", "unguarded COMMIT behind a wrapper", "managed COMMIT")) {
			boolean hide = ending.contains("wrapper");
			String expected = hide ? "SQLite ended the transaction before completion" : COMMITTED_EARLY;
			var source = new SQLiteDataSource() {
				@Override public Connection getConnection() throws SQLException {
					Connection connection = super.getConnection();
					return hide ? hidingNativeConnection(connection) : connection;
				}
			};
			source.setUrl("jdbc:sqlite:" + Files.createDirectory(directory.resolve(ending.replaceAll("\\W", ""))).resolve("entries.db"));
			var database = Database.with(source, DatabaseType.SQLITE).build();
			database.query("CREATE TABLE entries (id INTEGER PRIMARY KEY)").execute();
			Class<? extends Connection> unguarded = hide ? WrappedConnection.class : SQLiteConnection.class;
			Runnable commitBehindPyranid = ending.startsWith("managed") ? () -> database.query("COMMIT").execute()
					: () -> database.useRawConnection(unguarded, connection -> {
						try (var statement = connection.createStatement()) { statement.execute("COMMIT"); }
						return Optional.empty();
					});

			var direct = database.transactionWithOutcome(() -> {
				var transaction = database.currentTransaction().orElseThrow();
				var savepoint = transaction.createSavepoint();
				database.query("INSERT INTO entries VALUES (1)").execute();
				commitBehindPyranid.run();
				var refusal = assertThrows(DatabaseException.class, () -> transaction.rollback(savepoint));
				assertEquals(expected, refusal.getMessage(), ending);
				// No earlier failure caused this, and the rollback failure is evidence, not the cause.
				assertNull(refusal.getCause(), ending);
				if (hide) assertSavepointRollbackRefused(refusal);
				else assertEquals(0, refusal.getSuppressed().length, ending);
			});
			assertEquals(TransactionResult.IN_DOUBT, direct.getResult(), ending);

			var primary = new IllegalStateException("failed after the commit");
			var scoped = database.transactionWithOutcome(() -> {
				var transaction = database.currentTransaction().orElseThrow();
				database.query("INSERT INTO entries VALUES (2)").execute();
				assertSame(primary, assertThrows(IllegalStateException.class, () -> transaction.withSavepoint(() -> {
					commitBehindPyranid.run();
					throw primary;
				})));
			});
			assertEquals(TransactionResult.IN_DOUBT, scoped.getResult(), ending);
			var explained = List.of(primary.getSuppressed()).stream()
					.filter(suppressed -> expected.equals(suppressed.getMessage()))
					.findFirst().orElseThrow(() -> new AssertionError(ending + ": " + List.of(primary.getSuppressed())));
			assertNull(explained.getCause(), ending);
			if (hide) assertSavepointRollbackRefused(explained);
			assertNull(scoped.getFailure().orElseThrow().getCause(), ending);
			assertEquals(List.of(1, 2), ids(database), ending);
		}
	}

	private static void assertSavepointRollbackRefused(Throwable refusal) {
		var rollbackFailure = List.of(refusal.getSuppressed()).stream()
				.filter(suppressed -> "Unable to roll back to savepoint".equals(suppressed.getMessage()))
				.findFirst().orElseThrow(() -> new AssertionError(List.of(refusal.getSuppressed())));
		assertTrue(rollbackFailure.getCause().getMessage().contains("no such savepoint"), rollbackFailure.getCause().getMessage());
	}

	@Test
	void failedRollbackAfterACommitAttemptIsNotCheckedAgain(@TempDir Path directory) {
		var file = directory.resolve("entries.db").toString();
		var probes = new AtomicInteger();
		var source = new SQLiteDataSource() {
			@Override public Connection getConnection() throws SQLException {
				return new JDBC4Connection("jdbc:sqlite:" + file, file, new Properties()) {
					@Override public PreparedStatement prepareStatement(String sql) throws SQLException {
						if ("PRAGMA temp.synchronous = OFF".equals(sql)) probes.incrementAndGet();
						return super.prepareStatement(sql);
					}
					@Override public void commit() throws SQLException {
						// The commit takes effect, but its acknowledgment is lost.
						try (var statement = createStatement()) { statement.execute("COMMIT"); }
						throw new SQLException("acknowledgment lost");
					}
				};
			}
		};
		var database = Database.with(source, DatabaseType.SQLITE).build();
		database.query("CREATE TABLE entries (id INTEGER PRIMARY KEY)").execute();
		var outcome = database.transactionWithOutcome(() -> {
			database.query("INSERT INTO entries VALUES (1)").execute();
			assertThrows(DatabaseException.class, () -> database.query("INSERT OR ABORT INTO entries VALUES (1)").execute());
		});
		// SQLite refuses the rollback because the commit took effect. That does not mean SQLite ended the transaction earlier.
		assertEquals(TransactionResult.IN_DOUBT, outcome.getResult());
		var failure = outcome.getFailure().orElseThrow();
		assertEquals(List.of("Unable to roll back transaction"), List.of(failure.getSuppressed()).stream().map(Throwable::getMessage).toList());
		assertEquals(1, probes.get(), "only the commit's own check");
		assertEquals(List.of(1), ids(database));
	}

	@Test
	void coldConnectionUnderALockRollsBackWithoutCheckingFirst(@TempDir Path directory) throws SQLException {
		var url = "jdbc:sqlite:" + directory.resolve("entries.db");
		var probes = new AtomicInteger();
		var source = new SQLiteDataSource() {
			@Override public Connection getConnection() throws SQLException {
				return new JDBC4Connection(url, directory.resolve("entries.db").toString(), getConfig().toProperties()) {
					@Override public PreparedStatement prepareStatement(String sql) throws SQLException {
						if ("PRAGMA temp.synchronous = OFF".equals(sql)) probes.incrementAndGet();
						return super.prepareStatement(sql);
					}
				};
			}
		};
		source.setUrl(url);
		source.setBusyTimeout(50);
		var database = Database.with(source, DatabaseType.SQLITE).build();
		database.query("CREATE TABLE entries (id INTEGER PRIMARY KEY)").execute();
		try (var locker = DriverManager.getConnection(url); var lock = locker.createStatement()) {
			// In rollback-journal mode, this lock keeps each fresh connection from loading the schema, so a check would wait it out.
			lock.execute("BEGIN EXCLUSIVE");
			var escaped = database.transactionWithOutcome(() -> database.query("INSERT INTO entries VALUES (1)").execute());
			assertEquals(TransactionResult.ROLLED_BACK, escaped.getResult());
			assertTrue(assertInstanceOf(DatabaseException.class, escaped.getFailure().orElseThrow()).isTransient());

			var recovered = database.transactionWithOutcome(() -> {
				var transaction = database.currentTransaction().orElseThrow();
				for (int attempt = 0; attempt < 2; attempt++)
					assertTrue(assertThrows(DatabaseException.class,
							() -> transaction.withSavepoint(() -> database.query("INSERT INTO entries VALUES (1)").execute())).isTransient());
				transaction.setRollbackOnly(true);
			});
			assertEquals(TransactionResult.ROLLED_BACK, recovered.getResult());
			assertTrue(recovered.getFailure().isEmpty(), () -> String.valueOf(recovered.getFailure().orElse(null)));
			assertEquals(0, probes.get());
		}
		assertEquals(List.of(), ids(database));
	}

	@Test
	void checkThatFindsTheTransactionEndedRetiresAnEarlierBusyBlock(@TempDir Path directory) {
		var blockedBy = new AtomicReference<SQLiteErrorCode>();
		var database = databaseWithBlockableProbe(directory, blockedBy, new AtomicBoolean());
		var outcome = database.transactionWithOutcome(() -> {
			database.useRawConnection(SQLiteConnection.class, connection -> {
				try (var statement = connection.createStatement()) { statement.execute("COMMIT"); }
				return Optional.empty();
			});
			blockedBy.set(SQLiteErrorCode.SQLITE_BUSY);
			assertThrows(DatabaseException.class, () -> database.query("INSERT INTO entries VALUES (2)").execute());
			blockedBy.set(null);
			throw assertThrows(DatabaseException.class, () -> database.query("INSERT INTO entries VALUES (2)").execute());
		});
		assertEquals(TransactionResult.IN_DOUBT, outcome.getResult());
		assertEquals("SQLite ended the transaction before completion", outcome.getFailure().orElseThrow().getMessage());
		// The later check found the transaction ended, so completion sends no rollback that SQLite would refuse.
		assertEquals(List.of(), List.of(outcome.getFailure().orElseThrow().getSuppressed()));
	}

	@Test
	void failedSavepointRollbackLeavesTheTransactionRollbackOnly(@TempDir Path directory) {
		var source = new SQLiteDataSource();
		source.setUrl("jdbc:sqlite:" + directory.resolve("entries.db"));
		var database = Database.with(source, DatabaseType.SQLITE).build();
		database.query("CREATE TABLE entries (id INTEGER PRIMARY KEY)").execute();
		var outcome = database.transactionWithOutcome(() -> {
			var transaction = database.currentTransaction().orElseThrow();
			var savepoint = transaction.createSavepoint();
			database.query("INSERT INTO entries VALUES (1)").execute();
			database.query(COUNT_TO_1000).fetchStream(Long.class, numbers -> {
				numbers.iterator().next();
				// The pending interrupt also fails the rollback to the savepoint while the outer cursor is open.
				assertThrows(DatabaseException.class, () -> database.query(COUNT_TO_1000)
						.customize((context, statement) -> statement.cancel())
						.fetchList(Long.class));
				var failed = assertThrows(DatabaseException.class, () -> transaction.rollback(savepoint));
				assertEquals("Unable to roll back to savepoint", failed.getMessage());
				return null;
			});
			transaction.rollback(savepoint);
			database.query("INSERT INTO entries VALUES (2)").execute();
		});
		assertEquals(TransactionResult.ROLLED_BACK, outcome.getResult());
		assertTrue(outcome.getFailure().isEmpty(), () -> String.valueOf(outcome.getFailure().orElse(null)));
		assertEquals(List.of(), ids(database));
	}

	@Test
	void probeFailureWithAnotherResultCodeLatchesUntilCompletionRollsBack(@TempDir Path directory) throws IOException {
		// Only lock contention and a pending interrupt delay the check. Any other probe failure leaves continuity unknown, and
		// every later step is refused, so nothing runs before completion. The commit is refused too, and the rollback that
		// follows succeeds, which shows the transaction was still open.
		for (var code : Arrays.stream(SQLiteErrorCode.values())
				.filter(code -> code.code > 0 && code.code < 100 && !List.of(5, 6, 9).contains(code.code)).toList()) {
			var blockedBy = new AtomicReference<SQLiteErrorCode>();
			var database = databaseWithBlockableProbe(Files.createDirectory(directory.resolve(code.name())), blockedBy, new AtomicBoolean());
			var outcome = database.transactionWithOutcome(() -> {
				assertThrows(DatabaseException.class, () -> database.query("INSERT OR ABORT INTO entries VALUES (1)").execute());
				blockedBy.set(code);
				var refused = assertThrows(DatabaseException.class, () -> database.query("INSERT INTO entries VALUES (2)").execute());
				assertEquals("Cannot verify SQLite transaction continuity", refused.getMessage(), code.name());
				blockedBy.set(null);
				var stillRefused = assertThrows(DatabaseException.class, () -> database.query("INSERT INTO entries VALUES (2)").execute());
				assertEquals("Cannot verify SQLite transaction continuity", stillRefused.getMessage(), code.name());
			});
			assertEquals(TransactionResult.ROLLED_BACK, outcome.getResult(), code.name());
			assertEquals("Cannot verify SQLite transaction continuity", outcome.getFailure().orElseThrow().getMessage(), code.name());
			assertEquals(List.of(1), ids(database), code.name());
		}
	}

	@Test
	void completionRollbackSettlesAnEarlierInconclusiveCheckSoTheAttemptCanBeRetried(@TempDir Path directory) {
		var blockedBy = new AtomicReference<SQLiteErrorCode>();
		var database = databaseWithBlockableProbe(directory, blockedBy, new AtomicBoolean());
		var attempts = new AtomicInteger();
		var result = database.transactionWithRetry(RetryPolicy.ofMaxAttempts(2, RetryPolicy.Backoff.fixed(Duration.ZERO), failure -> true), () -> {
			database.query("INSERT INTO entries VALUES (2)").execute();
			assertThrows(DatabaseException.class, () -> database.query("INSERT OR ABORT INTO entries VALUES (1)").execute());
			if (attempts.incrementAndGet() == 1) {
				blockedBy.set(SQLiteErrorCode.SQLITE_NOMEM);
				var refused = assertThrows(DatabaseException.class, () -> database.query("INSERT INTO entries VALUES (3)").execute());
				blockedBy.set(null);
				throw refused;
			}
		});
		assertEquals(2, result.getAttemptCount());
		assertEquals("Cannot verify SQLite transaction continuity", result.getFailures().get(0).getMessage());
		assertEquals(TransactionResult.COMMITTED, result.getCompletion().getResult());
		assertEquals(List.of(1, 2), ids(database));

		var rollbackOnly = database.transactionWithOutcome(() -> {
			database.query("INSERT INTO entries VALUES (3)").execute();
			assertThrows(DatabaseException.class, () -> database.query("INSERT OR ABORT INTO entries VALUES (1)").execute());
			blockedBy.set(SQLiteErrorCode.SQLITE_IOERR);
			assertThrows(DatabaseException.class, () -> database.query("INSERT INTO entries VALUES (4)").execute());
			blockedBy.set(null);
			database.currentTransaction().orElseThrow().setRollbackOnly(true);
		});
		assertEquals(TransactionResult.ROLLED_BACK, rollbackOnly.getResult());
		assertTrue(rollbackOnly.getFailure().isEmpty(), () -> String.valueOf(rollbackOnly.getFailure().orElse(null)));
		assertEquals(List.of(1, 2), ids(database));
	}

	@Test
	void withoutTheListenerAnEarlierInconclusiveCheckStaysInDoubt(@TempDir Path directory) {
		// Without the native listener, a COMMIT and BEGIN sent as SQL text before the check would go unseen, so a successful
		// rollback cannot show that it rolled back the original transaction.
		var blockedBy = new AtomicReference<SQLiteErrorCode>();
		var database = databaseWithBlockableProbe(directory, blockedBy, new AtomicBoolean(), new AtomicInteger(), true);
		var outcome = database.transactionWithOutcome(() -> {
			database.query("INSERT INTO entries VALUES (2)").execute();
			assertThrows(DatabaseException.class, () -> database.query("INSERT OR ABORT INTO entries VALUES (1)").execute());
			blockedBy.set(SQLiteErrorCode.SQLITE_NOMEM);
			assertThrows(DatabaseException.class, () -> database.query("INSERT INTO entries VALUES (3)").execute());
			blockedBy.set(null);
			database.currentTransaction().orElseThrow().setRollbackOnly(true);
		});
		assertEquals(TransactionResult.IN_DOUBT, outcome.getResult());
		assertEquals("Cannot verify SQLite transaction continuity", outcome.getFailure().orElseThrow().getMessage());
		assertEquals(List.of(1), ids(database));
	}

	@Test
	void checkFailureAfterUnguardedJdbcLeavesTheOutcomeInDoubt(@TempDir Path directory) throws IOException {
		// The unguarded handle commits, the nested step's check fails, and the handle begins a new transaction. The completion
		// rollback then succeeds on that new transaction, which shows nothing about the first. A peer listener that throws
		// first can hide the commit from Pyranid's listener, and the check can fail in any way.
		List<Throwable> faults = List.of(new SQLiteException("[SQLITE_NOMEM] continuity probe failed", SQLiteErrorCode.SQLITE_NOMEM),
				new IllegalStateException("continuity probe failed"), new Error("continuity probe failed"));
		int shapes = 0;
		for (var connection : List.of("native", "native, commit hidden", "wrapper")) {
			for (var fault : faults) {
				for (boolean rollbackOnly : List.of(false, true)) {
					var shape = connection + ", " + fault.getClass().getSimpleName() + (rollbackOnly ? ", rollback-only" : ", escaped");
					var probeFault = new AtomicReference<Throwable>();
					var hideNextCommit = new AtomicBoolean();
					var database = databaseWithFaultyProbe(Files.createDirectory(directory.resolve("shape" + shapes++)), probeFault,
							connection.equals("wrapper"), hideNextCommit);
					Class<? extends Connection> unguarded = connection.equals("wrapper") ? WrappedConnection.class : SQLiteConnection.class;
					var outcome = database.transactionWithOutcome(() -> {
						database.query("INSERT INTO entries VALUES (2)").execute();
						database.useRawConnection(unguarded, raw -> {
							try (var statement = raw.createStatement()) {
								commit(statement, hideNextCommit, connection.endsWith("hidden"));
								probeFault.set(fault);
								var refused = assertThrows(Throwable.class, () -> database.query("INSERT INTO entries VALUES (3)").execute());
								// A commit the listener saw refuses the step before any check.
								if (connection.equals("native")) assertEquals(COMMITTED_EARLY, refused.getMessage(), shape);
								else assertTrue(refused == fault || refused.getCause() == fault
										|| List.of(refused.getSuppressed()).contains(fault), () -> shape + ": " + refused);
								probeFault.set(null);
								statement.execute("BEGIN");
							}
							return Optional.empty();
						});
						if (!rollbackOnly) throw new IllegalStateException("failed after the callback");
						database.currentTransaction().orElseThrow().setRollbackOnly(true);
					});
					assertEquals(TransactionResult.IN_DOUBT, outcome.getResult(), shape);
					assertEquals(List.of(1, 2), ids(database), shape);
				}
			}
		}
	}

	@Test
	void unguardedCommitBeforeARefusedCommitIsNotReplayed(@TempDir Path directory) throws IOException {
		// The callback commits, begins and writes again. A commit the listener saw refuses Pyranid's commit by itself. If the
		// commit went unseen, the failed check refuses it. Either way the rollback succeeds on the callback's transaction, so
		// the outcome must stay IN_DOUBT: the first write has already committed.
		var retryPolicy = RetryPolicy.ofMaxAttempts(2, RetryPolicy.Backoff.fixed(Duration.ZERO), failure -> {
			throw new AssertionError("An uncertain SQLite outcome reached the retry policy", failure);
		});
		int shapes = 0;
		for (var connection : List.of("native", "native, commit hidden", "wrapper")) {
			var probeFault = new AtomicReference<Throwable>();
			var hideNextCommit = new AtomicBoolean();
			var database = databaseWithFaultyProbe(Files.createDirectory(directory.resolve("shape" + shapes++)), probeFault,
					connection.equals("wrapper"), hideNextCommit);
			Class<? extends Connection> unguarded = connection.equals("wrapper") ? WrappedConnection.class : SQLiteConnection.class;
			var attempts = new AtomicInteger();
			var refusal = assertThrows(DatabaseException.class, () -> database.transactionWithRetry(retryPolicy, () -> {
				attempts.incrementAndGet();
				database.query("INSERT INTO entries VALUES (2)").execute();
				database.useRawConnection(unguarded, raw -> {
					try (var statement = raw.createStatement()) {
						commit(statement, hideNextCommit, connection.endsWith("hidden"));
						statement.execute("BEGIN");
						statement.execute("INSERT INTO entries VALUES (3)");
					}
					return Optional.empty();
				});
				probeFault.set(new SQLiteException("[SQLITE_NOMEM] continuity probe failed", SQLiteErrorCode.SQLITE_NOMEM));
			}));
			probeFault.set(null);
			assertEquals(connection.equals("native") ? COMMITTED_EARLY : "Cannot verify SQLite transaction continuity",
					refusal.getMessage(), connection);
			assertTrue(refusal.isTransactionOutcomeIndeterminate(), connection);
			assertEquals(1, attempts.get(), connection);
			assertEquals(List.of(1, 2), ids(database), connection);
		}
	}

	@Test
	void observedCommitRefusesTheNextStepWithoutAnyCheck(@TempDir Path directory) {
		// A check would fail here. The commit the listener saw already ended the transaction, so the next managed step, and
		// Pyranid's own commit, are refused without one, whether the commit came through Pyranid or an unguarded handle.
		var blockedBy = new AtomicReference<SQLiteErrorCode>(SQLiteErrorCode.SQLITE_NOMEM);
		var probes = new AtomicInteger();
		var database = databaseWithBlockableProbe(directory, blockedBy, new AtomicBoolean(), probes);
		for (var commit : List.of("managed", "unguarded")) {
			for (boolean rollbackOnly : List.of(false, true)) {
				var shape = commit + (rollbackOnly ? ", rollback-only" : ", escaped");
				database.query("DELETE FROM entries WHERE id = 2").execute();
				var outcome = database.transactionWithOutcome(() -> {
					database.query("INSERT INTO entries VALUES (2)").execute();
					if (commit.equals("managed")) {
						database.query("COMMIT").execute();
					} else {
						database.useRawConnection(SQLiteConnection.class, connection -> {
							try (var statement = connection.createStatement()) {
								statement.execute("COMMIT");
								statement.execute("BEGIN");
							}
							return Optional.empty();
						});
					}
					var refused = assertThrows(DatabaseException.class, () -> database.query("INSERT INTO entries VALUES (3)").execute());
					assertEquals(COMMITTED_EARLY, refused.getMessage(), shape);
					if (!rollbackOnly) throw refused;
					database.currentTransaction().orElseThrow().setRollbackOnly(true);
				});
				assertEquals(TransactionResult.IN_DOUBT, outcome.getResult(), shape);
				assertEquals(COMMITTED_EARLY, outcome.getFailure().orElseThrow().getMessage(), shape);
				assertEquals(0, probes.get(), shape);
				assertEquals(List.of(1, 2), ids(database), shape);
			}
		}
	}

	@Test
	void observedCommitRefusesSavepointRecoveryAfterAFailedCheck(@TempDir Path directory) {
		// A successful rollback to a savepoint can settle a failed check, but the commit ended the transaction that held it.
		var blockedBy = new AtomicReference<SQLiteErrorCode>();
		var probes = new AtomicInteger();
		var database = databaseWithBlockableProbe(directory, blockedBy, new AtomicBoolean(), probes);
		var refusals = new ArrayList<RuntimeException>();
		var outcome = database.transactionWithOutcome(() -> {
			var transaction = database.currentTransaction().orElseThrow();
			database.query("INSERT INTO entries VALUES (2)").execute();
			var savepoint = transaction.createSavepoint();
			database.useRawConnection(SQLiteConnection.class, connection -> {
				try (var statement = connection.createStatement()) {
					blockedBy.set(SQLiteErrorCode.SQLITE_NOMEM);
					var refused = assertThrows(DatabaseException.class, () -> database.query("INSERT INTO entries VALUES (3)").execute());
					assertEquals("Cannot verify SQLite transaction continuity", refused.getMessage());
					blockedBy.set(null);
					statement.execute("COMMIT");
					statement.execute("BEGIN");
				}
				return Optional.empty();
			});
			refusals.add(assertThrows(DatabaseException.class, () -> transaction.rollback(savepoint)));
			refusals.add(assertThrows(DatabaseException.class, () -> transaction.withSavepoint(() -> {})));
			transaction.setRollbackOnly(true);
		});
		assertEquals(TransactionResult.IN_DOUBT, outcome.getResult());
		var refusal = outcome.getFailure().orElseThrow();
		assertEquals(COMMITTED_EARLY, refusal.getMessage());
		for (var each : refusals) assertSame(refusal, each);
		assertEquals(1, probes.get());
		assertEquals(List.of(1, 2), ids(database));
	}

	@Test
	void withoutTheListenerAFailedCheckAfterUnguardedJdbcIsReportedOnce(@TempDir Path directory) {
		// The refused step already says why the outcome is uncertain, so the successful completion rollback adds nothing.
		var blockedBy = new AtomicReference<SQLiteErrorCode>();
		var database = databaseWithBlockableProbe(directory, blockedBy, new AtomicBoolean(), new AtomicInteger(), true);
		for (boolean rollbackOnly : List.of(false, true)) {
			var shape = rollbackOnly ? "rollback-only" : "escaped";
			var refusals = new ArrayList<RuntimeException>();
			var outcome = database.transactionWithOutcome(() -> {
				database.query("INSERT INTO entries VALUES (2)").execute();
				database.useRawConnection(WrappedConnection.class, connection -> {
					try (var statement = connection.createStatement()) {
						statement.executeQuery("SELECT 1").close();
					}
					return Optional.empty();
				});
				blockedBy.set(SQLiteErrorCode.SQLITE_NOMEM);
				var refused = assertThrows(DatabaseException.class, () -> database.query("INSERT INTO entries VALUES (3)").execute());
				blockedBy.set(null);
				refusals.add(refused);
				if (!rollbackOnly) throw refused;
				database.currentTransaction().orElseThrow().setRollbackOnly(true);
			});
			assertEquals(TransactionResult.IN_DOUBT, outcome.getResult(), shape);
			var refusal = outcome.getFailure().orElseThrow();
			assertEquals("Cannot verify SQLite transaction continuity", refusal.getMessage(), shape);
			if (!rollbackOnly) assertSame(refusals.get(0), refusal, shape);
			var suppressed = List.of(refusal.getSuppressed());
			assertEquals(1, suppressed.size(), suppressed::toString);
			assertEquals(SQLiteErrorCode.SQLITE_NOMEM.code, assertInstanceOf(SQLiteException.class, suppressed.get(0)).getErrorCode(), shape);
			assertEquals(List.of(1), ids(database), shape);
		}
	}

	@Test
	void rollbackDuringAnUnguardedCallbackLeavesTheOutcomeInDoubt(@TempDir Path directory) throws IOException {
		// After SQLite rolls back, the callback's writes autocommit. A peer listener that throws first hides such a commit
		// from Pyranid's listener, so the rollback during the callback is enough to keep the outcome in doubt.
		int shapes = 0;
		for (boolean rollbackOnly : List.of(false, true)) {
			var shape = rollbackOnly ? "rollback-only" : "escaped";
			var hideNextCommit = new AtomicBoolean();
			var database = databaseWithFaultyProbe(Files.createDirectory(directory.resolve("shape" + shapes++)),
					new AtomicReference<>(), false, hideNextCommit);
			var outcome = database.transactionWithOutcome(() -> {
				database.query("INSERT INTO entries VALUES (2)").execute();
				database.useRawConnection(SQLiteConnection.class, connection -> {
					try (var statement = connection.createStatement()) {
						statement.execute("ROLLBACK");
						hideNextCommit.set(true);
						// The write commits. The peer listener fails it before Pyranid's listener sees it.
						assertThrows(IllegalStateException.class, () -> statement.execute("INSERT INTO entries VALUES (3)"));
					}
					return Optional.empty();
				});
				if (!rollbackOnly) throw new IllegalStateException("failed after the callback");
				database.currentTransaction().orElseThrow().setRollbackOnly(true);
			});
			assertEquals(TransactionResult.IN_DOUBT, outcome.getResult(), shape);
			var failure = outcome.getFailure().orElseThrow();
			var unobserved = "Cannot establish that no work committed on the SQLite transaction connection";
			if (rollbackOnly) assertEquals(unobserved, failure.getMessage(), shape);
			else assertEquals(List.of(unobserved), Arrays.stream(failure.getSuppressed()).map(Throwable::getMessage).toList(), shape);
			assertEquals(List.of(1, 3), ids(database), shape);
		}
	}

	@Test
	void driverCallbackFailureOnTheGuardedHandleLeavesTheOutcomeInDoubt(@TempDir Path directory) throws IOException {
		// A peer listener that throws first hides the commit from Pyranid's listener, and SQLite runs the rest of the text, so
		// the next check finds the new transaction. The unchecked failure from the driver is what shows a commit may be unseen.
		var unobserved = "Cannot establish that no work committed on the SQLite transaction connection";
		var retryPolicy = RetryPolicy.ofMaxAttempts(2, RetryPolicy.Backoff.fixed(Duration.ZERO), failure -> true);
		int shapes = 0;
		for (var shape : List.of("escaped", "caught, later failure", "caught, rollback-only", "retried")) {
			var hideNextCommit = new AtomicBoolean();
			var database = databaseWithFaultyProbe(Files.createDirectory(directory.resolve("shape" + shapes++)),
					new AtomicReference<>(), false, hideNextCommit);
			var attempts = new AtomicInteger();
			TransactionalOperation attempt = () -> {
				database.query("INSERT INTO entries VALUES (2)").execute();
				attempts.incrementAndGet();
				TransactionalOperation commitAndBegin = () -> database.useRawConnection(connection -> {
					try (var statement = connection.createStatement()) {
						hideNextCommit.set(true);
						statement.executeUpdate("COMMIT; BEGIN");
					}
					return Optional.empty();
				});
				if (shape.equals("escaped") || shape.equals("retried")) {
					commitAndBegin.perform();
				} else {
					var failure = assertThrows(DatabaseException.class, commitAndBegin::perform);
					assertEquals("peer commit listener failed", failure.getCause().getMessage(), shape);
					database.query("INSERT INTO entries VALUES (3)").execute();
					if (shape.equals("caught, later failure")) throw new IllegalStateException("failed after the callback");
					database.currentTransaction().orElseThrow().setRollbackOnly(true);
				}
			};
			if (shape.equals("retried")) {
				var failure = assertThrows(DatabaseException.class, () -> database.transactionWithRetry(retryPolicy, attempt));
				assertTrue(failure.isTransactionOutcomeIndeterminate(), shape);
				assertEquals(List.of(unobserved), Arrays.stream(failure.getSuppressed()).map(Throwable::getMessage).toList(), shape);
			} else {
				var outcome = database.transactionWithOutcome(attempt);
				assertEquals(TransactionResult.IN_DOUBT, outcome.getResult(), shape);
				var failure = outcome.getFailure().orElseThrow();
				if (shape.equals("caught, rollback-only")) assertEquals(unobserved, failure.getMessage(), shape);
				else assertEquals(List.of(unobserved), Arrays.stream(failure.getSuppressed()).map(Throwable::getMessage).toList(), shape);
			}
			assertEquals(1, attempts.get(), shape);
			assertEquals(List.of(1, 2), ids(database), shape);
		}
	}

	@Test
	void driverCallbackFailureBeforeAFailedCheckIsReportedOnce(@TempDir Path directory) {
		// The failed check already explains why the outcome is uncertain, so the successful completion rollback adds nothing.
		var probeFault = new AtomicReference<Throwable>();
		var hideNextCommit = new AtomicBoolean();
		var database = databaseWithFaultyProbe(directory, probeFault, false, hideNextCommit);
		var probeFailure = new SQLiteException("[SQLITE_NOMEM] continuity probe failed", SQLiteErrorCode.SQLITE_NOMEM);
		var outcome = database.transactionWithOutcome(() -> {
			database.query("INSERT INTO entries VALUES (2)").execute();
			assertThrows(DatabaseException.class, () -> database.useRawConnection(connection -> {
				try (var statement = connection.createStatement()) {
					hideNextCommit.set(true);
					statement.executeUpdate("COMMIT; BEGIN");
				}
				return Optional.empty();
			}));
			probeFault.set(probeFailure);
			var refused = assertThrows(DatabaseException.class, () -> database.query("INSERT INTO entries VALUES (3)").execute());
			probeFault.set(null);
			throw refused;
		});
		assertEquals(TransactionResult.IN_DOUBT, outcome.getResult());
		var refusal = outcome.getFailure().orElseThrow();
		assertEquals("Cannot verify SQLite transaction continuity", refusal.getMessage());
		assertEquals(List.of(probeFailure), List.of(refusal.getSuppressed()));
		assertEquals(List.of(1, 2), ids(database));
	}

	@Test
	void driverCallbackFailureBeforeAnImplicitRollbackIsExplained(@TempDir Path directory) {
		// SQLite's rollback discards only the transaction the text began, so the completion says why it shows nothing.
		var hideNextCommit = new AtomicBoolean();
		var database = databaseWithFaultyProbe(directory, new AtomicReference<>(), false, hideNextCommit);
		var outcome = database.transactionWithOutcome(() -> {
			database.query("INSERT INTO entries VALUES (2)").execute();
			assertThrows(DatabaseException.class, () -> database.useRawConnection(connection -> {
				try (var statement = connection.createStatement()) {
					hideNextCommit.set(true);
					statement.executeUpdate("COMMIT; BEGIN");
				}
				return Optional.empty();
			}));
			database.query("INSERT INTO entries VALUES (3)").execute();
			assertThrows(DatabaseException.class, () -> database.query("INSERT OR ROLLBACK INTO entries VALUES (1)").execute());
			throw new IllegalStateException("failed after the rollback");
		});
		assertEquals(TransactionResult.IN_DOUBT, outcome.getResult());
		var failure = outcome.getFailure().orElseThrow();
		assertEquals("failed after the rollback", failure.getMessage());
		assertEquals(List.of("Cannot establish that no work committed on the SQLite transaction connection"),
				Arrays.stream(failure.getSuppressed()).map(Throwable::getMessage).toList());
		assertEquals(List.of(1, 2), ids(database));
	}

	@FunctionalInterface
	private interface UpdateOfSqlText {
		void run(java.sql.Statement statement) throws SQLException;
	}

	@Test
	void callbackFailureOnAnyUpdateOfSqlTextLeavesTheOutcomeInDoubt(@TempDir Path directory) throws IOException {
		// Every String overload of executeUpdate and executeLargeUpdate that Xerial supports, with or without a generated-keys
		// flag, runs the whole text. Without the listener Pyranid sees no commit at all, and an Error or a checked exception
		// other than a SQLException hides a commit as well as a RuntimeException does.
		var unobserved = "Cannot establish that no work committed on the SQLite transaction connection";
		var calls = new java.util.LinkedHashMap<String, UpdateOfSqlText>();
		calls.put("executeUpdate", statement -> statement.executeUpdate("COMMIT; BEGIN"));
		calls.put("executeLargeUpdate", statement -> statement.executeLargeUpdate("COMMIT; BEGIN"));
		calls.put("executeUpdate with generated keys",
				statement -> statement.executeUpdate("COMMIT; BEGIN", java.sql.Statement.RETURN_GENERATED_KEYS));
		calls.put("executeLargeUpdate with generated keys",
				statement -> statement.executeLargeUpdate("COMMIT; BEGIN", java.sql.Statement.RETURN_GENERATED_KEYS));
		int cases = 0;
		for (var call : calls.entrySet()) {
			for (var peer : List.of("unchecked", "unchecked without the listener", "error", "checked")) {
				var shape = call.getKey() + ", " + peer;
				Throwable peerFailure = switch (peer) {
					case "error" -> new AssertionError("peer commit listener failed");
					case "checked" -> new IOException("peer commit listener failed");
					default -> new IllegalStateException("peer commit listener failed");
				};
				var hideNextCommit = new AtomicBoolean();
				var database = databaseWithFaultyProbe(Files.createDirectory(directory.resolve("case" + cases++)),
						new AtomicReference<>(), peer.contains("without"), hideNextCommit, () -> peerFailure, new AtomicReference<>());
				var outcome = database.transactionWithOutcome(() -> {
					database.query("INSERT INTO entries VALUES (2)").execute();
					var failure = assertThrows(Throwable.class, () -> database.useRawConnection(connection -> {
						try (var statement = connection.createStatement()) {
							hideNextCommit.set(true);
							call.getValue().run(statement);
						}
						return Optional.empty();
					}));
					// A checked failure the method does not declare reaches the caller inside UndeclaredThrowableException.
					Throwable cause = failure;
					while (cause != null && cause != peerFailure) cause = cause.getCause();
					assertSame(peerFailure, cause, shape);
					database.currentTransaction().orElseThrow().setRollbackOnly(true);
				});
				assertEquals(TransactionResult.IN_DOUBT, outcome.getResult(), shape);
				assertEquals(unobserved, outcome.getFailure().orElseThrow().getMessage(), shape);
				assertEquals(List.of(1, 2), ids(database), shape);
			}
		}
	}

	@Test
	void uncheckedFailureOfACallThatRunsOneStatementKeepsTheRetry(@TempDir Path directory) {
		// Only an update of SQL text can begin again after a commit it hid. Any other call that hid one leaves no transaction,
		// which the next check or the completion rollback finds, so its unchecked failure does not cost the retry.
		var file = directory.resolve("entries.db").toString();
		var failNextUpdate = new AtomicBoolean();
		var source = new SQLiteDataSource() {
			@Override public Connection getConnection() throws SQLException {
				var connection = new JDBC4Connection("jdbc:sqlite:" + file, file, new Properties());
				connection.addUpdateListener((type, schema, table, rowId) -> {
					if (failNextUpdate.getAndSet(false)) throw new IllegalStateException("update listener failed");
				});
				return connection;
			}
		};
		var database = Database.with(source, DatabaseType.SQLITE).build();
		database.query("CREATE TABLE entries (id INTEGER PRIMARY KEY)").execute();
		database.query("INSERT INTO entries VALUES (1)").execute();
		var retryPolicy = RetryPolicy.ofMaxAttempts(2, RetryPolicy.Backoff.fixed(Duration.ZERO), failure -> true);
		var attempts = new AtomicInteger();
		database.transactionWithRetry(retryPolicy, () -> {
			database.query("INSERT INTO entries VALUES (2)").execute();
			failNextUpdate.set(attempts.incrementAndGet() == 1);
			database.useRawConnection(connection -> {
				try (var statement = connection.prepareStatement("INSERT INTO entries VALUES (3)")) {
					statement.executeUpdate();
				}
				return Optional.empty();
			});
		});
		assertEquals(2, attempts.get());
		assertEquals(List.of(1, 2, 3), ids(database));

		var outcome = database.transactionWithOutcome(() -> {
			database.query("INSERT INTO entries VALUES (4)").execute();
			var failure = assertThrows(DatabaseException.class, () -> database.useRawConnection(connection -> {
				try (var statement = connection.createStatement()) {
					failNextUpdate.set(true);
					statement.execute("INSERT INTO entries VALUES (5)");
				}
				return Optional.empty();
			}));
			assertEquals("update listener failed", failure.getCause().getMessage());
			database.currentTransaction().orElseThrow().setRollbackOnly(true);
		});
		assertEquals(TransactionResult.ROLLED_BACK, outcome.getResult());
		assertTrue(outcome.getFailure().isEmpty());
		assertEquals(List.of(1, 2, 3), ids(database));

		// SQLite's own report on an update of SQL text is a SQLException, and it does not cost the retry either.
		var failedScript = database.transactionWithOutcome(() -> {
			database.query("INSERT INTO entries VALUES (4)").execute();
			var failure = assertThrows(DatabaseException.class, () -> database.useRawConnection(connection -> {
				try (var statement = connection.createStatement()) {
					statement.executeUpdate("INSERT INTO entries VALUES (5); INSERT INTO entries VALUES (1)");
				}
				return Optional.empty();
			}));
			assertInstanceOf(SQLException.class, failure.getCause());
			database.currentTransaction().orElseThrow().setRollbackOnly(true);
		});
		assertEquals(TransactionResult.ROLLED_BACK, failedScript.getResult());
		assertTrue(failedScript.getFailure().isEmpty());
		assertEquals(List.of(1, 2, 3), ids(database));
	}

	@Test
	void uncheckedRollbackFailureAfterAnObservedCommitKeepsTheRefusal(@TempDir Path directory) throws IOException {
		// A listener that fails the completion rollback does not change what committed, as with a driver failure. Without an
		// observed commit its failure is reported as is, and an Error always propagates.
		var committed = "SQLite committed the transaction before completion";
		int shapes = 0;
		for (var shape : List.of("escaped", "rollback-only", "no commit", "error")) {
			var nextRollbackFailure = new AtomicReference<Throwable>();
			var database = databaseWithFaultyProbe(Files.createDirectory(directory.resolve("shape" + shapes++)),
					new AtomicReference<>(), false, new AtomicBoolean(), () -> new IllegalStateException("unused"), nextRollbackFailure);
			Throwable rollbackFailure = shape.equals("error") ? new AssertionError("peer rollback listener failed")
					: new IllegalStateException("peer rollback listener failed");
			TransactionalOperation attempt = () -> {
				database.query("INSERT INTO entries VALUES (2)").execute();
				if (!shape.equals("no commit")) database.useRawConnection(connection -> {
					try (var statement = connection.createStatement()) {
						statement.executeUpdate("COMMIT; BEGIN");
					}
					return Optional.empty();
				});
				nextRollbackFailure.set(rollbackFailure);
				if (shape.equals("escaped")) throw new IllegalStateException("failed after the commit");
				database.currentTransaction().orElseThrow().setRollbackOnly(true);
			};
			if (shape.equals("error")) {
				assertSame(rollbackFailure, assertThrows(AssertionError.class, () -> database.transactionWithOutcome(attempt)), shape);
				assertEquals(List.of(1, 2), ids(database), shape);
				continue;
			}
			var outcome = database.transactionWithOutcome(attempt);
			assertEquals(TransactionResult.IN_DOUBT, outcome.getResult(), shape);
			assertNull(nextRollbackFailure.get(), shape);
			var failure = outcome.getFailure().orElseThrow();
			if (shape.equals("no commit")) {
				assertSame(rollbackFailure, failure, shape);
				assertEquals(List.of(1), ids(database), shape);
				continue;
			}
			var refusal = shape.equals("escaped") ? failure.getSuppressed()[0] : failure;
			if (shape.equals("escaped")) {
				assertEquals("failed after the commit", failure.getMessage(), shape);
				assertEquals(1, failure.getSuppressed().length, shape);
			}
			assertEquals(committed, refusal.getMessage(), shape);
			assertEquals(List.of(rollbackFailure), List.of(refusal.getSuppressed()), shape);
			assertEquals(List.of(1, 2), ids(database), shape);
		}
	}

	private static void commit(java.sql.Statement statement, AtomicBoolean hideNextCommit, boolean hide) {
		hideNextCommit.set(hide);
		try {
			statement.execute("COMMIT");
			assertFalse(hide, "the peer listener did not fail the commit");
		} catch (Exception failure) {
			// The commit took effect. The peer listener failed it before Pyranid's listener saw it.
			assertTrue(hide, () -> "unexpected commit failure: " + failure);
		}
	}

	@Test
	void rollbackWhoseFollowingBeginIsBlockedReportsItsOwnFailure(@TempDir Path directory) throws SQLException, IOException {
		// Xerial's rollback() runs ROLLBACK and then BEGIN IMMEDIATE. A writer that takes the lock in between makes that BEGIN
		// fail after the rollback has succeeded: SQLITE_BUSY across connections, SQLITE_LOCKED within a shared cache.
		for (var code : List.of(SQLiteErrorCode.SQLITE_BUSY, SQLiteErrorCode.SQLITE_LOCKED)) {
			boolean sharedCache = code == SQLiteErrorCode.SQLITE_LOCKED;
			var file = Files.createDirectory(directory.resolve(code.name())).resolve("entries.db").toString();
			var url = "jdbc:sqlite:" + file;
			var probes = new AtomicInteger();
			var armed = new AtomicBoolean();
			try (var peer = DriverManager.getConnection(url, (sharedCache ? sharedCacheConfig() : new SQLiteConfig()).toProperties());
					 var peerStatement = peer.createStatement()) {
				var source = new SQLiteDataSource() {
					@Override public Connection getConnection() throws SQLException {
						var config = sharedCache ? sharedCacheConfig() : new SQLiteConfig();
						config.setBusyTimeout(50);
						config.setTransactionMode(SQLiteConfig.TransactionMode.IMMEDIATE);
						var connection = new JDBC4Connection(url, file, config.toProperties()) {
							@Override public PreparedStatement prepareStatement(String sql) throws SQLException {
								if ("PRAGMA temp.synchronous = OFF".equals(sql)) probes.incrementAndGet();
								return super.prepareStatement(sql);
							}
						};
						connection.addCommitListener(new SQLiteCommitListener() {
							@Override public void onCommit() {}
							@Override public void onRollback() {
								if (!armed.getAndSet(false)) return;
								try {
									peerStatement.execute("BEGIN IMMEDIATE");
								} catch (SQLException failure) {
									throw new AssertionError(failure);
								}
							}
						});
						// Hide the driver connection. With Pyranid's listener installed, its own ROLLBACK marks the transaction
						// rolled back and no check would run, so only a hidden listener shows which failures are explained.
						return hidingNativeConnection(connection);
					}
				};
				var database = Database.with(source, DatabaseType.SQLITE).build();
				database.query("CREATE TABLE entries (id INTEGER PRIMARY KEY)").execute();
				for (boolean rollbackOnly : List.of(false, true)) {
					var shape = code.name() + (rollbackOnly ? ", rollback-only" : ", escaped");
					var primary = new IllegalStateException("application failure");
					var outcome = database.transactionWithOutcome(() -> {
						database.query("INSERT INTO entries VALUES (1)").execute();
						probes.set(0);
						armed.set(true);
						if (!rollbackOnly) throw primary;
						database.currentTransaction().orElseThrow().setRollbackOnly(true);
					});
					peerStatement.execute("ROLLBACK");
					// SQLite did not end the transaction early, so no check runs to say it did.
					assertEquals(TransactionResult.IN_DOUBT, outcome.getResult(), shape);
					assertEquals(0, probes.get(), shape);
					var failure = rollbackOnly ? outcome.getFailure().orElseThrow() : List.of(primary.getSuppressed()).stream()
							.filter(suppressed -> suppressed instanceof DatabaseException).findFirst().orElseThrow();
					assertEquals("Unable to roll back transaction", failure.getMessage(), shape);
					assertEquals(code.code, assertInstanceOf(SQLiteException.class, failure.getCause()).getErrorCode(), shape);
					assertEquals(List.of(), ids(database), shape);
				}
			}
		}
	}

	@Test
	void onlyAMissingTransactionReportIsExplained() {
		for (var code : SQLiteErrorCode.values()) {
			if (code.code <= 0 || code.code >= 256) continue;
			assertEquals(code.code == 1, SqliteRollbackMonitor.mayReportMissingTransaction(new SQLiteException("rollback failed", code)),
					code.name());
		}
		assertTrue(SqliteRollbackMonitor.mayReportMissingTransaction(new SQLException("database in auto-commit mode")));
		assertTrue(SqliteRollbackMonitor.mayReportMissingTransaction(new SQLException("wrapper failure", "S1000", 5)));
	}

	@Test
	void refusedRollbackAfterAManagedCommitIsExplainedAndRecordedAsFailed(@TempDir Path directory) throws IOException {
		// The listener's commit explains the refused rollback. Behind a wrapper, a check after the refusal explains it.
		for (boolean hide : List.of(false, true)) {
			assertRefusedRollbackAfterAManagedCommitIsExplained(Files.createDirectory(directory.resolve(hide ? "wrapper" : "native")), hide);
		}
	}

	private static void assertRefusedRollbackAfterAManagedCommitIsExplained(Path directory, boolean hide) {
		var file = directory.resolve("entries.db").toString();
		var probes = new AtomicInteger();
		var source = new SQLiteDataSource() {
			@Override public Connection getConnection() throws SQLException {
				Connection connection = new JDBC4Connection("jdbc:sqlite:" + file, file, new Properties()) {
					@Override public PreparedStatement prepareStatement(String sql) throws SQLException {
						if ("PRAGMA temp.synchronous = OFF".equals(sql)) probes.incrementAndGet();
						return super.prepareStatement(sql);
					}
				};
				return hide ? hidingNativeConnection(connection) : connection;
			}
		};
		List<String> rollbacks = new ArrayList<>();
		var collector = new MetricsCollector() {
			@Override public void didRollbackPhysicalTransaction(Transaction tx, DatabaseType type, Duration duration) {
				rollbacks.add("rolled back");
			}
			@Override public void didFailToRollbackPhysicalTransaction(Transaction tx, DatabaseType type, Duration duration, Throwable failure) {
				rollbacks.add("failed: " + failure.getMessage());
			}
		};
		var database = Database.with(source, DatabaseType.SQLITE).metricsCollector(collector).build();
		database.query("CREATE TABLE entries (id INTEGER PRIMARY KEY)").execute();
		var outcome = database.transactionWithOutcome(() -> {
			database.query("INSERT INTO entries VALUES (1)").execute();
			// A statement that succeeds requires no check, so nothing checks until the rollback fails.
			database.query("COMMIT").execute();
			probes.set(0);
			database.currentTransaction().orElseThrow().setRollbackOnly(true);
		});
		assertEquals(TransactionResult.IN_DOUBT, outcome.getResult());
		var refusal = outcome.getFailure().orElseThrow();
		assertEquals(hide ? "SQLite ended the transaction before completion" : COMMITTED_EARLY, refusal.getMessage());
		var rollbackFailure = List.of(refusal.getSuppressed()).stream()
				.filter(suppressed -> "Unable to roll back transaction".equals(suppressed.getMessage()))
				.findFirst().orElseThrow(() -> new AssertionError(List.of(refusal.getSuppressed())));
		assertTrue(rollbackFailure.getCause().getMessage().contains("no transaction is active"), rollbackFailure.getCause().getMessage());
		assertEquals(hide ? 1 : 0, probes.get());
		assertEquals(List.of("failed: Unable to roll back transaction"), rollbacks);
		assertEquals(List.of(1), ids(database));
	}

	@Test
	void unguardedAutocommitIsExplainedWhenTheDriverRefusesTheRollback(@TempDir Path directory) throws IOException {
		for (boolean hide : List.of(false, true)) {
			var database = databaseWithShortBusyTimeout("jdbc:sqlite:"
					+ Files.createDirectory(directory.resolve(hide ? "wrapper" : "native")).resolve("entries.db"), hide);
			Class<? extends Connection> unguarded = hide ? WrappedConnection.class : SQLiteConnection.class;
			var outcome = database.transactionWithOutcome(() -> {
				database.query("INSERT INTO entries VALUES (1)").execute();
				database.useRawConnection(unguarded, connection -> {
					connection.setAutoCommit(true); // Commits the transaction.
					return Optional.empty();
				});
				database.currentTransaction().orElseThrow().setRollbackOnly(true);
			});
			// Xerial refuses the rollback with a plain SQLException, without asking SQLite. The listener saw the commit. Behind a
			// wrapper, the check explains it.
			assertUnguardedAutocommitExplained(database, outcome, hide);
		}
	}

	private static void assertUnguardedAutocommitExplained(Database database, TransactionOutcome<Void> outcome, boolean hide) {
		assertEquals(TransactionResult.IN_DOUBT, outcome.getResult());
		var refusal = outcome.getFailure().orElseThrow();
		assertEquals(hide ? "SQLite ended the transaction before completion" : COMMITTED_EARLY, refusal.getMessage());
		var rollbackFailure = List.of(refusal.getSuppressed()).stream()
				.filter(suppressed -> "Unable to roll back transaction".equals(suppressed.getMessage()))
				.findFirst().orElseThrow(() -> new AssertionError(List.of(refusal.getSuppressed())));
		assertEquals("database in auto-commit mode", rollbackFailure.getCause().getMessage());
		assertEquals(List.of(1), ids(database));
	}

	@Test
	void busyFirstStatementOnAFreshConnectionRollsBackAndRetries(@TempDir Path directory) throws SQLException {
		var url = "jdbc:sqlite:" + directory.resolve("entries.db");
		var database = databaseWithShortBusyTimeout(url);
		try (var locker = DriverManager.getConnection(url); var lock = locker.createStatement()) {
			// In rollback-journal mode, this lock also keeps a fresh connection from loading the schema.
			lock.execute("BEGIN EXCLUSIVE");
			var outcome = database.transactionWithOutcome(() -> database.query("SELECT count(*) FROM entries").fetchObject(Long.class));
			assertEquals(TransactionResult.ROLLED_BACK, outcome.getResult());
			assertTrue(assertInstanceOf(DatabaseException.class, outcome.getFailure().orElseThrow()).isTransient());

			var attempts = new AtomicInteger();
			var result = database.transactionWithRetry(
					RetryPolicy.ofMaxAttempts(3, RetryPolicy.Backoff.fixed(Duration.ofMillis(1)), DatabaseException::isTransient), () -> {
						if (attempts.incrementAndGet() == 2) lock.execute("COMMIT");
						database.query("INSERT INTO entries VALUES (1)").execute();
					});
			assertEquals(2, result.getAttemptCount());
			assertTrue(result.getFailures().get(0).isTransient());
		}
		assertEquals(List.of(1), ids(database));
	}

	@Test
	void inTransactionRetryAfterBusyContinuesOnceTheLockClears(@TempDir Path directory) throws SQLException {
		var url = "jdbc:sqlite:" + directory.resolve("entries.db");
		var database = databaseWithShortBusyTimeout(url);
		try (var locker = DriverManager.getConnection(url); var lock = locker.createStatement()) {
			lock.execute("BEGIN EXCLUSIVE");
			var outcome = database.transactionWithOutcome(() -> {
				var busy = assertThrows(DatabaseException.class, () -> database.query("INSERT INTO entries VALUES (1)").execute());
				assertTrue(busy.isTransient());
				// The lock still blocks the continuity check, so Pyranid refuses this insert before it runs.
				var refused = assertThrows(DatabaseException.class, () -> database.query("INSERT INTO entries VALUES (1)").execute());
				assertEquals(PENDING_CHECK, refused.getMessage());
				assertTrue(refused.isTransient());
				lock.execute("COMMIT");
				database.query("INSERT INTO entries VALUES (1)").execute();
			});
			assertEquals(TransactionResult.COMMITTED, outcome.getResult());
		}
		assertEquals(List.of(1), ids(database));
	}

	@Test
	void pendingInterruptDelaysTheCheckUntilTheOuterCursorCloses(@TempDir Path directory) {
		var source = new SQLiteDataSource();
		source.setUrl("jdbc:sqlite:" + directory.resolve("entries.db"));
		var database = Database.with(source, DatabaseType.SQLITE).build();
		database.query("CREATE TABLE entries (id INTEGER PRIMARY KEY)").execute();
		var outcome = database.transactionWithOutcome(() -> {
			database.query("INSERT INTO entries VALUES (1)").execute();
			database.query(COUNT_TO_1000).fetchStream(Long.class, numbers -> {
				var iterator = numbers.iterator();
				assertEquals(1L, iterator.next());
				// Cancelling a nested statement leaves SQLite's interrupt pending while the outer cursor is active.
				assertThrows(DatabaseException.class, () -> database.query(COUNT_TO_1000)
						.customize((context, statement) -> statement.cancel())
						.fetchList(Long.class));
				var refused = assertThrows(DatabaseException.class, () -> database.query("SELECT 1").fetchObject(Integer.class));
				assertEquals(PENDING_CHECK, refused.getMessage());
				assertEquals(SQLiteErrorCode.SQLITE_INTERRUPT, assertInstanceOf(SQLiteException.class, refused.getCause()).getResultCode());
				return null;
			});
			database.query("INSERT INTO entries VALUES (2)").execute();
		});

		assertEquals(TransactionResult.COMMITTED, outcome.getResult());
		assertEquals(List.of(1, 2), ids(database));
	}

	@Test
	void pendingInterruptAfterInsertReturningRanRefusesTheNextRowAndKeepsTheInsert(@TempDir Path directory) {
		var source = new SQLiteDataSource();
		source.setUrl("jdbc:sqlite:" + directory.resolve("entries.db"));
		var database = Database.with(source, DatabaseType.SQLITE).build();
		database.query("CREATE TABLE entries (id INTEGER PRIMARY KEY)").execute();
		database.query("INSERT INTO entries VALUES (1)").execute();
		var refused = new AtomicReference<DatabaseException>();
		var outcome = database.transactionWithOutcome(() -> {
			database.query("INSERT INTO entries VALUES (2), (3) RETURNING id").fetchStream(Integer.class, inserted -> {
				var iterator = inserted.iterator();
				iterator.next();
				// SQLite applied the whole insert at its first step. The pending interrupt blocks the check before the next row.
				assertThrows(DatabaseException.class, () -> database.query(COUNT_TO_1000)
						.customize((context, statement) -> statement.cancel())
						.fetchList(Long.class));
				refused.set(assertThrows(DatabaseException.class, iterator::next));
				return null;
			});
			assertEquals(List.of(1, 2, 3), ids(database));
			throw refused.get();
		});

		assertEquals(PENDING_CHECK, refused.get().getMessage());
		assertEquals(SQLiteErrorCode.SQLITE_INTERRUPT, assertInstanceOf(SQLiteException.class, refused.get().getCause()).getResultCode());
		assertFalse(refused.get().isTransient());
		assertEquals(TransactionResult.ROLLED_BACK, outcome.getResult());
		assertEquals(List.of(1), ids(database));
	}

	@Test
	void blockedCheckBeforeALaterBatchChunkKeepsTheEarlierChunk(@TempDir Path directory) {
		var blockedBy = new AtomicReference<SQLiteErrorCode>();
		var database = databaseWithBlockableProbe(directory, blockedBy, new AtomicBoolean());
		// The second chunk is full in the first batch and a trailing partial chunk in the second.
		for (var batch : List.of(List.of(2, 3, 4, 5), List.of(2, 3, 4))) {
			var refused = new AtomicReference<DatabaseException>();
			var outcome = database.transactionWithOutcome(() -> {
				// Inside unguarded JDBC, every managed step checks continuity, including the check before each chunk.
				database.useRawConnection(SQLiteConnection.class, connection -> {
					blockProbeAfter(connection, 3, blockedBy);
					refused.set(assertThrows(DatabaseException.class, () -> database.query("INSERT INTO entries VALUES (block_after(:id))")
							.batchChunkSize(2)
							.executeBatch(batch.stream().map(id -> Map.<String, Object>of("id", id)).toList())));
					return Optional.empty();
				});
				blockedBy.set(null);
				assertEquals(List.of(1, 2, 3), ids(database));
				throw refused.get();
			});

			assertEquals(PENDING_CHECK, refused.get().getMessage());
			assertTrue(refused.get().isTransient());
			assertEquals(TransactionResult.ROLLED_BACK, outcome.getResult());
			assertEquals(List.of(1), ids(database));
		}
	}

	@Test
	void blockedCheckBeforeGeneratedKeysKeepsTheInsert(@TempDir Path directory) {
		var blockedBy = new AtomicReference<SQLiteErrorCode>();
		var database = databaseWithBlockableProbe(directory, blockedBy, new AtomicBoolean());
		var refused = new AtomicReference<DatabaseException>();
		var outcome = database.transactionWithOutcome(() -> {
			database.useRawConnection(SQLiteConnection.class, connection -> {
				blockProbeAfter(connection, 2, blockedBy);
				refused.set(assertThrows(DatabaseException.class, () -> database.query("INSERT INTO entries VALUES (block_after(:id))")
						.bind("id", 2)
						.executeReturningGeneratedKey(Long.class)));
				return Optional.empty();
			});
			blockedBy.set(null);
			assertEquals(List.of(1, 2), ids(database));
			throw refused.get();
		});

		assertEquals(PENDING_CHECK, refused.get().getMessage());
		assertEquals(TransactionResult.ROLLED_BACK, outcome.getResult());
		assertEquals(List.of(1), ids(database));
	}

	@Test
	void savepointRecoveryWithABlockedCheckContinuesOnceTheLockClears(@TempDir Path directory) throws SQLException {
		assertSavepointRecoveryWithABlockedCheck("jdbc:sqlite:" + directory.resolve("native.db"), false);
		assertSavepointRecoveryWithABlockedCheck("jdbc:sqlite:" + directory.resolve("opaque.db"), true);
	}

	private static void assertSavepointRecoveryWithABlockedCheck(String url, boolean hideNativeConnection) throws SQLException {
		var database = databaseWithShortBusyTimeout(url, hideNativeConnection);
		try (var locker = DriverManager.getConnection(url); var lock = locker.createStatement()) {
			lock.execute("BEGIN EXCLUSIVE");
			var outcome = database.transactionWithOutcome(() -> {
				var transaction = database.currentTransaction().orElseThrow();
				var busy = assertThrows(DatabaseException.class,
						() -> transaction.withSavepoint(() -> database.query("INSERT INTO entries VALUES (1)").execute()));
				assertTrue(busy.isTransient());
				// The rollback to the savepoint ran even though the lock still blocked the check.
				assertEquals(List.of(), List.of(busy.getSuppressed()));
				lock.execute("COMMIT");
				database.query("INSERT INTO entries VALUES (2)").execute();
			});
			assertEquals(TransactionResult.COMMITTED, outcome.getResult(), () -> String.valueOf(outcome.getFailure().orElse(null)));
		}
		assertEquals(List.of(2), ids(database));
	}

	@Test
	void blockedCheckAfterUnguardedJdbcEndedTheTransactionStaysInDoubtAndIsNotReplayed(@TempDir Path directory)
			throws SQLException, IOException {
		// A commit the listener saw refuses Pyranid's commit without a check, so the lock cannot delay it. Behind a wrapper the
		// commit goes unseen and the blocked check refuses Pyranid's commit.
		for (boolean hide : List.of(false, true))
			assertBlockedCheckAfterUnguardedJdbcEndedTheTransaction(Files.createDirectory(directory.resolve(hide ? "wrapper" : "native")), hide);
	}

	private static void assertBlockedCheckAfterUnguardedJdbcEndedTheTransaction(Path directory, boolean hide) throws SQLException {
		var url = "jdbc:sqlite:" + directory.resolve("entries.db");
		var database = databaseWithShortBusyTimeout(url, hide);
		Class<? extends Connection> unguarded = hide ? WrappedConnection.class : SQLiteConnection.class;
		var attempts = new AtomicInteger();
		try (var locker = DriverManager.getConnection(url); var lock = locker.createStatement()) {
			var thrown = assertThrows(DatabaseException.class, () -> database.transactionWithRetry(
					RetryPolicy.ofMaxAttempts(3, RetryPolicy.Backoff.fixed(Duration.ofMillis(1)), DatabaseException::isTransient), () -> {
						attempts.incrementAndGet();
						database.query("INSERT INTO entries VALUES (1)").execute();
						database.useRawConnection(unguarded, connection -> {
							try (var statement = connection.createStatement()) {
								// COMMIT makes the insert durable. After VACUUM, the next check must reload the schema.
								statement.execute("COMMIT");
								statement.execute("VACUUM");
							}
							return Optional.empty();
						});
						lock.execute("BEGIN EXCLUSIVE");
					}));
			lock.execute("COMMIT");

			assertEquals(1, attempts.get());
			assertEquals(hide ? PENDING_CHECK : COMMITTED_EARLY, thrown.getMessage());
			assertTrue(thrown.isTransactionOutcomeIndeterminate());
			// SQLite refused the completion rollback, so it cannot settle the check.
			var rollbackFailure = List.of(thrown.getSuppressed()).stream()
					.filter(suppressed -> "Unable to roll back transaction".equals(suppressed.getMessage()))
					.findFirst().orElseThrow();
			assertTrue(rollbackFailure.getCause().getMessage().contains("cannot rollback - no transaction is active"));
		}
		assertEquals(List.of(1), ids(database));
	}

	@Test
	void sharedCacheLockDelaysTheCheckUntilTheOtherConnectionCommits(@TempDir Path directory) throws SQLException {
		var url = "jdbc:sqlite:" + directory.resolve("entries.db");
		var database = sharedCacheDatabase(url);
		try (var other = sharedCacheConfig().createConnection(url); var lock = other.createStatement()) {
			var outcome = database.transactionWithOutcome(() -> {
				// Shared-cache locks are table locks. Touching no table here leaves the other connection free to lock them all.
				database.query("SELECT 1").fetchObject(Integer.class);
				lock.execute("BEGIN EXCLUSIVE");
				var locked = assertThrows(DatabaseException.class, () -> database.query("INSERT INTO entries VALUES (1)").execute());
				assertTrue(locked.isTransient());
				var refused = assertThrows(DatabaseException.class, () -> database.query("INSERT INTO entries VALUES (1)").execute());
				assertEquals(PENDING_CHECK, refused.getMessage());
				assertEquals(SQLiteErrorCode.SQLITE_LOCKED.code, assertInstanceOf(SQLiteException.class, refused.getCause()).getErrorCode());
				assertTrue(refused.isTransient());
				lock.execute("COMMIT");
				database.query("INSERT INTO entries VALUES (1)").execute();
			});
			assertEquals(TransactionResult.COMMITTED, outcome.getResult(), () -> String.valueOf(outcome.getFailure().orElse(null)));
		}
		assertEquals(List.of(1), ids(database));
	}

	@Test
	void sharedCacheLockThatAlsoBlocksTheCompletionRollbackLeavesTheOutcomeInDoubt(@TempDir Path directory) throws SQLException {
		var url = "jdbc:sqlite:" + directory.resolve("entries.db");
		var database = sharedCacheDatabase(url);
		try (var other = sharedCacheConfig().createConnection(url); var lock = other.createStatement()) {
			var outcome = database.transactionWithOutcome(() -> {
				database.query("SELECT 1").fetchObject(Integer.class);
				lock.execute("BEGIN EXCLUSIVE");
				database.query("INSERT INTO entries VALUES (1)").execute();
			});
			lock.execute("COMMIT");

			assertEquals(TransactionResult.IN_DOUBT, outcome.getResult());
			var rollbackFailure = List.of(outcome.getFailure().orElseThrow().getSuppressed()).stream()
					.filter(suppressed -> "Unable to roll back transaction".equals(suppressed.getMessage()))
					.findFirst().orElseThrow();
			assertEquals(SQLiteErrorCode.SQLITE_LOCKED.code, assertInstanceOf(SQLException.class, rollbackFailure.getCause()).getErrorCode());
		}
		assertEquals(List.of(), ids(database));
	}

	@Test
	void hikariColdConnectionRollsBackPhysicallyAndRetries(@TempDir Path directory) throws SQLException {
		var file = directory.resolve("entries.db").toString();
		var url = "jdbc:sqlite:" + file;
		try (var setup = DriverManager.getConnection(url); var statement = setup.createStatement()) {
			statement.execute("CREATE TABLE entries (id INTEGER PRIMARY KEY)");
		}
		var rollbacks = new AtomicInteger();
		var source = new SQLiteDataSource() {
			@Override public Connection getConnection() throws SQLException {
				var settings = new SQLiteConfig();
				settings.setBusyTimeout(50);
				return new JDBC4Connection(url, file, settings.toProperties()) {
					@Override public void rollback() throws SQLException {
						rollbacks.incrementAndGet();
						super.rollback();
					}
				};
			}
		};
		var config = new HikariConfig();
		config.setDataSource(source);
		config.setMaximumPoolSize(1);
		// The pool opens its only connection while the lock is held, so that connection has not loaded the schema.
		config.setMinimumIdle(0);
		try (var pool = new HikariDataSource(config); var locker = DriverManager.getConnection(url); var lock = locker.createStatement()) {
			var database = Database.with(pool, DatabaseType.SQLITE).build();
			lock.execute("BEGIN EXCLUSIVE");
			var outcome = database.transactionWithOutcome(() -> {
				var busy = assertThrows(DatabaseException.class, () -> database.query("INSERT INTO entries VALUES (1)").execute());
				var refused = assertThrows(DatabaseException.class, () -> database.query("INSERT INTO entries VALUES (1)").execute());
				assertEquals(PENDING_CHECK, refused.getMessage());
				throw busy;
			});
			// The lock still blocked the check, so the result rests on the rollback that reached the driver.
			assertEquals(TransactionResult.ROLLED_BACK, outcome.getResult());
			assertEquals(1, rollbacks.get());

			var attempts = new AtomicInteger();
			var result = database.transactionWithRetry(
					RetryPolicy.ofMaxAttempts(3, RetryPolicy.Backoff.fixed(Duration.ofMillis(1)), DatabaseException::isTransient), () -> {
						if (attempts.incrementAndGet() == 2) lock.execute("COMMIT");
						database.query("INSERT INTO entries VALUES (1)").execute();
					});
			assertEquals(2, result.getAttemptCount());
			assertEquals(TransactionResult.COMMITTED, result.getCompletion().getResult());
			assertEquals(2, rollbacks.get());

			// The pooled connection came back in autocommit mode with no transaction open.
			try (var pooled = pool.getConnection(); var statement = pooled.createStatement()) {
				assertTrue(pooled.getAutoCommit());
				statement.execute("BEGIN IMMEDIATE");
				statement.execute("ROLLBACK");
			}
			assertEquals(List.of(1), ids(database));
		}
	}

	private static void blockProbeAfter(SQLiteConnection connection, int id, AtomicReference<SQLiteErrorCode> blockedBy)
			throws SQLException {
		Function.create(connection, "block_after", new Function() {
			@Override protected void xFunc() throws SQLException {
				if (value_int(0) == id) blockedBy.set(SQLiteErrorCode.SQLITE_BUSY);
				result(value_int(0));
			}
		});
	}

	private static Database databaseWithShortBusyTimeout(String url) {
		return databaseWithShortBusyTimeout(url, false);
	}

	private static SQLiteConfig sharedCacheConfig() {
		var config = new SQLiteConfig();
		config.setOpenMode(SQLiteOpenMode.SHAREDCACHE);
		return config;
	}

	private static Database sharedCacheDatabase(String url) {
		var source = new SQLiteDataSource(sharedCacheConfig());
		source.setUrl(url);
		var database = Database.with(source, DatabaseType.SQLITE).build();
		database.query("CREATE TABLE entries (id INTEGER PRIMARY KEY)").execute();
		return database;
	}

	private static Database databaseWithShortBusyTimeout(String url, boolean hideNativeConnection) {
		var source = new SQLiteDataSource() {
			@Override public Connection getConnection() throws SQLException {
				Connection connection = super.getConnection();
				return hideNativeConnection ? hidingNativeConnection(connection) : connection;
			}
		};
		source.setUrl(url);
		source.setBusyTimeout(50);
		var database = Database.with(source, DatabaseType.SQLITE).build();
		database.query("CREATE TABLE entries (id INTEGER PRIMARY KEY)").execute();
		return database;
	}

	private interface WrappedConnection extends Connection {}

	/** Stands in for a pool wrapper that hides Xerial's connection, so Pyranid cannot install its rollback listener. */
	private static Connection hidingNativeConnection(Connection connection) {
		return (Connection) Proxy.newProxyInstance(WrappedConnection.class.getClassLoader(), new Class<?>[]{WrappedConnection.class},
				(proxy, method, args) -> {
					if (method.getName().equals("unwrap")) throw new SQLException("Driver connection hidden");
					if (method.getName().equals("isWrapperFor")) return false;
					try {
						return method.invoke(connection, args);
					} catch (InvocationTargetException failure) {
						throw failure.getCause();
					}
				});
	}

	/** A peer commit listener comes first in Xerial's dispatch and, when armed, fails the next commit before Pyranid sees it. */
	private static Database databaseWithFaultyProbe(Path directory, AtomicReference<Throwable> probeFault,
			boolean hideNativeConnection, AtomicBoolean hideNextCommit) {
		return databaseWithFaultyProbe(directory, probeFault, hideNativeConnection, hideNextCommit,
				() -> new IllegalStateException("peer commit listener failed"), new AtomicReference<>());
	}

	/** As above, with the peer's commit failure chosen by the caller, and a failure it throws from the next rollback. */
	private static Database databaseWithFaultyProbe(Path directory, AtomicReference<Throwable> probeFault,
			boolean hideNativeConnection, AtomicBoolean hideNextCommit, Supplier<Throwable> peerFailure,
			AtomicReference<Throwable> nextRollbackFailure) {
		var file = directory.resolve("entries.db").toString();
		var source = new SQLiteDataSource() {
			@Override public Connection getConnection() throws SQLException {
				var connection = new JDBC4Connection("jdbc:sqlite:" + file, file, new Properties()) {
					@Override public PreparedStatement prepareStatement(String sql) throws SQLException {
						Throwable fault = probeFault.get();
						if (fault != null && "PRAGMA temp.synchronous = OFF".equals(sql)) {
							if (fault instanceof SQLException failure) throw failure;
							if (fault instanceof RuntimeException failure) throw failure;
							throw (Error) fault;
						}
						return super.prepareStatement(sql);
					}
				};
				connection.addCommitListener(new SQLiteCommitListener() {
					// Xerial dispatches from a HashSet snapshot. Register in its first bucket, before the managed listener.
					@Override public int hashCode() { return 0; }
					@Override public void onCommit() {
						if (hideNextCommit.getAndSet(false)) throw SqliteRollbackMonitorIT.<RuntimeException>sneaky(peerFailure.get());
					}
					@Override public void onRollback() {
						Throwable failure = nextRollbackFailure.getAndSet(null);
						if (failure != null) throw SqliteRollbackMonitorIT.<RuntimeException>sneaky(failure);
					}
				});
				return hideNativeConnection ? hidingNativeConnection(connection) : connection;
			}
		};
		var database = Database.with(source, DatabaseType.SQLITE).build();
		database.query("CREATE TABLE entries (id INTEGER PRIMARY KEY)").execute();
		database.query("INSERT INTO entries VALUES (1)").execute();
		return database;
	}

	/** Throws any failure, checked or not, as a listener written in Kotlin can. */
	@SuppressWarnings("unchecked")
	private static <T extends Throwable> T sneaky(Throwable failure) throws T {
		throw (T) failure;
	}

	private static Database databaseWithBlockableProbe(Path directory, AtomicReference<SQLiteErrorCode> blockedBy,
			AtomicBoolean failRollback) {
		return databaseWithBlockableProbe(directory, blockedBy, failRollback, new AtomicInteger());
	}

	private static Database databaseWithBlockableProbe(Path directory, AtomicReference<SQLiteErrorCode> blockedBy,
			AtomicBoolean failRollback, AtomicInteger probes) {
		return databaseWithBlockableProbe(directory, blockedBy, failRollback, probes, false);
	}

	private static Database databaseWithBlockableProbe(Path directory, AtomicReference<SQLiteErrorCode> blockedBy,
			AtomicBoolean failRollback, AtomicInteger probes, boolean hideNativeConnection) {
		var file = directory.resolve("entries.db").toString();
		var source = new SQLiteDataSource() {
			@Override public Connection getConnection() throws SQLException {
				Connection connection = new JDBC4Connection("jdbc:sqlite:" + file, file, new Properties()) {
					@Override public PreparedStatement prepareStatement(String sql) throws SQLException {
						if ("PRAGMA temp.synchronous = OFF".equals(sql)) {
							probes.incrementAndGet();
							SQLiteErrorCode blocked = blockedBy.get();
							if (blocked != null) throw new SQLiteException("[" + blocked.name() + "] continuity probe blocked", blocked);
						}
						return super.prepareStatement(sql);
					}
					@Override public void rollback() throws SQLException {
						if (failRollback.get()) throw new SQLException("rollback failed");
						super.rollback();
					}
				};
				return hideNativeConnection ? hidingNativeConnection(connection) : connection;
			}
		};
		var database = Database.with(source, DatabaseType.SQLITE).build();
		database.query("CREATE TABLE entries (id INTEGER PRIMARY KEY)").execute();
		database.query("INSERT INTO entries VALUES (1)").execute();
		return database;
	}

	private static List<Integer> ids(Database database) {
		return database.query("SELECT id FROM entries ORDER BY id").fetchList(Integer.class);
	}
}
