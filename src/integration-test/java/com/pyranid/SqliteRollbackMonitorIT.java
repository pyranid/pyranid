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

import static org.junit.jupiter.api.Assertions.*;

class SqliteRollbackMonitorIT {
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

		assertEquals(TransactionResult.IN_DOUBT, outcome.getResult());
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
			assertEquals(List.of(1), database.query("SELECT id FROM entries ORDER BY id").fetchList(Integer.class));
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
	void completionRollbackChecksAgainUnlessABusyLockBlockedTheLatestCheck(@TempDir Path directory) {
		var blockedBy = new AtomicReference<SQLiteErrorCode>();
		var probes = new AtomicInteger();
		var database = databaseWithBlockableProbe(directory, blockedBy, new AtomicBoolean(), probes);
		// Under a real busy lock, checking again would wait out the busy timeout, so the physical rollback settles the check.
		// A shared-cache lock or a pending interrupt fails the check at once, so completion checks again.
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
				int checksBeforeCompletion = refusal.startsWith("caught") ? 2 : 1;
				assertEquals(checksBeforeCompletion + (code == SQLiteErrorCode.SQLITE_BUSY ? 0 : 1), probes.get(), shape);
				assertEquals(List.of(1), ids(database), shape);
			}
		}
	}

	@Test
	void completionChecksAgainOnceABlockedCheckHasCleared(@TempDir Path directory) {
		var blockedBy = new AtomicReference<SQLiteErrorCode>();
		var database = databaseWithBlockableProbe(directory, blockedBy, new AtomicBoolean());
		// A later successful check, or a rollback to a savepoint, retires the blocked check. A later failure is checked again.
		for (boolean clearedBySavepoint : List.of(false, true)) {
			var later = new AtomicReference<DatabaseException>();
			var outcome = database.transactionWithOutcome(() -> {
				var transaction = database.currentTransaction().orElseThrow();
				var savepoint = transaction.createSavepoint();
				assertThrows(DatabaseException.class, () -> database.query("INSERT OR ABORT INTO entries VALUES (1)").execute());
				blockedBy.set(SQLiteErrorCode.SQLITE_BUSY);
				if (clearedBySavepoint) transaction.rollback(savepoint);
				else assertThrows(DatabaseException.class, () -> database.query("INSERT INTO entries VALUES (2)").execute());
				blockedBy.set(null);
				database.query("INSERT INTO entries VALUES (2)").execute();
				later.set(assertThrows(DatabaseException.class, () -> database.query("INSERT OR ABORT INTO entries VALUES (1)").execute()));
				blockedBy.set(SQLiteErrorCode.SQLITE_NOMEM);
				throw later.get();
			});
			blockedBy.set(null);
			assertEquals(TransactionResult.IN_DOUBT, outcome.getResult(), clearedBySavepoint ? "savepoint" : "later check");
			assertSame(later.get(), outcome.getFailure().orElseThrow(), clearedBySavepoint ? "savepoint" : "later check");
		}
		assertEquals(List.of(1), ids(database));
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
	void probeFailureWithAnotherResultCodeStillLatches(@TempDir Path directory) throws IOException {
		// Only lock contention and a pending interrupt delay the check. Any other probe failure leaves continuity unknown.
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
			assertEquals(TransactionResult.IN_DOUBT, outcome.getResult(), code.name());
		}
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
	void blockedCheckAfterUnguardedJdbcEndedTheTransactionStaysInDoubtAndIsNotReplayed(@TempDir Path directory) throws SQLException {
		var url = "jdbc:sqlite:" + directory.resolve("entries.db");
		var database = databaseWithShortBusyTimeout(url);
		var attempts = new AtomicInteger();
		try (var locker = DriverManager.getConnection(url); var lock = locker.createStatement()) {
			var thrown = assertThrows(DatabaseException.class, () -> database.transactionWithRetry(
					RetryPolicy.ofMaxAttempts(3, RetryPolicy.Backoff.fixed(Duration.ofMillis(1)), DatabaseException::isTransient), () -> {
						attempts.incrementAndGet();
						database.query("INSERT INTO entries VALUES (1)").execute();
						database.useRawConnection(SQLiteConnection.class, connection -> {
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
			assertEquals(PENDING_CHECK, thrown.getMessage());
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

	private static Database databaseWithBlockableProbe(Path directory, AtomicReference<SQLiteErrorCode> blockedBy,
			AtomicBoolean failRollback) {
		return databaseWithBlockableProbe(directory, blockedBy, failRollback, new AtomicInteger());
	}

	private static Database databaseWithBlockableProbe(Path directory, AtomicReference<SQLiteErrorCode> blockedBy,
			AtomicBoolean failRollback, AtomicInteger probes) {
		var file = directory.resolve("entries.db").toString();
		var source = new SQLiteDataSource() {
			@Override public Connection getConnection() throws SQLException {
				return new JDBC4Connection("jdbc:sqlite:" + file, file, new Properties()) {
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
