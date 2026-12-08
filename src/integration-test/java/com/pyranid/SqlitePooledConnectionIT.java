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
import org.sqlite.jdbc4.JDBC4Connection;
import org.sqlite.jdbc4.JDBC4Statement;

import javax.sql.DataSource;
import java.io.PrintWriter;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;
import java.util.logging.Logger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Xerial's {@code abort()} does nothing, so a connection that Pyranid cannot restore the usual way goes back to its pool as
 * it is. These tests check that the next transaction on a pooled connection still begins one, and that a completion whose
 * outcome SQLite shows is reported as such when Xerial then fails to begin the next transaction.
 */
class SqlitePooledConnectionIT {
	private static final String NOT_TRANSACTIONAL = "SQLite has no transaction open on a connection acquired with autocommit disabled";
	private static final String UNVERIFIED = "Cannot verify that SQLite has a transaction open on a connection acquired with autocommit disabled";
	private static final String RESET_FAILED = "Unable to reset the SQLite connection's transaction state";

	private enum ImplicitRollback {
		OR_ROLLBACK("INSERT OR ROLLBACK INTO entries VALUES (1)"),
		CONFLICT_CLAUSE("INSERT INTO codes VALUES ('taken')"),
		RAISE("INSERT INTO guarded VALUES (99)"),
		// The function interrupts its own statement. SQLite notices at the next row and rolls the transaction back.
		INTERRUPT("INSERT INTO entries WITH RECURSIVE s(n) AS (SELECT 100 UNION ALL SELECT n + 1 FROM s WHERE n < 200) "
				+ "SELECT n FROM s WHERE interrupt_now() = 0");

		private final String sql;

		ImplicitRollback(String sql) { this.sql = sql; }
	}

	@Test
	void implicitRollbackLeavesThePooledConnectionReadyForTheNextTransaction(@TempDir Path directory) throws Exception {
		for (ImplicitRollback trigger : ImplicitRollback.values()) {
			try (var fixture = new Fixture(directory.resolve(trigger.name()), new Options())) {
				var database = fixture.database;
				var outcome = database.transactionWithOutcome(() -> {
					// A read marks Hikari's commit state dirty, so its close() sends a rollback that SQLite rejects.
					database.query("SELECT count(*) FROM entries").fetchObject(Long.class);
					database.query("INSERT INTO entries VALUES (2)").execute();
					database.query(trigger.sql).execute();
				});
				assertEquals(TransactionResult.ROLLED_BACK, outcome.getResult(), trigger.name());
				assertEquals(0, outcome.getFailure().orElseThrow().getSuppressed().length, trigger.name());
				fixture.assertPooledConnectionIdle(true);
				fixture.assertNextTransactionsAreAtomic(trigger.name());
			}
		}
	}

	@Test
	void retryReplaysOnTheResetConnection(@TempDir Path directory) throws Exception {
		var options = new Options();
		try (var fixture = new Fixture(directory, options)) {
			var database = fixture.database;
			var attempts = new AtomicInteger();
			var failure = assertThrows(DatabaseException.class, () -> database.transactionWithRetry(
					RetryPolicy.ofMaxAttempts(2, RetryPolicy.Backoff.fixed(Duration.ZERO), retried -> attempts.get() == 1), () -> {
						int attempt = attempts.incrementAndGet();
						database.query("SELECT count(*) FROM entries").fetchObject(Long.class);
						database.query("INSERT INTO entries VALUES (" + (attempt + 1) + ")").execute();
						// The first attempt ends in an implicit rollback, the second in an ordinary failure that is not retried.
						database.query((attempt == 1 ? "INSERT OR ROLLBACK" : "INSERT") + " INTO entries VALUES (1)").execute();
					}));
			assertEquals(2, attempts.get());
			// The second attempt began and ran in a transaction on the same connection, so its row rolled back with it.
			assertTrue(failure.getMessage().contains("UNIQUE constraint failed: entries.id"), failure.getMessage());
			assertEquals(List.of(), options.phases);
			assertEquals(List.of(1), fixture.durableIds());
			assertEquals(1, fixture.physical.size());
		}
	}

	@Test
	void busyBeginLeavesThePooledConnectionUsable(@TempDir Path directory) throws Exception {
		// Under another connection's BEGIN EXCLUSIVE, a connection that has not read the schema yet cannot read it, so the reset
		// must not need the schema. Hikari's default validation, Xerial's isValid(), reads it. This test query does not, so the
		// pooled connection stays cold, as under a pool that does not validate, and its first transaction fails to begin.
		for (var mode : List.of(SQLiteConfig.TransactionMode.IMMEDIATE, SQLiteConfig.TransactionMode.EXCLUSIVE)) {
			var options = new Options().mode(mode).pool(config -> config.setConnectionTestQuery("PRAGMA busy_timeout"));
			try (var fixture = new Fixture(directory.resolve(mode.name()), options);
					 var locker = DriverManager.getConnection(fixture.url); var lock = locker.createStatement()) {
				var database = fixture.database;
				lock.execute("BEGIN " + mode.name());
				// Xerial sets its JDBC autocommit flag to false before the BEGIN fails, and Hikari's proxy never records it.
				var outcome = database.transactionWithOutcome(() -> { database.query("INSERT INTO entries VALUES (2)").execute(); });
				lock.execute("ROLLBACK");
				assertEquals(TransactionResult.ROLLED_BACK, outcome.getResult(), mode.name());
				assertEquals(List.of(MetricsCollector.PhysicalTransactionBeginFailurePhase.SET_AUTOCOMMIT_FALSE), options.phases, mode.name());
				var failure = assertInstanceOf(DatabaseException.class, outcome.getFailure().orElseThrow());
				assertTrue(failure.isTransient(), mode.name());
				assertEquals(0, failure.getSuppressed().length, mode.name());
				fixture.assertPooledConnectionIdle(true);
				fixture.assertNextTransactionsAreAtomic(mode.name());
			}
		}
	}

	@Test
	void explicitReadOnlyBusyBeginLeavesThePooledConnectionUsable(@TempDir Path directory) throws Exception {
		// Under explicit_readonly, Xerial refuses to change the read-only setting once a statement has run in the transaction,
		// so restoring the setting after the reset must find none counted.
		var options = new Options().mode(SQLiteConfig.TransactionMode.IMMEDIATE).driver(settings -> settings.setExplicitReadOnly(true));
		try (var fixture = new Fixture(directory, options);
				 var locker = DriverManager.getConnection(fixture.url); var lock = locker.createStatement()) {
			var database = fixture.database;
			// Hikari's validation ran a statement, which Xerial counts, while autocommit was on. The begin forgets it.
			assertTrue(fixture.physical.get(0).isFirstStatementExecuted());
			lock.execute("BEGIN IMMEDIATE");
			var outcome = database.transactionWithOutcome(TransactionOptions.withReadOnly(true).build(),
					() -> database.query("SELECT count(*) FROM entries").fetchObject(Long.class).orElseThrow());
			lock.execute("ROLLBACK");
			assertEquals(TransactionResult.ROLLED_BACK, outcome.getResult());
			assertEquals(List.of(MetricsCollector.PhysicalTransactionBeginFailurePhase.SET_AUTOCOMMIT_FALSE), options.phases);
			assertEquals(0, outcome.getFailure().orElseThrow().getSuppressed().length);
			assertFalse(fixture.physical.get(0).isClosed());
			assertFalse(fixture.physical.get(0).isReadOnly());
			fixture.assertPooledConnectionIdle(true);
			fixture.assertNextTransactionsAreAtomic("explicit read-only");
		}
	}

	@Test
	void explicitReadOnlyImplicitRollbackLeavesXerialReadyForTheNextTransaction(@TempDir Path directory) throws Exception {
		// Under explicit_readonly in DEFERRED mode, Xerial upgrades a transaction with BEGIN IMMEDIATE at its first read-write
		// statement, and refuses to once a statement has run in it. Its rollback() forgets that one ran. So must the reset, or
		// the next read-write transaction fails at its first statement.
		try (var fixture = new Fixture(directory, new Options().driver(settings -> settings.setExplicitReadOnly(true)))) {
			var database = fixture.database;
			// Hikari's validation ran a statement while autocommit was on, and the begin forgets it, so the upgrade is allowed.
			assertTrue(fixture.physical.get(0).isFirstStatementExecuted());
			var outcome = database.transactionWithOutcome(() -> {
				database.query("SELECT count(*) FROM entries").fetchObject(Long.class);
				database.query("INSERT INTO entries VALUES (2)").execute();
				database.query("INSERT OR ROLLBACK INTO entries VALUES (1)").execute();
			});
			assertEquals(TransactionResult.ROLLED_BACK, outcome.getResult());
			var failure = outcome.getFailure().orElseThrow();
			assertTrue(failure.getMessage().contains("UNIQUE constraint failed: entries.id"), failure.getMessage());
			assertEquals(0, failure.getSuppressed().length);
			assertFalse(fixture.physical.get(0).isFirstStatementExecuted());
			fixture.assertPooledConnectionIdle(true);
			fixture.assertNextTransactionsAreAtomic("explicit read-only upgrade");
		}
	}

	@Test
	void resetRecordsTheDeferredTransactionItBegins(@TempDir Path directory) throws Exception {
		// A refused begin leaves Hikari's commit state clean, so the pool hands the reset's transaction to the next borrower as
		// it is. Xerial must record it as DEFERRED: under explicit_readonly, its first read-write statement then takes the write
		// lock with BEGIN IMMEDIATE, as the configured mode asks.
		var options = new Options().mode(SQLiteConfig.TransactionMode.IMMEDIATE)
				.driver(settings -> settings.setExplicitReadOnly(true)).pool(config -> config.setAutoCommit(false));
		try (var fixture = new Fixture(directory, options);
				 var other = DriverManager.getConnection(fixture.url); var probe = other.createStatement()) {
			var database = fixture.database;
			options.faults.failSql("PRAGMA temp.synchronous", new IllegalStateException("check failed"));
			var refused = database.transactionWithOutcome(() -> { database.query("INSERT INTO entries VALUES (2)").execute(); });
			options.faults.failSql(null, null);
			assertEquals(TransactionResult.ROLLED_BACK, refused.getResult());
			assertEquals(List.of(MetricsCollector.PhysicalTransactionBeginFailurePhase.CHECK_SQLITE_TRANSACTION), options.phases);
			var driver = fixture.physical.get(0);
			assertEquals(SQLiteConfig.TransactionMode.DEFERRED, driver.getCurrentTransactionMode());
			assertFalse(driver.isFirstStatementExecuted());
			probe.execute("PRAGMA busy_timeout = 0");
			var locked = database.transactionWithOutcome(() -> {
				database.query("SELECT count(*) FROM entries").fetchObject(Long.class);
				// The first statement, a read, took the write lock.
				var busy = assertThrows(SQLException.class, () -> probe.execute("BEGIN IMMEDIATE"));
				assertTrue(busy.getMessage().startsWith("[SQLITE_BUSY]"), busy.getMessage());
			});
			assertEquals(TransactionResult.COMMITTED, locked.getResult());
			fixture.assertPooledConnectionIdle(false);
			fixture.assertNextTransactionsAreAtomic("deferred reset");
		}
	}

	@Test
	void explicitReadOnlyUpgradeThatFailsLeavesThePooledConnectionUsable(@TempDir Path directory) throws Exception {
		// Xerial commits the DEFERRED transaction before its BEGIN IMMEDIATE, so a BEGIN IMMEDIATE that fails on a lock leaves
		// its JDBC autocommit setting false and SQLite without a transaction. Behind a wrapper that hides Xerial, the reset
		// runs through JDBC, where Xerial's PreparedStatement would attempt the same upgrade again and fail the same way.
		for (var shape : List.of("exposed", "hidden", "another listener")) {
			boolean hidden = shape.equals("hidden");
			var options = new Options().driver(settings -> settings.setExplicitReadOnly(true));
			if (hidden) options.wrapper(pool -> new TranslatingDataSource(pool, true));
			try (var fixture = new Fixture(directory.resolve(shape.replace(' ', '-')), options);
					 var locker = DriverManager.getConnection(fixture.url); var lock = locker.createStatement()) {
				var database = fixture.database;
				if (hidden) fixture.forgetValidationStatement();
				// A listener that throws before Pyranid's would hide a commit from it, so any other listener leaves it unsure.
				if (shape.equals("another listener")) fixture.physical.get(0).addCommitListener(new SQLiteCommitListener() {
					@Override public void onCommit() {}

					@Override public void onRollback() {}
				});
				lock.execute("BEGIN IMMEDIATE");
				var outcome = database.transactionWithOutcome(() -> { database.query("INSERT INTO entries VALUES (2)").execute(); });
				lock.execute("ROLLBACK");
				var failure = outcome.getFailure().orElseThrow();
				assertTrue(failure.getMessage().contains("[SQLITE_BUSY]"), failure.getMessage());
				if (!shape.equals("exposed")) {
					// Without Xerial's listener, or with another one, Pyranid cannot tell Xerial's commit of the empty transaction
					// from a commit of work.
					assertEquals(TransactionResult.IN_DOUBT, outcome.getResult(), shape);
					assertEquals(List.of("SQLite ended the transaction before completion"),
							Arrays.stream(failure.getSuppressed()).map(Throwable::getMessage).toList(), shape);
				} else {
					// The listener saw no commit and no rollback, so the transaction ended with nothing written.
					assertEquals(TransactionResult.ROLLED_BACK, outcome.getResult(), shape);
					assertTrue(assertInstanceOf(DatabaseException.class, failure).isTransient(), shape);
					assertEquals(0, failure.getSuppressed().length, shape);
				}
				assertFalse(fixture.physical.get(0).isClosed(), shape);
				assertEquals(List.of(1), fixture.durableIds(), shape);
				fixture.assertPooledConnectionIdle(true);
				database.query("INSERT INTO entries VALUES (5)").execute();
				assertEquals(List.of(1, 5), fixture.durableIds(), shape);
				fixture.assertNextTransactionsAreAtomic(shape);
			}
		}
	}

	@Test
	void explicitReadOnlyUpgradeThatMeetsALockIsRetried(@TempDir Path directory) throws Exception {
		// The transaction ended with nothing written, so the outcome is known and a retry replays it, on either kind of pool.
		for (boolean autoCommit : new boolean[]{true, false}) {
			var options = new Options().driver(settings -> settings.setExplicitReadOnly(true)).pool(config -> config.setAutoCommit(autoCommit));
			var shape = autoCommit ? "autocommit pool" : "manual pool";
			try (var fixture = new Fixture(directory.resolve(String.valueOf(autoCommit)), options);
					 var locker = DriverManager.getConnection(fixture.url); var lock = locker.createStatement()) {
				var database = fixture.database;
				// On a manual pool, Hikari's validation at creation upgraded the transaction Xerial keeps open, and the connection
				// holds the write lock until a transaction ends it.
				if (!autoCommit) database.transaction(() -> { database.query("SELECT count(*) FROM entries").fetchObject(Long.class); });
				var attempts = new AtomicInteger();
				var retried = new ArrayList<DatabaseException>();
				database.transactionWithRetry(RetryPolicy.ofMaxAttempts(2, RetryPolicy.Backoff.fixed(Duration.ZERO), failure -> {
					retried.add(failure);
					return true;
				}), () -> {
					if (attempts.incrementAndGet() == 1) {
						lock.execute("BEGIN IMMEDIATE");
						try {
							database.query("INSERT INTO entries VALUES (2)").execute();
						} finally {
							lock.execute("ROLLBACK");
						}
					} else {
						database.query("INSERT INTO entries VALUES (2)").execute();
					}
				});
				assertEquals(2, attempts.get(), shape);
				assertEquals(1, retried.size(), shape);
				assertTrue(retried.get(0).getMessage().contains("[SQLITE_BUSY]"), retried.get(0).getMessage());
				assertTrue(retried.get(0).isTransient(), shape);
				assertEquals(List.of(1, 2), fixture.durableIds(), shape);
				assertEquals(List.of(), options.phases, shape);
				fixture.assertPooledConnectionIdle(autoCommit);
				fixture.assertNextTransactionsAreAtomic(shape);
			}
		}
	}

	@Test
	void explicitReadOnlyUpgradeFailureThatTheCallbackCatchesIsRolledBack(@TempDir Path directory) throws Exception {
		// The callback returns normally after the upgrade's BEGIN IMMEDIATE met a lock, so the commit's check finds that SQLite
		// ended the transaction, and the completion settles it from that check without sending ROLLBACK.
		for (boolean autoCommit : new boolean[]{true, false}) {
			var options = new Options().driver(settings -> settings.setExplicitReadOnly(true)).pool(config -> config.setAutoCommit(autoCommit));
			var shape = autoCommit ? "autocommit pool" : "manual pool";
			try (var fixture = new Fixture(directory.resolve(String.valueOf(autoCommit)), options);
					 var locker = DriverManager.getConnection(fixture.url); var lock = locker.createStatement()) {
				var database = fixture.database;
				if (!autoCommit) database.transaction(() -> { database.query("SELECT count(*) FROM entries").fetchObject(Long.class); });
				options.completions.clear();
				var outcome = database.transactionWithOutcome(() -> {
					lock.execute("BEGIN IMMEDIATE");
					try {
						var failure = assertThrows(DatabaseException.class, () -> database.query("INSERT INTO entries VALUES (2)").execute());
						assertTrue(failure.getMessage().contains("[SQLITE_BUSY]"), failure.getMessage());
					} finally {
						lock.execute("ROLLBACK");
					}
				});
				assertEquals(TransactionResult.ROLLED_BACK, outcome.getResult(), shape);
				assertTrue(outcome.getFailure().orElseThrow().getMessage().contains("SQLite ended the transaction before completion"),
						outcome.getFailure().orElseThrow().getMessage());
				assertEquals(List.of(1), fixture.durableIds(), shape);
				assertEquals(List.of(), options.completions, shape);
				fixture.assertPooledConnectionIdle(autoCommit);
				fixture.assertNextTransactionsAreAtomic(shape);
			}
		}
	}

	@Test
	void completionWhoseNextBeginMeetsALockReportsWhatSqliteDid(@TempDir Path directory) throws Exception {
		// Xerial's commit() and rollback() send COMMIT or ROLLBACK and then begin the next transaction in the configured mode,
		// which another writer's lock can fail under IMMEDIATE or EXCLUSIVE after the completion applied. The listener saw the
		// commit or the rollback, and SQLite has no transaction open, so the outcome is known, and the reset prepares the
		// connection for the next transaction.
		record Shape(SQLiteConfig.TransactionMode mode, boolean autoCommit, String completion) {}
		var shapes = new ArrayList<Shape>();
		for (var completion : List.of("commit", "rollback-only", "body failure")) {
			shapes.add(new Shape(SQLiteConfig.TransactionMode.IMMEDIATE, true, completion));
			shapes.add(new Shape(SQLiteConfig.TransactionMode.EXCLUSIVE, true, completion));
			// On a manual pool under EXCLUSIVE, the idle connection's BEGIN EXCLUSIVE would block reading the durable rows.
			shapes.add(new Shape(SQLiteConfig.TransactionMode.IMMEDIATE, false, completion));
		}
		for (int i = 0; i < shapes.size(); ++i) {
			var shape = shapes.get(i);
			var name = shape.toString();
			var options = new Options().mode(shape.mode()).pool(config -> config.setAutoCommit(shape.autoCommit()));
			try (var fixture = new Fixture(directory.resolve(String.valueOf(i)), options);
					 var locker = DriverManager.getConnection(fixture.url); var lock = locker.createStatement()) {
				var database = fixture.database;
				var outcome = database.transactionWithOutcome(() -> {
					database.query("INSERT INTO entries VALUES (2)").execute();
					options.faults.beforeNextBegin.set(() -> lock.execute("BEGIN IMMEDIATE"));
					if (shape.completion().equals("rollback-only")) database.currentTransaction().orElseThrow().setRollbackOnly(true);
					if (shape.completion().equals("body failure")) throw new IllegalStateException("body failed");
				});
				// The lock was taken just before the completion's BEGIN.
				assertNull(options.faults.beforeNextBegin.get(), name);
				lock.execute("ROLLBACK");
				boolean committed = shape.completion().equals("commit");
				assertEquals(committed ? TransactionResult.COMMITTED : TransactionResult.ROLLED_BACK, outcome.getResult(), name);
				if (shape.completion().equals("body failure")) {
					assertEquals("body failed", outcome.getFailure().orElseThrow().getMessage(), name);
					assertEquals(0, outcome.getFailure().orElseThrow().getSuppressed().length, name);
				} else {
					assertEquals(Optional.empty(), outcome.getFailure(), name);
				}
				assertEquals(committed ? List.of(1, 2) : List.of(1), fixture.durableIds(), name);
				assertEquals(List.of(), options.phases, name);
				// Xerial's commit() or rollback() threw, and the metrics report what SQLite did.
				assertEquals(1, options.faults.driverCompletionFailures.get(), name);
				assertEquals(List.of(committed ? "commit" : "rollback"), options.completions, name);
				assertFalse(fixture.physical.get(0).isClosed(), name);
				fixture.assertPooledConnectionIdle(shape.autoCommit());
				fixture.assertNextTransactionsAreAtomic(name);
			}
		}
	}

	@Test
	void completionWhoseNextBeginMeetsALockStaysInDoubtWithoutXerialsOwnFailure(@TempDir Path directory) throws Exception {
		// Without the listener, nothing shows whether the COMMIT applied. A wrapper that exposes Xerial but replaces its
		// exceptions hides which statement failed. A rollback the listener saw is known either way.
		for (boolean hiding : new boolean[]{true, false}) {
			for (boolean rollbackOnly : new boolean[]{false, true}) {
				var options = new Options().mode(SQLiteConfig.TransactionMode.IMMEDIATE)
						.wrapper(pool -> new TranslatingDataSource(pool, hiding));
				var shape = (hiding ? "hiding" : "translating") + (rollbackOnly ? " rollback-only" : " commit");
				try (var fixture = new Fixture(directory.resolve(shape.replace(' ', '-')), options);
						 var locker = DriverManager.getConnection(fixture.url); var lock = locker.createStatement()) {
					var database = fixture.database;
					var outcome = database.transactionWithOutcome(() -> {
						database.query("INSERT INTO entries VALUES (2)").execute();
						options.faults.beforeNextBegin.set(() -> lock.execute("BEGIN IMMEDIATE"));
						if (rollbackOnly) database.currentTransaction().orElseThrow().setRollbackOnly(true);
					});
					lock.execute("ROLLBACK");
					boolean known = rollbackOnly && !hiding;
					assertEquals(known ? TransactionResult.ROLLED_BACK : TransactionResult.IN_DOUBT, outcome.getResult(), shape);
					assertEquals(rollbackOnly ? List.of(1) : List.of(1, 2), fixture.durableIds(), shape);
					assertFalse(fixture.physical.get(0).isClosed(), shape);
					fixture.assertPooledConnectionIdle(true);
					fixture.assertNextTransactionsAreAtomic(shape);
				}
			}
		}
	}

	@Test
	void commitThatAReaderBlocksIsRolledBackAndRetried(@TempDir Path directory) throws Exception {
		// In rollback-journal mode, a reader's SHARED lock fails the COMMIT before SQLite calls the commit hook, which leaves
		// the transaction open. The completion rollback then discards it, so the outcome is known and a retry replays.
		for (var mode : List.of(SQLiteConfig.TransactionMode.DEFERRED, SQLiteConfig.TransactionMode.IMMEDIATE)) {
			var options = new Options().mode(mode);
			var shape = mode.name();
			try (var fixture = new Fixture(directory.resolve(shape), options); var reader = DriverManager.getConnection(fixture.url)) {
				var database = fixture.database;
				reader.setAutoCommit(false);
				var rows = reader.createStatement().executeQuery("SELECT id FROM entries");
				assertTrue(rows.next());
				var outcome = database.transactionWithOutcome(() -> { database.query("INSERT INTO entries VALUES (2)").execute(); });
				assertEquals(TransactionResult.ROLLED_BACK, outcome.getResult(), shape);
				var failure = assertInstanceOf(DatabaseException.class, outcome.getFailure().orElseThrow(), shape);
				assertEquals("Unable to commit transaction", failure.getMessage(), shape);
				assertEquals(SQLiteErrorCode.SQLITE_BUSY, assertInstanceOf(SQLiteException.class, failure.getCause()).getResultCode(), shape);
				assertTrue(failure.isTransient(), shape);
				assertEquals(0, failure.getSuppressed().length, shape);
				assertEquals(List.of(1), fixture.durableIds(), shape);

				var attempts = new AtomicInteger();
				database.transactionWithRetry(RetryPolicy.ofMaxAttempts(2, RetryPolicy.Backoff.fixed(Duration.ZERO), retried -> {
					try {
						rows.close();
						reader.rollback();
					} catch (SQLException e) {
						throw new IllegalStateException(e);
					}
					return true;
				}), () -> {
					attempts.incrementAndGet();
					database.query("INSERT INTO entries VALUES (3)").execute();
				});
				assertEquals(2, attempts.get(), shape);
				assertEquals(List.of(1, 3), fixture.durableIds(), shape);
				fixture.assertPooledConnectionIdle(true);
				fixture.assertNextTransactionsAreAtomic(shape);
			}
		}
	}

	@Test
	void failedCommitStaysInDoubtWhenAnEarlierCommitCouldHaveGoneUnseen(@TempDir Path directory) throws Exception {
		// A dangling reference fails the COMMIT before SQLite calls the commit hook, and the transaction stays open. That shows
		// that the COMMIT applied nothing, but not that nothing committed before it: a peer listener that Xerial calls first and
		// that throws hides a commit from Pyranid's, and SQL text can begin again right after it. So the outcome is known only
		// while Pyranid's listener is the only one, at begin and at the commit, and the transaction used no unguarded handle.
		for (var shape : List.of("alone", "harmless peer", "peer gone before the commit", "peer added in the transaction",
				"peer failure through the guarded handle", "unguarded handle")) {
			assertEarlyCommitOutcome(directory, shape, ListenerOrder.PEER_FIRST);
		}
	}

	@Test
	void earlyCommitThatPyranidSeesBeforeAPeerThrowsRefusesFurtherWork(@TempDir Path directory) throws Exception {
		for (var shape : List.of("peer gone before the commit", "peer added in the transaction", "peer failure through the guarded handle")) {
			assertEarlyCommitOutcome(directory, shape, ListenerOrder.PYRANID_FIRST);
		}
	}

	private static void assertEarlyCommitOutcome(Path directory, String shape, ListenerOrder order) throws Exception {
		var options = new Options().driver(settings -> settings.enforceForeignKeys(true));
		try (var fixture = new Fixture(directory.resolve(shape.replace(' ', '-')), options)) {
			var database = fixture.database;
			var driver = fixture.physical.get(0);
			boolean earlyCommit = shape.startsWith("peer");
			boolean observed = earlyCommit && order == ListenerOrder.PYRANID_FIRST;
			boolean guardedFailure = shape.equals("peer failure through the guarded handle");
			boolean preinstalled = shape.equals("harmless peer") || shape.equals("peer gone before the commit");
			var peer = new PeerListener(driver, shape.equals("peer gone before the commit") || guardedFailure);
			if (preinstalled) driver.addCommitListener(peer);
			var outcome = database.transactionWithOutcome(() -> {
				database.query("INSERT INTO entries VALUES (2)").execute();
				if (earlyCommit) {
					if (!preinstalled) driver.addCommitListener(peer);
					order.dispatchNext(driver, options.faults.pyranidListener.get(), peer);
					// A duplicate in the same SQL text replaces the peer's failure with a SQLiteException.
					var failure = commitWithThrowingPeer(database, peer,
							guardedFailure ? "COMMIT; BEGIN" : "COMMIT; BEGIN; INSERT INTO entries VALUES (1)");
					if (guardedFailure) assertInstanceOf(IllegalStateException.class, failure.getCause(), shape);
					else assertInstanceOf(SQLiteException.class, failure.getCause(), shape);
				} else if (shape.equals("unguarded handle")) {
					database.useRawConnection(SQLiteConnection.class, connection -> Optional.empty());
				}
				var insert = database.query("INSERT INTO refs VALUES (99)");
				if (observed) {
					var refusal = assertThrows(DatabaseException.class, insert::execute, shape);
					assertEquals("SQLite committed the transaction before completion", refusal.getMessage(), shape);
				} else {
					assertEquals(1L, insert.execute(), shape);
				}
			});
			var failure = assertInstanceOf(DatabaseException.class, outcome.getFailure().orElseThrow(), shape);
			if (observed) {
				assertEquals("SQLite committed the transaction before completion", failure.getMessage(), shape);
				assertEquals(List.of("rollback"), options.completions, shape);
			} else {
				assertEquals("Unable to commit transaction", failure.getMessage(), shape);
				assertEquals(SQLiteErrorCode.SQLITE_CONSTRAINT_FOREIGNKEY,
						assertInstanceOf(SQLiteException.class, failure.getCause()).getResultCode(), shape);
				assertEquals(List.of("commit failed", "rollback"), options.completions, shape);
			}
			assertEquals(shape.equals("alone") ? TransactionResult.ROLLED_BACK : TransactionResult.IN_DOUBT, outcome.getResult(), shape);
			assertEquals(earlyCommit ? List.of(1, 2) : List.of(1), fixture.durableIds(), shape);
			fixture.assertPooledConnectionIdle(true);
			fixture.assertNextTransactionsAreAtomic(shape);
		}
	}

	@Test
	void transactionThatSqliteEndedStaysInDoubtWhenACommitCouldHaveGoneUnseen(@TempDir Path directory) throws Exception {
		// A peer listener registered before Pyranid's throws at a commit, which hides it, and then removes itself, so it is
		// gone when the transaction completes. The commit was of written rows, not of an empty transaction.
		for (var shape : List.of("COMMIT text", "explicit_readonly upgrade")) {
			boolean upgrade = shape.equals("explicit_readonly upgrade");
			var options = new Options();
			// Xerial reads an INSERT's generated keys with a query, which would itself upgrade the transaction.
			if (upgrade) options.driver(settings -> {
				settings.setExplicitReadOnly(true);
				settings.setGetGeneratedKeys(false);
			});
			try (var fixture = new Fixture(directory.resolve(shape.replace(' ', '-')), options)) {
				var database = fixture.database;
				var driver = fixture.physical.get(0);
				var peer = new PeerListener(driver, true);
				driver.addCommitListener(peer);
				var attempts = new AtomicInteger();
				var failure = assertThrows(DatabaseException.class, () -> database.transactionWithRetry(
						RetryPolicy.ofMaxAttempts(2, RetryPolicy.Backoff.fixed(Duration.ZERO), retried -> true), () -> {
							attempts.incrementAndGet();
							if (upgrade) {
								// Statement text skips Xerial's upgrade, so the row is written in the DEFERRED transaction, and the next
								// managed statement's upgrade commits it.
								database.useRawConnection(connection -> {
									try (var statement = connection.createStatement()) {
										statement.executeUpdate("INSERT INTO entries VALUES (2)");
									}
									return Optional.empty();
								});
							} else {
								database.query("INSERT INTO entries VALUES (2)").execute();
							}
							ListenerOrder.PEER_FIRST.dispatchNext(driver, options.faults.pyranidListener.get(), peer);
							peer.armed.set(true);
							if (upgrade) database.query("SELECT count(*) FROM entries").fetchObject(Long.class);
							else database.query("COMMIT").execute();
						}));
				assertFalse(peer.armed.get(), shape);
				assertTrue(failure.isTransactionOutcomeIndeterminate(), shape);
				assertEquals(1, attempts.get(), shape);
				assertEquals(List.of(1, 2), fixture.durableIds(), shape);
				fixture.assertPooledConnectionIdle(true);
				fixture.assertNextTransactionsAreAtomic(shape);
			}
		}
	}

	@Test
	void commitFailureAfterTheCommitHookIsCommittedOnlyWhenSqliteShowsIt(@TempDir Path directory) throws Exception {
		// Stands in for SQLite: the listener sees the commit, and then the transaction is rolled back, still open, or rolled back
		// unseen. Only Xerial's own lock, read-only or interrupt failure, with no rollback seen and no transaction open, shows
		// that the COMMIT completed and the next BEGIN failed.
		for (var shape : List.of("rolled back", "still open", "rolled back unseen")) {
			var options = new Options();
			try (var fixture = new Fixture(directory.resolve(shape.replace(' ', '-')), options)) {
				var database = fixture.database;
				var driver = fixture.physical.get(0);
				var hideRollback = new AtomicBoolean();
				var peer = new SQLiteCommitListener() {
					@Override public void onCommit() {}

					@Override public void onRollback() {
						if (hideRollback.getAndSet(false)) throw new IllegalStateException("peer rollback listener failed");
					}
				};
				driver.addCommitListener(peer);
				options.faults.replaceNextCommit.set((connection, pyranidListener) -> {
					pyranidListener.onCommit();
					switch (shape) {
						case "rolled back" -> connection.getDatabase()._exec("rollback;");
						case "rolled back unseen" -> {
							ListenerOrder.PEER_FIRST.dispatchNext(driver, pyranidListener, peer);
							hideRollback.set(true);
							assertThrows(IllegalStateException.class, () -> connection.getDatabase()._exec("rollback;"));
							assertFalse(hideRollback.get());
							throw new SQLiteException("[SQLITE_IOERR] disk I/O error", SQLiteErrorCode.SQLITE_IOERR);
						}
						default -> {}
					}
					throw new SQLiteException("[SQLITE_BUSY] The database file is locked", SQLiteErrorCode.SQLITE_BUSY);
				});
				var outcome = database.transactionWithOutcome(() -> { database.query("INSERT INTO entries VALUES (2)").execute(); });
				assertNull(options.faults.replaceNextCommit.get(), shape);
				assertEquals(TransactionResult.IN_DOUBT, outcome.getResult(), shape);
				assertEquals(List.of(1), fixture.durableIds(), shape);
				// The completion rollback finds a transaction to roll back only where it is still open. A rollback that the
				// listener saw before that call does not make the call's failure a success.
				assertEquals(List.of("commit failed", shape.equals("still open") ? "rollback" : "rollback failed"),
						options.completions, shape);
				fixture.assertPooledConnectionIdle(true);
				fixture.assertNextTransactionsAreAtomic(shape);
			}
		}
	}

	@Test
	void readOnlyTransactionPreservesThePoolsQueryOnlySetting(@TempDir Path directory) throws Exception {
		var readOnly = TransactionOptions.withReadOnly(true).build();
		for (boolean autoCommit : new boolean[]{true, false}) {
			for (boolean enabled : new boolean[]{true, false}) {
				for (boolean hidden : new boolean[]{false, true}) {
					var shape = "autocommit-" + autoCommit + "-query-only-" + enabled + "-hidden-" + hidden;
					var options = new Options().driver(config -> config.setExplicitReadOnly(true))
							.pool(config -> config.setAutoCommit(autoCommit));
					if (hidden) options.wrapper(pool -> new TranslatingDataSource(pool, true, false));
					try (var fixture = new Fixture(directory.resolve(shape), options)) {
						var driver = fixture.physical.get(0);
						// A user table or view can shadow SQLite's table-valued pragma.
						try (var statement = driver.createStatement()) {
							if (!hidden || enabled) statement.executeUpdate("CREATE TABLE main.pragma_query_only (query_only INTEGER)");
							if (!hidden || !enabled) statement.executeUpdate("CREATE TEMP VIEW pragma_query_only AS SELECT 0 AS query_only");
						}
						// End Hikari's validation transaction, then install the application's connection-local setting.
						if (autoCommit) driver.setAutoCommit(false);
						driver.commit();
						if (autoCommit) driver.setAutoCommit(true);
						try (var stmt = driver.createStatement()) {
							stmt.executeUpdate("PRAGMA query_only = " + enabled);
						}
						for (boolean rollBack : new boolean[]{false, true}) {
							var outcome = fixture.database.transactionWithOutcome(readOnly, () -> {
								assertEquals(1, fixture.database.query("SELECT 1").fetchObject(Integer.class).orElseThrow(), shape);
								if (rollBack) fixture.database.currentTransaction().orElseThrow().setRollbackOnly(true);
							});
							assertEquals(Optional.empty(), outcome.getFailure(), shape);
							assertEquals(rollBack ? TransactionResult.ROLLED_BACK : TransactionResult.COMMITTED, outcome.getResult(), shape);
							// On a manual pool, reading the pragma through JDBC in DEFERRED mode can itself change it.
							// The transaction has completed, so briefly use autocommit to inspect the same physical connection.
							if (!autoCommit) driver.setAutoCommit(true);
							try (var check = driver.prepareStatement("PRAGMA query_only"); var result = check.executeQuery()) {
								assertTrue(result.next());
								assertEquals(enabled, result.getBoolean(1), shape);
							} finally {
								if (!autoCommit) driver.setAutoCommit(false);
							}
						}
					}
				}
			}
		}
	}

	@Test
	void opaqueManualQueryOnlySnapshotPreservesDriverFailures(@TempDir Path directory) throws Exception {
		var options = new Options().driver(config -> config.setExplicitReadOnly(true)).pool(config -> config.setAutoCommit(false))
				.wrapper(pool -> new TranslatingDataSource(pool, true, false));
		for (var failure : List.of(new SQLiteException("read failed", SQLiteErrorCode.SQLITE_IOERR),
				new SQLiteException("interrupt", SQLiteErrorCode.SQLITE_INTERRUPT),
				new java.sql.SQLNonTransientConnectionException("connection lost", "08006", 20))) {
			try (var fixture = new Fixture(directory.resolve(failure.getMessage()), options)) {
				fixture.physical.get(0).rollback();
				options.faults.queryOnlySnapshotFailure.set(failure);
				var outcome = fixture.database.transactionWithOutcome(TransactionOptions.withReadOnly(true).build(),
						() -> fixture.database.query("SELECT 1").fetchObject(Integer.class));
				// A connection error makes Hikari discard the connection before rollback; the outcome then stays unknown.
				assertEquals("08006".equals(failure.getSQLState()) ? TransactionResult.IN_DOUBT : TransactionResult.ROLLED_BACK,
						outcome.getResult());
				assertSame(failure, outcome.getFailure().orElseThrow().getCause());
				assertNull(options.faults.queryOnlySnapshotFailure.get());
			}
		}
	}

	@Test
	void partialReadOnlySetupRestoresBothBorrowedSettings(@TempDir Path directory) throws Exception {
		for (boolean enabled : new boolean[]{false, true}) {
			var options = new Options().driver(config -> config.setExplicitReadOnly(true))
					.pool(config -> config.setConnectionInitSql("PRAGMA query_only = " + enabled));
			try (var fixture = new Fixture(directory.resolve(String.valueOf(enabled)), options)) {
				options.faults.partialReadOnlySetup.set(!enabled);
				var outcome = fixture.database.transactionWithOutcome(TransactionOptions.withReadOnly(true).build(),
						() -> fixture.database.query("SELECT 1").fetchObject(Integer.class));
				assertEquals(TransactionResult.ROLLED_BACK, outcome.getResult());
				assertEquals("setReadOnly failed after changing both settings", outcome.getFailure().orElseThrow().getCause().getMessage());
				try (var next = fixture.pool.getConnection(); var query = next.prepareStatement("PRAGMA query_only");
						 var row = query.executeQuery()) {
					assertSame(fixture.physical.get(0), next.unwrap(SQLiteConnection.class));
					assertFalse(next.isReadOnly());
					assertTrue(row.next());
					assertEquals(enabled, row.getBoolean(1));
				}
			}
		}
	}

	@Test
	void failureRestoringQueryOnlyDiscardsTheConnection(@TempDir Path directory) throws Exception {
		var options = new Options().driver(config -> config.setExplicitReadOnly(true))
				.pool(config -> config.setConnectionInitSql("PRAGMA query_only = ON"));
		try (var fixture = new Fixture(directory, options)) {
			var outcome = fixture.database.transactionWithOutcome(TransactionOptions.withReadOnly(true).build(), () -> {
				fixture.database.query("SELECT 1").fetchObject(Integer.class);
				options.faults.queryOnlyRestoreFailure.set(true);
			});
			assertEquals(TransactionResult.COMMITTED, outcome.getResult());
			assertEquals("Unable to restore SQLite's original query_only setting", outcome.getFailure().orElseThrow().getMessage());
			assertTrue(fixture.physical.get(0).isClosed());
		}
	}

	@Test
	void explicitReadOnlyReadOnlyTransactionLeavesTheConnectionWritable(@TempDir Path directory) throws Exception {
		// Under explicit_readonly, Xerial turns on query_only at the first statement of a read-only transaction, and turns it
		// off only when it upgrades a DEFERRED transaction. Left on, it fails every later write, and under IMMEDIATE or
		// EXCLUSIVE also the BEGIN that Xerial's commit() sends after COMMIT.
		var readOnly = TransactionOptions.withReadOnly(true).build();
		for (var mode : SQLiteConfig.TransactionMode.values()) {
			for (boolean autoCommit : new boolean[]{true, false}) {
				// On a manual pool under EXCLUSIVE, the idle connection's BEGIN EXCLUSIVE would block reading the durable rows.
				if (!autoCommit && mode == SQLiteConfig.TransactionMode.EXCLUSIVE) continue;
				var options = new Options().mode(mode).driver(settings -> settings.setExplicitReadOnly(true))
						.pool(config -> config.setAutoCommit(autoCommit));
				var shape = mode.name() + (autoCommit ? "" : " manual");
				try (var fixture = new Fixture(directory.resolve(shape.replace(' ', '-')), options)) {
					var database = fixture.database;
					var driver = fixture.physical.get(0);
					// On a manual pool, Hikari's validation at creation ran in the transaction Xerial keeps open, so Xerial refuses
					// the read-only setting until that transaction ends.
					if (!autoCommit) database.transaction(() -> { database.query("INSERT INTO entries VALUES (2)").execute(); });
					for (int round = 0; round < 2; ++round) {
						var read = database.transactionWithOutcome(readOnly,
								() -> database.query("SELECT count(*) FROM entries").fetchObject(Long.class).orElseThrow());
						assertEquals(TransactionResult.COMMITTED, read.getResult(), shape);
						assertEquals(Optional.empty(), read.getFailure(), shape);
						assertFalse(driver.isReadOnly(), shape);
						int id = 10 + round;
						var written = database.transactionWithOutcome(() -> { database.query("INSERT INTO entries VALUES (" + id + ")").execute(); });
						assertEquals(TransactionResult.COMMITTED, written.getResult(), shape);
					}
					var refused = database.transactionWithOutcome(readOnly, () -> { database.query("INSERT INTO entries VALUES (12)").execute(); });
					assertEquals(TransactionResult.ROLLED_BACK, refused.getResult(), shape);
					assertTrue(refused.getFailure().orElseThrow().getMessage().contains("[SQLITE_READONLY]"), shape);
					assertEquals(List.of(), options.phases, shape);
					// Turned off before each completion, query_only never failed Xerial's next BEGIN.
					assertEquals(0, options.faults.driverCompletionFailures.get(), shape);
					assertEquals(autoCommit ? List.of(1, 10, 11) : List.of(1, 2, 10, 11), fixture.durableIds(), shape);
					if (autoCommit) {
						database.query("INSERT INTO entries VALUES (13)").execute();
						assertEquals(List.of(1, 10, 11, 13), fixture.durableIds(), shape);
					}
					fixture.assertPooledConnectionIdle(autoCommit);
					fixture.assertNextTransactionsAreAtomic(shape);
				}
			}
		}
	}

	@Test
	void explicitReadOnlyCompletionTurnsOffQueryOnlyWhereverReadOnlyComesFrom(@TempDir Path directory) throws Exception {
		// Behind a wrapper that replaces Xerial's exceptions, nothing shows that a failed BEGIN followed a completion, so query_only
		// must be off before Xerial's commit() or rollback() begins the next transaction. A pool whose connections are read-only
		// leaves it on as Pyranid's read-only setting does.
		var readOnly = TransactionOptions.withReadOnly(true).build();
		var writable = TransactionOptions.withReadOnly(false).build();
		for (var mode : List.of(SQLiteConfig.TransactionMode.IMMEDIATE, SQLiteConfig.TransactionMode.EXCLUSIVE)) {
			for (var source : List.of("translating", "hiding", "read-only pool")) {
				var options = new Options().mode(mode).driver(settings -> settings.setExplicitReadOnly(true));
				if (source.equals("read-only pool")) options.pool(config -> config.setReadOnly(true));
				else options.wrapper(pool -> new TranslatingDataSource(pool, source.equals("hiding")));
				var shape = mode + " " + source;
				try (var fixture = new Fixture(directory.resolve(shape.replace(' ', '-')), options)) {
					var database = fixture.database;
					// On the read-only pool, a transaction with no read-only option is read-only.
					var reads = source.equals("read-only pool") ? TransactionOptions.withReadOnly(null).build() : readOnly;
					// Behind a hiding wrapper, Pyranid cannot forget Hikari's validation statement, but a commit does.
					database.transaction(writable, () -> { database.query("INSERT INTO entries VALUES (2)").execute(); });
					for (int round = 0; round < 2; ++round) {
						var read = database.transactionWithOutcome(reads,
								() -> database.query("SELECT count(*) FROM entries").fetchObject(Long.class).orElseThrow());
						assertEquals(TransactionResult.COMMITTED, read.getResult(), shape);
						assertEquals(Optional.empty(), read.getFailure(), shape);
						var failed = database.transactionWithOutcome(reads, () -> {
							database.query("SELECT count(*) FROM entries").fetchObject(Long.class);
							throw new IllegalStateException("body failed");
						});
						assertEquals(TransactionResult.ROLLED_BACK, failed.getResult(), shape);
						assertEquals("body failed", failed.getFailure().orElseThrow().getMessage(), shape);
						assertEquals(0, failed.getFailure().orElseThrow().getSuppressed().length, shape);
						int id = 10 + round;
						var written = database.transactionWithOutcome(writable, () -> { database.query("INSERT INTO entries VALUES (" + id + ")").execute(); });
						assertEquals(TransactionResult.COMMITTED, written.getResult(), shape);
					}
					assertEquals(0, options.faults.driverCompletionFailures.get(), shape);
					assertEquals(List.of(), options.phases, shape);
					assertEquals(List.of(1, 2, 10, 11), fixture.durableIds(), shape);
					assertFalse(fixture.physical.get(0).isClosed(), shape);
				}
			}
		}
	}

	@Test
	void queryOnlyThatTheCompletionLeftOnIsTurnedOffByCleanup(@TempDir Path directory) throws Exception {
		// The completion's own attempt can fail, and a completion that finds the transaction already rolled back makes none.
		// Cleanup then turns query_only off before restoring the read-only setting, or closes Xerial's connection if it cannot.
		for (var shape : List.of("failed once", "failed once on a read-only pool", "failed twice", "ROLLBACK text")) {
			boolean readOnlyPool = shape.endsWith("read-only pool");
			var options = new Options().mode(SQLiteConfig.TransactionMode.IMMEDIATE).driver(settings -> settings.setExplicitReadOnly(true))
					.pool(config -> config.setReadOnly(readOnlyPool));
			// On the read-only pool, a transaction with no read-only option is read-only.
			var readOnly = TransactionOptions.withReadOnly(readOnlyPool ? null : true).build();
			try (var fixture = new Fixture(directory.resolve(shape.replace(' ', '-')), options)) {
				var database = fixture.database;
				var driver = fixture.physical.get(0);
				options.faults.queryOnlyClearFailures.set(switch (shape) {
					case "failed twice" -> 2;
					case "ROLLBACK text" -> 0;
					default -> 1;
				});
				var outcome = database.transactionWithOutcome(readOnly, () -> {
					database.query("SELECT count(*) FROM entries").fetchObject(Long.class);
					if (shape.equals("ROLLBACK text")) database.query("ROLLBACK").execute();
				});
				assertEquals(0, options.faults.queryOnlyClearFailures.get(), shape);
				if (shape.equals("failed twice")) {
					// The commit applied, and Xerial's next BEGIN IMMEDIATE failed under query_only.
					assertEquals(TransactionResult.COMMITTED, outcome.getResult(), shape);
					var failure = outcome.getFailure().orElseThrow();
					var restore = failure.getMessage().equals("Unable to restore original read-only setting") ? failure
							: Arrays.stream(failure.getSuppressed()).filter(suppressed -> "Unable to restore original read-only setting"
							.equals(suppressed.getMessage())).findFirst().orElseThrow();
					assertEquals(SQLiteErrorCode.SQLITE_IOERR, assertInstanceOf(SQLiteException.class, restore.getCause()).getResultCode(), shape);
					assertTrue(driver.isClosed(), shape);
					continue;
				}
				assertEquals(shape.equals("ROLLBACK text") ? TransactionResult.ROLLED_BACK : TransactionResult.COMMITTED, outcome.getResult(), shape);
				assertFalse(driver.isClosed(), shape);
				assertEquals(readOnlyPool, driver.isReadOnly(), shape);
				database.query("INSERT INTO entries VALUES (5)").execute();
				assertEquals(List.of(1, 5), fixture.durableIds(), shape);
				assertEquals(List.of(), options.phases, shape);
				fixture.assertPooledConnectionIdle(true);
				if (readOnlyPool) {
					var written = database.transactionWithOutcome(TransactionOptions.withReadOnly(false).build(),
							() -> { database.query("INSERT INTO entries VALUES (6)").execute(); });
					assertEquals(TransactionResult.COMMITTED, written.getResult(), shape);
					assertEquals(List.of(1, 5, 6), fixture.durableIds(), shape);
				} else {
					fixture.assertNextTransactionsAreAtomic(shape);
				}
			}
		}
	}

	@Test
	void manualCommitPoolGetsAnOpenTransactionBack(@TempDir Path directory) throws Exception {
		try (var fixture = new Fixture(directory, new Options().pool(config -> config.setAutoCommit(false)))) {
			var database = fixture.database;
			var outcome = database.transactionWithOutcome(() -> {
				database.query("SELECT count(*) FROM entries").fetchObject(Long.class);
				database.query("INSERT INTO entries VALUES (2)").execute();
				database.query("INSERT OR ROLLBACK INTO entries VALUES (1)").execute();
			});
			assertEquals(TransactionResult.ROLLED_BACK, outcome.getResult());
			fixture.assertPooledConnectionIdle(false);
			fixture.assertNextTransactionsAreAtomic("manual");
		}
	}

	@Test
	void checkThatCannotSucceedAtBeginIsRefusedAndReset(@TempDir Path directory) throws Exception {
		// A failure of unknown meaning leaves the check inconclusive. A lock or interrupt blocks it, and a retry can succeed
		// once a lock is gone.
		var failures = List.<Exception>of(new IllegalStateException("check failed"),
				new SQLiteException("[SQLITE_BUSY] check blocked", SQLiteErrorCode.SQLITE_BUSY),
				new SQLiteException("[SQLITE_LOCKED] check blocked", SQLiteErrorCode.SQLITE_LOCKED),
				new SQLiteException("[SQLITE_INTERRUPT] check interrupted", SQLiteErrorCode.SQLITE_INTERRUPT));
		var transient_ = List.of(false, true, true, false);
		for (int i = 0; i < failures.size(); ++i) {
			var checkFailure = failures.get(i);
			var options = new Options().pool(config -> config.setAutoCommit(false));
			var shape = checkFailure.getMessage();
			try (var fixture = new Fixture(directory.resolve(String.valueOf(i)), options)) {
				var database = fixture.database;
				// A statement the pool does not see, which Xerial counts until a commit or rollback, as the reset does.
				try (var pooled = fixture.pool.getConnection(); var statement = pooled.unwrap(SQLiteConnection.class).createStatement()) {
					statement.execute("SELECT 1");
				}
				assertTrue(fixture.physical.get(0).isFirstStatementExecuted(), shape);
				options.faults.failSql("PRAGMA temp.synchronous", checkFailure);
				var refused = database.transactionWithOutcome(() -> { database.query("INSERT INTO entries VALUES (2)").execute(); });
				options.faults.failSql(null, null);
				assertEquals(TransactionResult.ROLLED_BACK, refused.getResult(), shape);
				assertEquals(List.of(MetricsCollector.PhysicalTransactionBeginFailurePhase.CHECK_SQLITE_TRANSACTION), options.phases, shape);
				var failure = assertInstanceOf(DatabaseException.class, refused.getFailure().orElseThrow(), shape);
				assertEquals(UNVERIFIED, failure.getMessage(), shape);
				assertSame(checkFailure, failure.getCause(), shape);
				assertEquals(transient_.get(i), failure.isTransient(), shape);
				assertEquals(0, failure.getSuppressed().length, shape);
				assertFalse(fixture.physical.get(0).isFirstStatementExecuted(), shape);
				fixture.assertPooledConnectionIdle(false);
				fixture.assertNextTransactionsAreAtomic(shape);
			}
		}
	}

	@Test
	void wrapperThatReplacesDriverExceptionsDoesNotHideTheCheck(@TempDir Path directory) throws Exception {
		// The wrapper exposes Xerial's connection through unwrap(), so the checks run there and see SQLite's own exceptions.
		var options = new Options().pool(config -> config.setAutoCommit(false)).wrapper(TranslatingDataSource::new);
		try (var fixture = new Fixture(directory, options)) {
			var database = fixture.database;
			var outcome = database.transactionWithOutcome(() -> {
				database.query("SELECT count(*) FROM entries").fetchObject(Long.class);
				database.query("INSERT INTO entries VALUES (2)").execute();
				database.query("INSERT OR ROLLBACK INTO entries VALUES (1)").execute();
			});
			assertEquals(TransactionResult.ROLLED_BACK, outcome.getResult());
			assertTrue(outcome.getFailure().orElseThrow().getCause().getMessage().startsWith("translated: "));
			assertEquals(List.of(), options.phases);
			fixture.assertPooledConnectionIdle(false);
			fixture.assertNextTransactionsAreAtomic("translating wrapper");
		}
	}

	@Test
	void wrapperThatHidesXerialAndReplacesItsExceptionsGetsEveryManualPoolTransactionRefused(@TempDir Path directory) throws Exception {
		// The check sees only the wrapper's exceptions, so it cannot show that SQLite has a transaction open.
		var options = new Options().pool(config -> config.setAutoCommit(false)).wrapper(pool -> new TranslatingDataSource(pool, true));
		try (var fixture = new Fixture(directory, options)) {
			var database = fixture.database;
			for (int attempt = 1; attempt <= 2; ++attempt) {
				var refused = database.transactionWithOutcome(() -> { database.query("INSERT INTO entries VALUES (2)").execute(); });
				assertEquals(TransactionResult.ROLLED_BACK, refused.getResult());
				var failure = refused.getFailure().orElseThrow();
				assertEquals(UNVERIFIED, failure.getMessage());
				assertTrue(failure.getCause().getMessage().startsWith("translated: "), failure.getCause().getMessage());
			}
			var check = MetricsCollector.PhysicalTransactionBeginFailurePhase.CHECK_SQLITE_TRANSACTION;
			assertEquals(List.of(check, check), options.phases);
			assertEquals(List.of(1), fixture.durableIds());
			fixture.assertPooledConnectionIdle(false);
		}
	}

	@Test
	void wrapperThatHidesXerialAndReplacesItsExceptionsStillGetsAnAutocommitPoolConnectionReset(@TempDir Path directory) throws Exception {
		// The reset cannot read why its rollback failed, so it asks SQLite whether a transaction is still open.
		for (var shape : List.of("implicit rollback", "busy begin")) {
			var options = new Options().mode(SQLiteConfig.TransactionMode.IMMEDIATE).wrapper(pool -> new TranslatingDataSource(pool, true));
			try (var fixture = new Fixture(directory.resolve(shape.replace(' ', '-')), options);
					 var locker = DriverManager.getConnection(fixture.url); var lock = locker.createStatement()) {
				var database = fixture.database;
				if (shape.equals("busy begin")) {
					lock.execute("BEGIN IMMEDIATE");
					var outcome = database.transactionWithOutcome(() -> { database.query("INSERT INTO entries VALUES (2)").execute(); });
					lock.execute("ROLLBACK");
					assertEquals(List.of(MetricsCollector.PhysicalTransactionBeginFailurePhase.SET_AUTOCOMMIT_FALSE), options.phases);
					assertEquals(TransactionResult.ROLLED_BACK, outcome.getResult());
					var failure = assertInstanceOf(DatabaseException.class, outcome.getFailure().orElseThrow());
					assertTrue(failure.isTransient());
					assertEquals(0, failure.getSuppressed().length);
				} else {
					var outcome = database.transactionWithOutcome(() -> {
						database.query("INSERT INTO entries VALUES (2)").execute();
						database.query("INSERT OR ROLLBACK INTO entries VALUES (1)").execute();
					});
					assertEquals(List.of(), options.phases);
					// Without Xerial's listener, Pyranid cannot tell a commit from SQLite ending the transaction.
					assertEquals(TransactionResult.IN_DOUBT, outcome.getResult());
					assertEquals(List.of("SQLite ended the transaction before completion"),
							Arrays.stream(outcome.getFailure().orElseThrow().getSuppressed()).map(Throwable::getMessage).toList());
				}
				assertEquals(List.of(1), fixture.durableIds(), shape);
				fixture.assertPooledConnectionIdle(true);
				database.query("INSERT INTO entries VALUES (50)").execute();
				var committed = database.transactionWithOutcome(() -> { database.query("INSERT INTO entries VALUES (60)").execute(); });
				assertEquals(TransactionResult.COMMITTED, committed.getResult(), shape);
				assertEquals(List.of(1, 50, 60), fixture.durableIds(), shape);
				assertEquals(1, fixture.physical.size(), shape);
			}
		}
	}

	@Test
	void connectionWhoseAutocommitSettingDisagreesWithSqliteIsRefusedAndReset(@TempDir Path directory) throws Exception {
		// Other users of an autocommit pool leave Xerial's setting false with no transaction open. Hikari either never recorded
		// the change, because setAutoCommit(false) threw, or skipped its own reset, because its rollback on close failed. After
		// the refusal, Hikari must restore its own setting, or the reset's transaction stays open and holds every later
		// statement on the connection.
		for (var shape : List.of("COMMIT text", "busy setAutoCommit", "implicit rollback")) {
			var options = new Options().mode(SQLiteConfig.TransactionMode.IMMEDIATE);
			try (var fixture = new Fixture(directory.resolve(shape.replace(' ', '-')), options);
					 var locker = DriverManager.getConnection(fixture.url); var lock = locker.createStatement()) {
				var database = fixture.database;
				var pooled = fixture.pool.getConnection();
				switch (shape) {
					case "COMMIT text" -> {
						// SQL text ends Xerial's transaction, and Hikari's rollback on close then fails.
						pooled.setAutoCommit(false);
						try (var statement = pooled.createStatement()) {
							statement.execute("COMMIT");
						}
						assertThrows(SQLException.class, pooled::close);
					}
					case "busy setAutoCommit" -> {
						// Xerial changes its setting before its BEGIN IMMEDIATE fails on another writer's lock.
						lock.execute("BEGIN IMMEDIATE");
						assertThrows(SQLException.class, () -> pooled.setAutoCommit(false));
						lock.execute("ROLLBACK");
						pooled.close();
					}
					default -> {
						// SQLite ends the transaction, so the rollback and Hikari's rollback on close both fail.
						pooled.setAutoCommit(false);
						try (var statement = pooled.createStatement()) {
							statement.executeUpdate("INSERT INTO entries VALUES (3)");
							assertThrows(SQLException.class, () -> statement.executeUpdate("INSERT OR ROLLBACK INTO entries VALUES (1)"));
						}
						assertThrows(SQLException.class, pooled::rollback);
						assertThrows(SQLException.class, pooled::close);
					}
				}

				var refused = database.transactionWithOutcome(() -> { database.query("INSERT INTO entries VALUES (2)").execute(); });
				assertEquals(TransactionResult.ROLLED_BACK, refused.getResult(), shape);
				assertEquals(NOT_TRANSACTIONAL, refused.getFailure().orElseThrow().getMessage(), shape);
				assertEquals(0, refused.getFailure().orElseThrow().getSuppressed().length, shape);
				assertEquals(List.of(MetricsCollector.PhysicalTransactionBeginFailurePhase.CHECK_SQLITE_TRANSACTION), options.phases, shape);
				assertEquals(List.of(1), fixture.durableIds(), shape);

				fixture.assertPooledConnectionIdle(true);
				database.query("INSERT INTO entries VALUES (5)").execute();
				assertEquals(List.of(1, 5), fixture.durableIds(), shape);
				fixture.assertNextTransactionsAreAtomic(shape);
			}
		}
	}

	@Test
	void manualPoolKeepsTheResetTransactionAfterARefusal(@TempDir Path directory) throws Exception {
		// A Pyranid statement outside a transaction makes SQLite end the transaction Xerial keeps open on a manual pool.
		var options = new Options().pool(config -> config.setAutoCommit(false));
		try (var fixture = new Fixture(directory, options)) {
			var database = fixture.database;
			assertThrows(DatabaseException.class, () -> database.query("INSERT OR ROLLBACK INTO entries VALUES (1)").execute());
			var refused = database.transactionWithOutcome(() -> { database.query("INSERT INTO entries VALUES (2)").execute(); });
			assertEquals(TransactionResult.ROLLED_BACK, refused.getResult());
			assertEquals(NOT_TRANSACTIONAL, refused.getFailure().orElseThrow().getMessage());
			assertEquals(List.of(MetricsCollector.PhysicalTransactionBeginFailurePhase.CHECK_SQLITE_TRANSACTION), options.phases);
			fixture.assertPooledConnectionIdle(false);
			fixture.assertNextTransactionsAreAtomic("manual refused");
		}
	}

	@Test
	void resetRollsBackWorkAnUnguardedHandleLeftOpen(@TempDir Path directory) throws Exception {
		// After a query, Hikari's close would also roll row 5 back. Without one, only the reset does.
		for (boolean query : new boolean[]{false, true}) {
			try (var fixture = new Fixture(directory.resolve("query-" + query), new Options())) {
				var database = fixture.database;
				var outcome = database.transactionWithOutcome(() -> {
					if (query) database.query("SELECT count(*) FROM entries").fetchObject(Long.class);
					database.useRawConnection(SQLiteConnection.class, connection -> {
						try (var statement = connection.createStatement()) {
							assertThrows(SQLException.class, () -> statement.execute("INSERT OR ROLLBACK INTO entries VALUES (1)"));
							statement.execute("BEGIN");
							statement.execute("INSERT INTO entries VALUES (5)");
						}
						return Optional.empty();
					});
				});
				// SQLite rolled back while the unguarded handle was in use, so Pyranid neither commits nor rolls back, and row 5
				// is still open at cleanup. Restoring autocommit without the reset's rollback would commit it after the outcome.
				var shape = "query " + query;
				assertEquals(TransactionResult.IN_DOUBT, outcome.getResult(), shape);
				assertEquals(List.of(1), fixture.durableIds(), shape);
				fixture.assertPooledConnectionIdle(true);
				fixture.assertNextTransactionsAreAtomic(shape);
			}
		}
	}

	@Test
	void resetDoesNotWaitForAnotherWritersLock(@TempDir Path directory) throws Exception {
		// Xerial's rollback() would begin again with BEGIN IMMEDIATE, which another writer's lock blocks.
		try (var fixture = new Fixture(directory, new Options().mode(SQLiteConfig.TransactionMode.IMMEDIATE));
				 var locker = DriverManager.getConnection(fixture.url); var lock = locker.createStatement()) {
			var database = fixture.database;
			var outcome = database.transactionWithOutcome(() -> {
				database.useRawConnection(SQLiteConnection.class, connection -> {
					try (var statement = connection.createStatement()) {
						assertThrows(SQLException.class, () -> statement.execute("INSERT OR ROLLBACK INTO entries VALUES (1)"));
						statement.execute("BEGIN");
					}
					return Optional.empty();
				});
				lock.execute("BEGIN IMMEDIATE");
			});
			lock.execute("ROLLBACK");
			assertEquals(TransactionResult.IN_DOUBT, outcome.getResult());
			for (var suppressed : outcome.getFailure().orElseThrow().getSuppressed())
				assertNotEquals(RESET_FAILED, suppressed.getMessage());
			assertFalse(fixture.physical.get(0).isClosed());
			fixture.assertPooledConnectionIdle(true);
			fixture.assertNextTransactionsAreAtomic("writer's lock");
		}
	}

	@Test
	void resetFollowsTheDriversAutocommitSettingRatherThanThePools(@TempDir Path directory) throws Exception {
		try (var fixture = new Fixture(directory, new Options())) {
			var database = fixture.database;
			var outcome = database.transactionWithOutcome(() -> {
				database.query("INSERT INTO entries VALUES (2)").execute();
				// Hikari's wrapper keeps reporting the setting Pyranid gave it, false.
				database.useRawConnection(SQLiteConnection.class, connection -> {
					connection.setAutoCommit(true);
					try (var statement = connection.createStatement()) {
						statement.execute("BEGIN");
						statement.execute("INSERT INTO entries VALUES (5)");
					}
					return Optional.empty();
				});
				throw new IllegalStateException("fail after the callback");
			});
			assertEquals(TransactionResult.IN_DOUBT, outcome.getResult());
			assertEquals(List.of(1, 2), fixture.durableIds());
			// A transaction begun under a true setting would never commit, and would hold every later statement on the connection.
			fixture.assertPooledConnectionIdle(true);
			database.query("INSERT INTO entries VALUES (7)").execute();
			assertEquals(List.of(1, 2, 7), fixture.durableIds());
			fixture.assertNextTransactionsAreAtomic("unguarded autocommit");
		}
	}

	@Test
	void resetThatFailsClosesTheDriverConnection(@TempDir Path directory) throws Exception {
		var failures = List.<Exception>of(new IllegalStateException("reset failed"),
				new SQLiteException("[SQLITE_BUSY] reset blocked", SQLiteErrorCode.SQLITE_BUSY));
		for (int i = 0; i < failures.size(); ++i) {
			var resetFailure = failures.get(i);
			var options = new Options();
			var shape = i + " " + resetFailure;
			try (var fixture = new Fixture(directory.resolve(String.valueOf(i)), options)) {
				var database = fixture.database;
				var outcome = database.transactionWithOutcome(() -> {
					database.query("SELECT count(*) FROM entries").fetchObject(Long.class);
					assertThrows(DatabaseException.class, () -> database.query("INSERT OR ROLLBACK INTO entries VALUES (1)").execute());
					options.faults.resetFailure.set(resetFailure);
				});
				assertEquals(TransactionResult.ROLLED_BACK, outcome.getResult(), shape);
				var suppressed = outcome.getFailure().orElseThrow().getSuppressed();
				if (resetFailure instanceof SQLException) {
					assertEquals(RESET_FAILED, suppressed[0].getMessage(), shape);
					assertSame(resetFailure, suppressed[0].getCause(), shape);
				} else {
					assertSame(resetFailure, suppressed[0], shape);
				}
				assertTrue(fixture.physical.get(0).isClosed(), shape);
				assertEquals(List.of(1), fixture.durableIds(), shape);
			}
		}
	}

	@Test
	void onlySqlitesOwnNoTransactionErrorMeansNothingToRollBack() throws Exception {
		SQLException noTransaction;
		try (var connection = DriverManager.getConnection("jdbc:sqlite::memory:"); var statement = connection.createStatement()) {
			noTransaction = assertThrows(SQLException.class, () -> statement.execute("ROLLBACK"));
		}
		assertTrue(SqliteTransactionReset.rollbackFoundNoTransaction(noTransaction));
		assertFalse(SqliteTransactionReset.rollbackFoundNoTransaction(
				new SQLiteException("[SQLITE_BUSY] The database file is locked (database is locked)", SQLiteErrorCode.SQLITE_BUSY)));
		assertFalse(SqliteTransactionReset.rollbackFoundNoTransaction(
				new SQLiteException("[SQLITE_ERROR] SQL error or missing database (other)", SQLiteErrorCode.SQLITE_ERROR)));
		assertFalse(SqliteTransactionReset.rollbackFoundNoTransaction(
				new SQLiteException(noTransaction.getMessage(), SQLiteErrorCode.SQLITE_BUSY)));
		// A wrapper's copy of the message does not show where it came from.
		assertFalse(SqliteTransactionReset.rollbackFoundNoTransaction(new SQLException(noTransaction.getMessage(), null, 1)));
	}

	@Test
	void resetThatCannotRollBackClosesTheDriverConnectionUnderEitherAutocommitSetting(@TempDir Path directory) throws Exception {
		// With Xerial's setting true, no BEGIN follows the rollback to fail in its place, so only the rollback's own failure
		// shows that the transaction is still open.
		for (boolean driverAutoCommit : new boolean[]{false, true}) {
			try (var fixture = new Fixture(directory.resolve("autocommit-" + driverAutoCommit), new Options())) {
				var database = fixture.database;
				var outcome = database.transactionWithOutcome(() -> {
					database.query("INSERT INTO entries VALUES (2)").execute();
					database.useRawConnection(SQLiteConnection.class, connection -> {
						if (driverAutoCommit) connection.setAutoCommit(true);
						var statement = connection.createStatement();
						if (driverAutoCommit) statement.execute("BEGIN");
						statement.execute("INSERT INTO entries VALUES (5)");
						// An open query keeps the interrupt pending, so SQLite fails every later statement, ROLLBACK included.
						connection.createStatement().executeQuery("SELECT id FROM entries");
						connection.getDatabase().interrupt();
						return Optional.empty();
					});
					throw new IllegalStateException("fail after the callback");
				});
				var shape = "driver autocommit " + driverAutoCommit;
				assertEquals(TransactionResult.IN_DOUBT, outcome.getResult(), shape);
				var resetFailure = Arrays.stream(outcome.getFailure().orElseThrow().getSuppressed())
						.filter(failure -> RESET_FAILED.equals(failure.getMessage())).findFirst().orElseThrow();
				var cause = assertInstanceOf(SQLiteException.class, resetFailure.getCause(), shape);
				assertEquals(SQLiteErrorCode.SQLITE_INTERRUPT, cause.getResultCode(), shape);
				assertTrue(fixture.physical.get(0).isClosed(), shape);
				// Closing rolled back what was open. Restoring Xerial's setting to true committed row 2.
				assertEquals(driverAutoCommit ? List.of(1, 2) : List.of(1), fixture.durableIds(), shape);
			}
		}
	}

	@Test
	void callbackThatClosesTheDriverConnectionFailsLoudly(@TempDir Path directory) throws Exception {
		var options = new Options();
		try (var fixture = new Fixture(directory, options)) {
			var database = fixture.database;
			// Xerial's listener calls crash the JVM on a closed connection, so cleanup must not remove the listener.
			var outcome = database.transactionWithOutcome(() -> {
				database.query("INSERT INTO entries VALUES (2)").execute();
				database.useRawConnection(SQLiteConnection.class, connection -> {
					connection.close();
					return Optional.empty();
				});
			});
			// Closing rolled back row 2, but the check after the callback cannot reach the closed connection.
			assertEquals(TransactionResult.IN_DOUBT, outcome.getResult());
			assertEquals("Cannot verify SQLite transaction continuity", outcome.getFailure().orElseThrow().getMessage());
			var resetFailure = Arrays.stream(outcome.getFailure().orElseThrow().getSuppressed())
					.filter(failure -> RESET_FAILED.equals(failure.getMessage())).findFirst().orElseThrow();
			assertEquals("08003", assertInstanceOf(SQLException.class, resetFailure.getCause()).getSQLState());
			assertEquals(List.of(1), fixture.durableIds());

			// Hikari hands the closed connection out again until its validation notices, and Pyranid refuses it. Hikari validates
			// only after 500 ms idle, so this step assumes no such pause.
			var refused = database.transactionWithOutcome(() -> { database.query("INSERT INTO entries VALUES (3)").execute(); });
			assertEquals(TransactionResult.ROLLED_BACK, refused.getResult());
			assertEquals(List.of(MetricsCollector.PhysicalTransactionBeginFailurePhase.INSTALL_SQLITE_ROLLBACK_LISTENER), options.phases);
			assertEquals("08003", assertInstanceOf(SQLException.class, refused.getFailure().orElseThrow().getCause()).getSQLState());
			assertEquals(1, fixture.physical.size());

			// Hikari validates a connection idle longer than its 500 ms bypass window, and replaces this one.
			Thread.sleep(700);
			var committed = database.transactionWithOutcome(() -> { database.query("INSERT INTO entries VALUES (4)").execute(); });
			assertEquals(TransactionResult.COMMITTED, committed.getResult());
			assertEquals(List.of(1, 4), fixture.durableIds());
			assertEquals(2, fixture.physical.size());
		}
	}

	@Test
	void listenerThatCannotBeInstalledLeavesThePooledConnectionUsable(@TempDir Path directory) throws Exception {
		var installFailure = new IllegalStateException("listener installation failed");
		var options = new Options();
		try (var fixture = new Fixture(directory, options)) {
			var database = fixture.database;
			// The begin fails before autocommit is disabled, so the reset finds Xerial's setting true and must leave SQLite
			// without a transaction.
			options.faults.failInstall.set(installFailure);
			var refused = database.transactionWithOutcome(() -> { database.query("INSERT INTO entries VALUES (2)").execute(); });
			options.faults.failInstall.set(null);
			assertEquals(TransactionResult.ROLLED_BACK, refused.getResult());
			assertEquals(List.of(MetricsCollector.PhysicalTransactionBeginFailurePhase.INSTALL_SQLITE_ROLLBACK_LISTENER), options.phases);
			assertSame(installFailure, refused.getFailure().orElseThrow().getCause());
			assertEquals(0, refused.getFailure().orElseThrow().getSuppressed().length);
			fixture.assertPooledConnectionIdle(true);
			fixture.assertNextTransactionsAreAtomic("install");
		}
	}

	@Test
	void autocommitThatAnUnguardedHandleTurnedOnIsRestoredOnAManualPool(@TempDir Path directory) throws Exception {
		// Xerial's setAutoCommit(true) commits, and its rollback() then refuses, so cleanup resets the connection. Setting
		// autocommit back to false makes Xerial begin in the configured mode, which another writer's lock can make fail, and
		// cleanup then closes Xerial's connection as for any setting it cannot restore.
		for (boolean locked : new boolean[]{false, true}) {
			var options = new Options().mode(SQLiteConfig.TransactionMode.IMMEDIATE).pool(config -> config.setAutoCommit(false));
			var shape = locked ? "locked" : "free";
			try (var fixture = new Fixture(directory.resolve(shape), options);
					 var locker = DriverManager.getConnection(fixture.url); var lock = locker.createStatement()) {
				var database = fixture.database;
				var outcome = database.transactionWithOutcome(() -> {
					database.query("INSERT INTO entries VALUES (2)").execute();
					database.useRawConnection(SQLiteConnection.class, connection -> {
						connection.setAutoCommit(true);
						return Optional.empty();
					});
					if (locked) lock.execute("BEGIN IMMEDIATE");
				});
				if (locked) lock.execute("ROLLBACK");
				assertEquals(TransactionResult.IN_DOUBT, outcome.getResult(), shape);
				assertEquals(List.of(1, 2), fixture.durableIds(), shape);
				var driver = fixture.physical.get(0);
				assertEquals(locked, driver.isClosed(), shape);
				if (locked) {
					var restoreFailure = Arrays.stream(outcome.getFailure().orElseThrow().getSuppressed())
							.filter(failure -> "Unable to set database connection autocommit value to 'false'".equals(failure.getMessage()))
							.findFirst().orElseThrow();
					assertEquals(SQLiteErrorCode.SQLITE_BUSY, assertInstanceOf(SQLiteException.class, restoreFailure.getCause()).getResultCode());
				} else {
					assertEquals(SQLiteConfig.TransactionMode.IMMEDIATE, driver.getCurrentTransactionMode(), shape);
					fixture.assertPooledConnectionIdle(false);
					fixture.assertNextTransactionsAreAtomic(shape);
				}
			}
		}
	}

	@Test
	void settingThatCannotBeRestoredClosesTheDriverConnection(@TempDir Path directory) throws Exception {
		var restoreFailure = new IllegalStateException("isolation restore failed");
		for (boolean reset : new boolean[]{false, true}) {
			var options = new Options();
			var shape = reset ? "reset" : "committed";
			try (var fixture = new Fixture(directory.resolve(shape), options)) {
				var database = fixture.database;
				var outcome = database.transactionWithOutcome(TransactionOptions.withIsolation(TransactionIsolation.READ_UNCOMMITTED).build(), () -> {
					database.query("INSERT INTO entries VALUES (2)").execute();
					if (reset)
						assertThrows(DatabaseException.class, () -> database.query("INSERT OR ROLLBACK INTO entries VALUES (1)").execute());
					options.faults.failIsolationRestore.set(restoreFailure);
				});
				options.faults.failIsolationRestore.set(null);
				assertEquals(reset ? TransactionResult.ROLLED_BACK : TransactionResult.COMMITTED, outcome.getResult(), shape);
				var failure = outcome.getFailure().orElseThrow();
				assertTrue(failure == restoreFailure || Arrays.asList(failure.getSuppressed()).contains(restoreFailure), shape);
				// The connection's settings are unknown, so cleanup closes Xerial's connection. Until Hikari validates it, which it
				// does only after 500 ms idle, the pool hands it out again and a transaction refuses it at begin.
				assertTrue(fixture.physical.get(0).isClosed(), shape);
				assertEquals(reset ? List.of(1) : List.of(1, 2), fixture.durableIds(), shape);
				var refused = database.transactionWithOutcome(() -> { database.query("INSERT INTO entries VALUES (3)").execute(); });
				assertEquals(TransactionResult.ROLLED_BACK, refused.getResult(), shape);
				assertEquals(List.of(MetricsCollector.PhysicalTransactionBeginFailurePhase.INSTALL_SQLITE_ROLLBACK_LISTENER), options.phases, shape);
				assertEquals(1, fixture.physical.size(), shape);
			}
		}
	}

	@Test
	void statementThatRanWhileAutocommitWasOnDoesNotBlockTheNextTransaction(@TempDir Path directory) throws Exception {
		// Under explicit_readonly, Xerial refuses the read-only setting, and the upgrade of a DEFERRED transaction, once a
		// statement has run, until a commit or rollback. It counts a statement that ran while autocommit was on, such as Hikari's
		// validation when it creates a connection and after 500 ms idle, so the begin forgets it.
		var options = new Options().driver(settings -> settings.setExplicitReadOnly(true));
		try (var fixture = new Fixture(directory, options)) {
			var database = fixture.database;
			var driver = fixture.physical.get(0);
			var readOnly = TransactionOptions.withReadOnly(true).build();
			// The validation when Hikari created the connection ran a statement.
			assertTrue(driver.isFirstStatementExecuted());
			for (int round = 0; round < 2; ++round) {
				// Hikari validates the connection again once it has been idle longer than its 500 ms bypass window.
				if (round == 1) Thread.sleep(700);
				var read = database.transactionWithOutcome(readOnly,
						() -> database.query("SELECT count(*) FROM entries").fetchObject(Long.class));
				assertEquals(TransactionResult.COMMITTED, read.getResult(), "round " + round);
				assertEquals(Optional.of((long) round + 1), read.getAttemptedValue(), "round " + round);
				if (round == 1) Thread.sleep(700);
				int id = round + 2;
				var written = database.transactionWithOutcome(() -> { database.query("INSERT INTO entries VALUES (" + id + ")").execute(); });
				assertEquals(TransactionResult.COMMITTED, written.getResult(), "round " + round);
			}
			assertEquals(List.of(), options.phases);
			assertEquals(List.of(1, 2, 3), fixture.durableIds());
			assertEquals(1, fixture.physical.size());
		}
	}

	@Test
	void sharedCacheLockMakesTheResetCloseTheDriverConnection(@TempDir Path directory) throws Exception {
		// In shared-cache mode, SQLite compiles no statement while another connection in the cache holds an exclusive lock, so
		// the reset cannot roll back and closes Xerial's connection. The pool replaces it once it validates it.
		var options = new Options().sharedCache();
		try (var fixture = new Fixture(directory, options);
				 var locker = DriverManager.getConnection(fixture.url); var lock = locker.createStatement()) {
			var database = fixture.database;
			var outcome = database.transactionWithOutcome(() -> {
				database.query("INSERT INTO entries VALUES (2)").execute();
				assertThrows(DatabaseException.class, () -> database.query("INSERT OR ROLLBACK INTO entries VALUES (1)").execute());
				lock.execute("BEGIN EXCLUSIVE");
			});
			lock.execute("ROLLBACK");
			assertEquals(TransactionResult.ROLLED_BACK, outcome.getResult());
			var resetFailure = Arrays.stream(outcome.getFailure().orElseThrow().getSuppressed())
					.filter(failure -> RESET_FAILED.equals(failure.getMessage())).findFirst().orElseThrow();
			var cause = assertInstanceOf(SQLiteException.class, resetFailure.getCause());
			assertEquals(SQLiteErrorCode.SQLITE_LOCKED_SHAREDCACHE, cause.getResultCode());
			assertTrue(fixture.physical.get(0).isClosed());
			assertEquals(List.of(1), fixture.durableIds());

			// Hikari validates a connection idle longer than its 500 ms bypass window, and replaces this one.
			Thread.sleep(700);
			var committed = database.transactionWithOutcome(() -> { database.query("INSERT INTO entries VALUES (4)").execute(); });
			assertEquals(TransactionResult.COMMITTED, committed.getResult());
			assertEquals(List.of(1, 4), fixture.durableIds());
			assertEquals(2, fixture.physical.size());
		}
	}

	@Test
	void listenerThatCannotBeRemovedClosesTheDriverConnection(@TempDir Path directory) throws Exception {
		var removalFailure = new IllegalStateException("listener removal failed");
		var options = new Options();
		try (var fixture = new Fixture(directory, options)) {
			var database = fixture.database;
			var outcome = database.transactionWithOutcome(() -> {
				database.query("INSERT INTO entries VALUES (2)").execute();
				options.faults.failRemoval.set(removalFailure);
			});
			assertEquals(TransactionResult.COMMITTED, outcome.getResult());
			assertSame(removalFailure, outcome.getFailure().orElseThrow());
			assertTrue(fixture.physical.get(0).isClosed());
			assertEquals(List.of(1, 2), fixture.durableIds());
		}
	}

	/** Sends SQL text through the guarded handle while the peer throws at the commit in it, and returns the failure. */
	private static DatabaseException commitWithThrowingPeer(Database database, PeerListener peer, String sql) {
		peer.armed.set(true);
		var failure = assertThrows(DatabaseException.class, () -> database.useRawConnection(connection -> {
			try (var statement = connection.createStatement()) {
				statement.executeUpdate(sql);
			}
			return Optional.empty();
		}));
		assertFalse(peer.armed.get());
		return failure;
	}

	/** Failures that the fixture's driver connections throw while set. */
	private static final class Faults {
		private final AtomicReference<String> failSql = new AtomicReference<>();
		private final AtomicReference<Exception> statementFailure = new AtomicReference<>();
		private final AtomicReference<RuntimeException> failInstall = new AtomicReference<>();
		private final AtomicReference<RuntimeException> failRemoval = new AtomicReference<>();
		private final AtomicReference<RuntimeException> failIsolationRestore = new AtomicReference<>();
		/** Thrown when Pyranid's reset reads the driver's autocommit setting. */
		private final AtomicReference<Exception> resetFailure = new AtomicReference<>();
		/** Runs once, just before Xerial next sends its {@code BEGIN} in the configured mode. */
		private final AtomicReference<SqlAction> beforeNextBegin = new AtomicReference<>();
		/** How many more times turning off {@code query_only} through statement text fails. */
		private final AtomicInteger queryOnlyClearFailures = new AtomicInteger();
		private final AtomicBoolean queryOnlyRestoreFailure = new AtomicBoolean();
		private final AtomicReference<Boolean> partialReadOnlySetup = new AtomicReference<>();
		private final AtomicReference<SQLException> queryOnlySnapshotFailure = new AtomicReference<>();
		/** Runs in place of the next {@code commit()}, to stand in for what SQLite can do. */
		private final AtomicReference<CommitReplacement> replaceNextCommit = new AtomicReference<>();
		/** Pyranid's listener, as last added to a driver connection. */
		private final AtomicReference<SQLiteCommitListener> pyranidListener = new AtomicReference<>();
		/** How many times Xerial's own {@code commit()} or {@code rollback()} threw. */
		private final AtomicInteger driverCompletionFailures = new AtomicInteger();

		/** Preparing SQL that starts with {@code sql} throws {@code failure}. */
		void failSql(String sql, Exception failure) {
			this.statementFailure.set(failure);
			this.failSql.set(sql);
		}
	}

	@FunctionalInterface
	private interface SqlAction {
		void run() throws SQLException;
	}

	@FunctionalInterface
	private interface CommitReplacement {
		void commit(JDBC4Connection connection, SQLiteCommitListener pyranidListener) throws SQLException;
	}

	private enum ListenerOrder {
		PEER_FIRST, PYRANID_FIRST;

		/**
		 * Xerial calls its listeners from an unordered snapshot. Let SQLite fire the next native event through one listener,
		 * then restore the two real registrations before dispatch, so a peer can still remove itself during its callback.
		 */
		void dispatchNext(SQLiteConnection driver, SQLiteCommitListener pyranid, SQLiteCommitListener peer) {
			var first = this == PEER_FIRST ? peer : pyranid;
			var second = this == PEER_FIRST ? pyranid : peer;
			driver.removeCommitListener(pyranid);
			driver.removeCommitListener(peer);
			driver.addCommitListener(new SQLiteCommitListener() {
				private void dispatch(Consumer<SQLiteCommitListener> notify) {
					driver.removeCommitListener(this);
					driver.addCommitListener(pyranid);
					driver.addCommitListener(peer);
					notify.accept(first);
					notify.accept(second);
				}

				@Override public void onCommit() { dispatch(SQLiteCommitListener::onCommit); }

				@Override public void onRollback() { dispatch(SQLiteCommitListener::onRollback); }
			});
		}
	}

	/** When armed, throws at the next commit, optionally removing itself first. */
	private static final class PeerListener implements SQLiteCommitListener {
		private final SQLiteConnection owner;
		private final boolean removeItself;
		private final AtomicBoolean armed = new AtomicBoolean();

		PeerListener(SQLiteConnection owner, boolean removeItself) {
			this.owner = owner;
			this.removeItself = removeItself;
		}

		@Override public void onCommit() {
			if (!this.armed.getAndSet(false)) return;
			if (this.removeItself) this.owner.removeCommitListener(this);
			throw new IllegalStateException("peer commit listener failed");
		}

		@Override public void onRollback() {}
	}

	/** How to build a {@link Fixture}. Begin failures are recorded in {@link #phases}. */
	private static final class Options {
		private Consumer<HikariConfig> pool = config -> {};
		private Consumer<SQLiteConfig> driver = settings -> {};
		private UnaryOperator<DataSource> wrapper = source -> source;
		private boolean sharedCache;
		private final Faults faults = new Faults();
		private final List<MetricsCollector.PhysicalTransactionBeginFailurePhase> phases = new ArrayList<>();
		/** The commit and rollback callbacks, in order: "commit", "commit failed", "rollback" or "rollback failed". */
		private final List<String> completions = new ArrayList<>();

		Options pool(Consumer<HikariConfig> pool) { this.pool = pool; return this; }

		Options driver(Consumer<SQLiteConfig> driver) { this.driver = this.driver.andThen(driver); return this; }

		Options mode(SQLiteConfig.TransactionMode mode) { return driver(settings -> settings.setTransactionMode(mode)); }

		/** Wraps the pool before Pyranid uses it. */
		Options wrapper(UnaryOperator<DataSource> wrapper) { this.wrapper = wrapper; return this; }

		/** Opens every connection, the fixture's own included, in SQLite's shared-cache mode. */
		Options sharedCache() { this.sharedCache = true; return this; }
	}

	/** A pool of one connection over a file database with an {@code entries} table holding row 1. */
	private static final class Fixture implements AutoCloseable {
		private final String url;
		private final List<JDBC4Connection> physical = new ArrayList<>();
		private final HikariDataSource pool;
		private final Database database;

		Fixture(Path directory, Options options) throws Exception {
			Files.createDirectories(directory);
			var path = directory.resolve("entries.db").toString();
			var file = options.sharedCache ? "file:" + path + "?cache=shared" : path;
			this.url = "jdbc:sqlite:" + file;
			try (var setup = DriverManager.getConnection(this.url); var statement = setup.createStatement()) {
				statement.execute("CREATE TABLE entries (id INTEGER PRIMARY KEY)");
				statement.execute("CREATE TABLE codes (code TEXT UNIQUE ON CONFLICT ROLLBACK)");
				statement.execute("CREATE TABLE guarded (id INTEGER)");
				// With foreign keys enforced, a dangling reference fails the COMMIT before SQLite calls the commit hook.
				statement.execute("CREATE TABLE refs (entry INTEGER REFERENCES entries(id) DEFERRABLE INITIALLY DEFERRED)");
				statement.execute("CREATE TRIGGER no_99 BEFORE INSERT ON guarded WHEN NEW.id = 99 "
						+ "BEGIN SELECT RAISE(ROLLBACK, 'no 99'); END");
				statement.execute("INSERT INTO entries VALUES (1)");
				statement.execute("INSERT INTO codes VALUES ('taken')");
			}
			var settings = new SQLiteConfig();
			settings.setBusyTimeout(50);
			options.driver.accept(settings);
			var properties = settings.toProperties();
			var faults = options.faults;
			DataSource source = new SQLiteDataSource() {
				@Override public Connection getConnection() throws SQLException {
					var connection = new JDBC4Connection(url, file, properties) {
						@Override protected String transactionPrefix() {
							SqlAction action = faults.beforeNextBegin.getAndSet(null);
							if (action != null) {
								try {
									action.run();
								} catch (SQLException e) {
									throw new IllegalStateException(e);
								}
							}
							return super.transactionPrefix();
						}

						@Override public PreparedStatement prepareStatement(String sql) throws SQLException {
							String failing = faults.failSql.get();
							if (failing != null && sql.startsWith(failing)) throw thrown(faults.statementFailure.get());
							return super.prepareStatement(sql);
						}

						@Override public void setReadOnly(boolean readOnly) throws SQLException {
							super.setReadOnly(readOnly);
							Boolean flag = faults.partialReadOnlySetup.getAndSet(null);
							if (flag != null) {
								try (var statement = createStatement()) { statement.executeUpdate("PRAGMA query_only = " + flag); }
								throw new SQLException("setReadOnly failed after changing both settings");
							}
						}

						@Override public Statement createStatement() throws SQLException {
							checkOpen();
							return new JDBC4Statement(this) {
								@Override public int executeUpdate(String sql) throws SQLException {
									if (sql.startsWith("SELECT 1 LIMIT")) {
										var readFailure = faults.queryOnlySnapshotFailure.getAndSet(null);
										if (readFailure != null) throw readFailure;
									}
									if (sql.equals("PRAGMA query_only = true") && faults.queryOnlyRestoreFailure.getAndSet(false))
										throw new SQLiteException("query_only restore failed", SQLiteErrorCode.SQLITE_IOERR);
									if (sql.equals("PRAGMA query_only = false")
											&& faults.queryOnlyClearFailures.getAndUpdate(count -> Math.max(0, count - 1)) > 0)
										throw new SQLiteException("[SQLITE_IOERR] query_only could not be changed", SQLiteErrorCode.SQLITE_IOERR);
									return super.executeUpdate(sql);
								}
							};
						}

						@Override public void commit() throws SQLException {
							CommitReplacement replacement = faults.replaceNextCommit.getAndSet(null);
							if (replacement != null) {
								replacement.commit(this, faults.pyranidListener.get());
								return;
							}
							try {
								super.commit();
							} catch (SQLException | RuntimeException failure) {
								faults.driverCompletionFailures.incrementAndGet();
								throw failure;
							}
						}

						@Override public void rollback() throws SQLException {
							try {
								super.rollback();
							} catch (SQLException | RuntimeException failure) {
								faults.driverCompletionFailures.incrementAndGet();
								throw failure;
							}
						}

						@Override public boolean getAutoCommit() throws SQLException {
							Exception failure = faults.resetFailure.get();
							if (failure != null && StackWalker.getInstance().walk(frames -> frames.anyMatch(
									frame -> frame.getClassName().equals(SqliteTransactionReset.class.getName()))))
								throw thrown(failure);
							return super.getAutoCommit();
						}

						@Override public void setTransactionIsolation(int level) throws SQLException {
							RuntimeException failure = faults.failIsolationRestore.get();
							if (failure != null) throw failure;
							super.setTransactionIsolation(level);
						}

						@Override public void addCommitListener(SQLiteCommitListener listener) {
							RuntimeException failure = faults.failInstall.get();
							if (failure != null) throw failure;
							super.addCommitListener(listener);
							if (listener.toString().equals("Pyranid SQLite rollback listener")) faults.pyranidListener.set(listener);
						}

						@Override public void removeCommitListener(SQLiteCommitListener listener) {
							super.removeCommitListener(listener);
							RuntimeException failure = faults.failRemoval.get();
							if (failure != null) throw failure;
						}
					};
					Function.create(connection, "interrupt_now", new Function() {
						@Override protected void xFunc() throws SQLException {
							connection.getDatabase().interrupt();
							result(0);
						}
					});
					physical.add(connection);
					return connection;
				}
			};
			var config = new HikariConfig();
			config.setDataSource(source);
			config.setMaximumPoolSize(1);
			options.pool.accept(config);
			this.pool = new HikariDataSource(config);
			var collector = new MetricsCollector() {
				@Override public void didFailToBeginPhysicalTransaction(Transaction transaction, TransactionIsolation isolation,
						PhysicalTransactionBeginFailurePhase phase, DatabaseType databaseType, Throwable failure) {
					options.phases.add(phase);
				}

				@Override public void didCommitPhysicalTransaction(Transaction transaction, DatabaseType databaseType, Duration duration) {
					options.completions.add("commit");
				}

				@Override public void didFailToCommitPhysicalTransaction(Transaction transaction, DatabaseType databaseType,
						Duration duration, Throwable failure) {
					options.completions.add("commit failed");
				}

				@Override public void didRollbackPhysicalTransaction(Transaction transaction, DatabaseType databaseType, Duration duration) {
					options.completions.add("rollback");
				}

				@Override public void didFailToRollbackPhysicalTransaction(Transaction transaction, DatabaseType databaseType,
						Duration duration, Throwable failure) {
					options.completions.add("rollback failed");
				}
			};
			this.database = Database.with(options.wrapper.apply(this.pool), DatabaseType.SQLITE).metricsCollector(collector).build();
		}

		private static SQLException thrown(Exception failure) {
			if (failure instanceof SQLException sqlFailure) return sqlFailure;
			throw (RuntimeException) failure;
		}

		/** The pooled driver connection has the given JDBC autocommit setting and a transaction open only if it is false. */
		void assertPooledConnectionIdle(boolean autoCommit) throws SQLException {
			try (var pooled = this.pool.getConnection()) {
				var driver = pooled.unwrap(SQLiteConnection.class);
				assertEquals(autoCommit, driver.getAutoCommit());
				boolean transactionOpen;
				try (var ignored = driver.prepareStatement("PRAGMA temp.synchronous = OFF")) {
					transactionOpen = false;
				} catch (SQLException expected) {
					transactionOpen = true;
				}
				assertEquals(!autoCommit, transactionOpen);
			}
		}

		/**
		 * Hikari's validation runs a statement, and Xerial counts it against the transaction until a commit or rollback. Pyranid
		 * forgets it when it begins a transaction, but not behind a wrapper that hides Xerial's connection. Under
		 * explicit_readonly in DEFERRED mode, the next transaction's first read-write statement then cannot upgrade it. That
		 * transaction's rollback clears the count.
		 */
		void forgetValidationStatement() throws SQLException {
			var refused = this.database.transactionWithOutcome(() -> this.database.query("SELECT count(*) FROM entries").fetchObject(Long.class));
			assertEquals(TransactionResult.ROLLED_BACK, refused.getResult());
			var failure = refused.getFailure().orElseThrow().getMessage();
			assertTrue(failure.contains("A statement has already been executed on this connection; cannot upgrade to write transaction"), failure);
			assertFalse(this.physical.get(0).isFirstStatementExecuted());
		}

		/** An atomic failure, a rollback-only transaction and a commit, all on the same pooled connection. */
		void assertNextTransactionsAreAtomic(String shape) throws SQLException {
			List<Integer> before = durableIds();
			var failed = this.database.transactionWithOutcome(() -> {
				this.database.query("INSERT INTO entries VALUES (20)").execute();
				this.database.query("INSERT INTO entries VALUES (1)").execute();
			});
			assertEquals(TransactionResult.ROLLED_BACK, failed.getResult(), shape);
			var rollbackOnly = this.database.transactionWithOutcome(() -> {
				this.database.query("INSERT INTO entries VALUES (30)").execute();
				this.database.currentTransaction().orElseThrow().setRollbackOnly(true);
			});
			assertEquals(TransactionResult.ROLLED_BACK, rollbackOnly.getResult(), shape);
			assertTrue(rollbackOnly.getFailure().isEmpty(), shape);
			var committed = this.database.transactionWithOutcome(() -> {
				this.database.query("INSERT INTO entries VALUES (40)").execute();
			});
			assertEquals(TransactionResult.COMMITTED, committed.getResult(), shape);
			assertTrue(committed.getFailure().isEmpty(), shape);
			var expected = new ArrayList<>(before);
			expected.add(40);
			assertEquals(expected, durableIds(), shape);
			assertEquals(1, this.physical.size(), shape);
		}

		/** Reads through a separate connection, so it sees only committed rows. */
		List<Integer> durableIds() throws SQLException {
			var ids = new ArrayList<Integer>();
			try (var reader = DriverManager.getConnection(this.url); var statement = reader.createStatement();
					 var rows = statement.executeQuery("SELECT id FROM entries ORDER BY id")) {
				while (rows.next()) ids.add(rows.getInt(1));
			}
			return ids;
		}

		@Override public void close() {
			this.pool.close();
		}
	}

	/** Replaces every driver exception, as some wrappers do. A hiding one also refuses to unwrap. */
	private record TranslatingDataSource(DataSource pool, boolean hiding, boolean translateErrors) implements DataSource {
		TranslatingDataSource(DataSource pool, boolean hiding) { this(pool, hiding, true); }
		TranslatingDataSource(DataSource pool) { this(pool, false); }

		@Override public Connection getConnection() throws SQLException {
			return (Connection) translating(Connection.class, this.pool.getConnection(), this.hiding, this.translateErrors);
		}

		@Override public Connection getConnection(String user, String password) { throw new UnsupportedOperationException(); }

		@Override public PrintWriter getLogWriter() { return null; }

		@Override public void setLogWriter(PrintWriter out) {}

		@Override public void setLoginTimeout(int seconds) {}

		@Override public int getLoginTimeout() { return 0; }

		@Override public Logger getParentLogger() { throw new UnsupportedOperationException(); }

		@Override public <T> T unwrap(Class<T> type) throws SQLException { return this.pool.unwrap(type); }

		@Override public boolean isWrapperFor(Class<?> type) throws SQLException { return this.pool.isWrapperFor(type); }

		private static Object translating(Class<?> type, Object target, boolean hiding, boolean translateErrors) {
			return Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, (proxy, method, arguments) -> {
				if (hiding && method.getName().equals("isWrapperFor")) return false;
				if (hiding && method.getName().equals("unwrap")) throw new SQLException("translated: not a wrapper");
				Object result;
				try {
					result = method.invoke(target, arguments);
				} catch (InvocationTargetException e) {
					Throwable cause = e.getCause();
					if (translateErrors && cause instanceof SQLException failure)
						throw new SQLException("translated: " + failure.getMessage(), failure.getSQLState(), failure.getErrorCode(), failure);
					throw cause;
				}
				Class<?> returned = method.getReturnType();
				boolean jdbc = returned.isInterface() && returned.getPackageName().equals("java.sql") && result != null
						&& !method.getName().equals("unwrap");
				return jdbc ? translating(returned, result, hiding, translateErrors) : result;
			});
		}
	}
}
