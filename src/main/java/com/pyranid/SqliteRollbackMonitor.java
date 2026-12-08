/*
 * Copyright 2026 Revetware LLC.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at https://www.apache.org/licenses/LICENSE-2.0
 */

package com.pyranid;

import org.jspecify.annotations.Nullable;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Set;
import java.util.logging.Logger;

/** Tracks one SQLite transaction. The optional driver listener holds no reference to the Transaction itself. */
final class SqliteRollbackMonitor {
	private static final String ACTIVE_TRANSACTION_ERROR =
			"[SQLITE_ERROR] SQL error or missing database (Safety level may not be changed inside a transaction)";
	private static final Logger LOGGER = Logger.getLogger(SqliteRollbackMonitor.class.getName());
	/**
	 * Xerial's private set of commit listeners, by the class of its database object, or {@code null} where it cannot be read.
	 * On the module path, Xerial opens no package, so reading it needs {@code --add-opens}. The value is a JDK reflection
	 * object, so the cache does not pin Pyranid's class loader.
	 */
	private static final ClassValue<Field> COMMIT_LISTENERS = new ClassValue<>() {
		@Override
		protected @Nullable Field computeValue(Class<?> databaseType) {
			for (Class<?> type = databaseType; type != null; type = type.getSuperclass()) {
				Field field;
				try {
					field = type.getDeclaredField("commitListeners");
				} catch (NoSuchFieldException absent) {
					continue;
				} catch (RuntimeException unavailable) {
					return null;
				}
				try {
					field.setAccessible(true);
					return field;
				} catch (RuntimeException refused) {
					LOGGER.fine(() -> "Unable to read the SQLite driver's commit listeners, so Pyranid cannot tell that its "
							+ "listener is the only one, and outcomes that depend on it stay IN_DOUBT: " + refused);
					return null;
				}
			}
			return null;
		}
	};
	private final Connection connection;
	private final @Nullable Registration registration;
	private volatile boolean rolledBack;
	private volatile boolean commitObserved;
	private volatile boolean rollbackDuringUnguardedJdbc;
	private volatile boolean driverCallbackFailed;
	// Application access and continuity checks are serialized by the transaction's connection lock.
	private int unguardedDepth;
	private boolean unguardedJdbcUsed;
	// Whether Pyranid's listener was the only commit listener once installed. A peer present then can hide a commit and
	// leave before completion.
	private boolean aloneAtInstall;
	private boolean checkRequired;
	private Continuity continuity = Continuity.USABLE;
	private @Nullable Throwable checkFailure;
	private @Nullable SQLException pendingFailure;

	/** {@code PENDING} is only returned by {@link #checkContinuity()}. It is never the recorded continuity. */
	enum Continuity { USABLE, NO_TRANSACTION, INCONCLUSIVE, PENDING }

	private record Registration(Method add, Method remove, @Nullable Method readDatabase, Object listener) {}

	/** What one check found, and the failure behind a {@code PENDING} or {@code INCONCLUSIVE} result. */
	record Probe(Continuity continuity, @Nullable Throwable failure) {}

	/** What the listener had seen before Pyranid sent its own commit or rollback, to tell what that call did. */
	record Notifications(boolean commit, boolean rollback) {}

	/** What a failed {@code commit()} did, as far as the listener and SQLite show. */
	enum CommitFailure { APPLIED, NOT_APPLIED, UNKNOWN }

	private SqliteRollbackMonitor(Connection connection) {
		this.connection = connection;
		this.registration = null;
	}

	private SqliteRollbackMonitor(SqliteDialect.NativeConnection handle, Class<?> listenerType)
			throws NoSuchMethodException {
		this.connection = (Connection) handle.connection();
		Method add = handle.type().getMethod("addCommitListener", listenerType);
		Method remove = handle.type().getMethod("removeCommitListener", listenerType);
		Method readDatabase;
		try {
			readDatabase = handle.type().getMethod("getDatabase");
		} catch (NoSuchMethodException unavailable) {
			readDatabase = null;
		}
		Object listener = Proxy.newProxyInstance(listenerType.getClassLoader(), new Class<?>[]{listenerType},
				(proxy, method, args) -> switch (method.getName()) {
					case "onRollback" -> { this.rolledBack = true; yield null; }
					case "onCommit" -> { this.commitObserved = true; yield null; }
					case "hashCode" -> System.identityHashCode(proxy);
					case "equals" -> proxy == args[0];
					case "toString" -> "Pyranid SQLite rollback listener";
					default -> throw new UnsupportedOperationException(method.getName());
				});
		this.registration = new Registration(add, remove, readDatabase, listener);
	}

	static SqliteRollbackMonitor prepare(Connection connection) throws SQLException {
		SqliteDialect.NativeConnection handle = SqliteDialect.nativeConnection(connection);
		if (handle == null) return new SqliteRollbackMonitor(connection);
		try {
			Class<?> listener = Class.forName("org.sqlite.SQLiteCommitListener", false, handle.type().getClassLoader());
			return new SqliteRollbackMonitor(handle, listener);
		} catch (ClassNotFoundException | NoSuchMethodException unavailable) {
			return new SqliteRollbackMonitor((Connection) handle.connection());
		}
	}

	/**
	 * Checks once whether SQLite has a transaction open on the connection, apart from any transaction's record. {@code USABLE}
	 * means one is open, whoever began it.
	 */
	static Probe probe(Connection connection) {
		SqliteRollbackMonitor check = new SqliteRollbackMonitor(connection);
		check.checkRequired = true;
		Continuity continuity = check.checkContinuity();
		return new Probe(continuity, continuity == Continuity.PENDING ? check.pendingFailure : check.checkFailure);
	}

	/**
	 * Checks once whether SQLite has a transaction open, apart from this monitor's record. The check uses Xerial's own
	 * connection when a wrapper exposes it, so a wrapper that replaces the driver's exceptions does not hide the answer.
	 */
	Probe probeEngine() {
		return probe(this.connection);
	}

	boolean hasNativeListener() { return this.registration != null; }

	boolean rolledBack() { return this.rolledBack; }

	Notifications notifications() { return new Notifications(this.commitObserved, this.rolledBack); }

	/** Whether the listener saw SQLite roll back since {@code before}: a {@code ROLLBACK} Pyranid sent in between applied. */
	boolean rolledBackSince(Notifications before) {
		return this.registration != null && !before.rollback() && this.rolledBack;
	}

	/**
	 * Tells what a failed {@code commit()} did. Xerial's {@code commit()} sends {@code COMMIT} and then begins the next
	 * transaction in the configured mode, so its failure can come from either statement. SQLite takes the commit's lock before
	 * it calls the commit hook, which it calls only for a transaction that wrote, and once it has called the hook, any failure
	 * rolls the transaction back and calls the rollback hook. A {@code COMMIT} that fails before the hook leaves the
	 * transaction open.
	 * <ul>
	 * <li>{@code APPLIED}: the listener saw the commit and no rollback, SQLite has no transaction open, and the failure is one
	 * that {@code BEGIN} meets: a lock, a shared-cache lock, a read-only connection or an interrupt.</li>
	 * <li>{@code NOT_APPLIED}: the listener saw neither, and SQLite still has the transaction open.</li>
	 * </ul>
	 * A peer listener that throws hides a notification, but then its exception, not Xerial's, leaves {@code commit()}, so only
	 * Xerial's own exception counts. {@code NOT_APPLIED} also means that nothing committed before the call, which a peer that
	 * hid an earlier commit, followed by a {@code BEGIN}, would make false: see {@link #listenerAloneSawEveryCommit()}.
	 * https://github.com/sqlite/sqlite/blob/version-3.54.1/src/vdbeaux.c#L2960-L3003
	 * https://github.com/sqlite/sqlite/blob/version-3.54.1/src/vdbeaux.c#L3430-L3447
	 * https://github.com/sqlite/sqlite/blob/version-3.54.1/src/vdbe.c#L4168-L4203
	 */
	CommitFailure classifyCommitFailure(Notifications before, SQLException failure) {
		if (this.registration == null || !"org.sqlite.SQLiteException".equals(failure.getClass().getName())
				|| before.commit() || before.rollback() || this.rolledBack)
			return CommitFailure.UNKNOWN;
		if (this.commitObserved)
			return beginFailure(failure.getErrorCode()) && probe(this.connection).continuity() == Continuity.NO_TRANSACTION
					? CommitFailure.APPLIED : CommitFailure.UNKNOWN;
		return listenerAloneSawEveryCommit() && probe(this.connection).continuity() == Continuity.USABLE
				? CommitFailure.NOT_APPLIED : CommitFailure.UNKNOWN;
	}

	/** Xerial reports primary result codes: SQLITE_BUSY, SQLITE_LOCKED, SQLITE_READONLY and SQLITE_INTERRUPT. */
	private static boolean beginFailure(int errorCode) {
		return errorCode == 5 || errorCode == 6 || errorCode == 8 || errorCode == 9;
	}

	/**
	 * Whether the listener would have seen any commit of a write in this transaction. A peer listener that throws before
	 * Pyranid's hides a commit: an unguarded handle can catch that failure, and a guarded {@code Statement.executeUpdate} of
	 * several statements can go on in the same call. So only with the listener installed, no unguarded JDBC in this
	 * transaction, and no such guarded call failed with anything but a {@code SQLException}.
	 */
	private boolean listenerSeesEveryCommit() {
		return this.registration != null && !this.unguardedJdbcUsed && !this.driverCallbackFailed;
	}

	/**
	 * Whether the listener's silence shows that nothing committed in this transaction. SQLite calls the commit hook for every
	 * commit of a write, but a peer listener that Xerial calls first and that throws hides the commit from Pyranid's, and its
	 * failure can reach the caller as SQLite's own report: a later statement in the same SQL text fails, or Xerial's
	 * {@code explicit_readonly} upgrade goes on to its {@code BEGIN IMMEDIATE}. So no other listener may have been registered
	 * when Pyranid's was installed, which also catches one that removes itself in its callback, or when this is asked, and
	 * {@link #listenerSeesEveryCommit()} must hold: no unguarded handle, which could have added and removed one.
	 */
	private boolean listenerAloneSawEveryCommit() {
		return listenerSeesEveryCommit() && this.aloneAtInstall && onlyCommitListener();
	}

	/**
	 * Whether SQLite ended the transaction with nothing written. SQLite calls the commit hook for every commit of a write and
	 * the rollback hook for every rollback of an open transaction, so a transaction that ended unseen by the listener was
	 * ended by a commit of nothing, such as Xerial's {@code explicit_readonly} upgrade, which commits the transaction before
	 * its {@code BEGIN IMMEDIATE}, which can then fail on a lock. That holds only while the listener sees every notification:
	 * see {@link #listenerAloneSawEveryCommit()}.
	 */
	boolean endedWithNothingWritten() {
		return this.continuity == Continuity.NO_TRANSACTION && !this.commitObserved && !this.rolledBack
				&& listenerAloneSawEveryCommit();
	}

	/**
	 * Whether Pyranid's listener is the only commit listener on Xerial's connection. Xerial keeps its listeners in a private
	 * set, which this reads, and answers false if it cannot.
	 */
	private boolean onlyCommitListener() {
		Registration registration = this.registration;
		if (registration == null || registration.readDatabase() == null) return false;
		try {
			Object database = registration.readDatabase().invoke(this.connection);
			if (database == null) return false;
			Field field = COMMIT_LISTENERS.get(database.getClass());
			if (field == null) return false;
			// Xerial changes the set only through calls on this connection, which no other thread makes while Pyranid
			// begins or completes the transaction.
			return field.get(database) instanceof Set<?> listeners && listeners.size() == 1
					&& listeners.contains(registration.listener());
		} catch (ReflectiveOperationException | RuntimeException unavailable) {
			return false;
		}
	}

	/** The completion found nothing to roll back and nothing committed, so no check is left to explain. */
	void settleEndedWithNothingWritten() {
		recoveredToSavepoint();
	}

	/** Whether the listener saw a commit. The caller tells a commit before completion from its own. */
	boolean commitObserved() { return this.commitObserved; }

	/**
	 * Whether a commit could have escaped the listener. Without it, an unguarded handle can commit unseen. With it, a commit
	 * listener that throws before Pyranid's hides the commit, and a guarded {@code Statement.executeUpdate} of several
	 * statements can begin again in the same call. That call failing with anything but a {@code SQLException} is how such a
	 * listener shows itself, unless it throws a {@code SQLException} or a later statement in the text fails and SQLite's
	 * report replaces its exception.
	 */
	boolean commitMayHaveGoneUnseen() {
		return (this.registration == null && this.unguardedJdbcUsed) || this.driverCallbackFailed;
	}

	/** Records that a guarded {@code Statement.executeUpdate} of SQL text failed with anything but a {@code SQLException}. */
	void driverCallbackFailed() { this.driverCallbackFailed = true; }

	void beginUnguardedJdbc() {
		++this.unguardedDepth;
		this.unguardedJdbcUsed = true;
	}

	void finishedUnguardedJdbc() {
		--this.unguardedDepth;
		this.checkRequired = true;
		if (this.rolledBack) this.rollbackDuringUnguardedJdbc = true;
	}

	void requireCheck() { this.checkRequired = true; }

	Continuity continuity() { return this.continuity; }
	@Nullable Throwable checkFailure() { return this.checkFailure; }
	@Nullable SQLException pendingFailure() { return this.pendingFailure; }

	Continuity checkContinuity() {
		if (this.continuity != Continuity.USABLE || this.rolledBack || (!this.checkRequired && this.unguardedDepth == 0))
			return this.continuity;

		// SQLite's TEMP schema always uses synchronous=OFF. SQLite rejects preparing this setter
		// inside an explicit transaction and accepts it as a no-op in autocommit. Prepare it fresh:
		// reusing a compiled statement or reading Xerial's cached JDBC autocommit flag cannot test this.
		// https://github.com/sqlite/sqlite/blob/version-3.54.1/src/pragma.c#L1083-L1103
		this.checkRequired = false;
		this.pendingFailure = null;
		this.continuity = Continuity.INCONCLUSIVE;
		try (var ignored = this.connection.prepareStatement("PRAGMA temp.synchronous = OFF")) {
			this.continuity = Continuity.NO_TRANSACTION;
		} catch (SQLException failure) {
			boolean prepareFailed = this.continuity == Continuity.INCONCLUSIVE
					&& "org.sqlite.SQLiteException".equals(failure.getClass().getName());
			if (prepareFailed && failure.getErrorCode() == 1 && ACTIVE_TRANSACTION_ERROR.equals(failure.getMessage())) {
				this.continuity = Continuity.USABLE;
			} else if (prepareFailed && probeBlocked(failure.getErrorCode())) {
				// Preparing the pragma can meet another connection's lock, while loading the schema or at a shared-cache
				// schema lock, and a pending interrupt stops compilation. Neither shows whether the transaction is still
				// open. Check again before the next managed operation.
				this.continuity = Continuity.USABLE;
				this.checkRequired = true;
				this.pendingFailure = failure;
				return Continuity.PENDING;
			} else {
				this.checkFailure = failure;
			}
		} catch (RuntimeException failure) {
			this.checkFailure = failure;
		}
		return this.continuity;
	}

	/**
	 * SQLite reports a missing transaction or savepoint as {@code SQLITE_ERROR}, and only so. A failure with another code
	 * does not report the transaction gone, although it may be gone for another reason, which the next check or the outcome
	 * then reports. A failure of another type, from a wrapper or from the driver itself, could mean anything.
	 */
	static boolean mayReportMissingTransaction(SQLException failure) {
		return !"org.sqlite.SQLiteException".equals(failure.getClass().getName()) || failure.getErrorCode() == 1;
	}

	/** Xerial reports primary result codes: SQLITE_BUSY, SQLITE_LOCKED and SQLITE_INTERRUPT. */
	private static boolean probeBlocked(int errorCode) {
		return errorCode == 5 || errorCode == 6 || errorCode == 9;
	}

	void recoveredToSavepoint() {
		this.continuity = Continuity.USABLE;
		this.checkFailure = null;
		this.checkRequired = false;
		this.pendingFailure = null;
	}

	/**
	 * SQLite accepts {@code ROLLBACK} only inside a transaction, so a successful completion rollback shows what a check that
	 * failed in an unknown way could not: a transaction was still open. Every managed step after the failed check was
	 * refused, so it is the original transaction unless a {@code COMMIT} and {@code BEGIN} ran unseen before the check.
	 * Without the native listener, SQL text sent through Pyranid can do that. With it, a peer listener that throws before
	 * Pyranid's hides the commit: an unguarded handle can catch that failure and begin again, and a guarded
	 * {@code Statement.executeUpdate} of several statements can begin again in the same call. So the rollback settles the
	 * check only with the listener installed, no unguarded JDBC in this transaction, and no such guarded call failed with
	 * anything but a {@code SQLException}. A commit the listener saw keeps the outcome uncertain whatever the check found.
	 */
	void settleAfterCompletionRollback() {
		if (this.continuity == Continuity.INCONCLUSIVE && listenerSeesEveryCommit())
			recoveredToSavepoint();
	}

	boolean rolledBackDuringUnguardedJdbc() {
		// Other Xerial listeners can throw before our commit hook receives the event. Once an unguarded
		// application callback could have continued writing, lack of a commit notification proves nothing.
		return this.rollbackDuringUnguardedJdbc;
	}

	/**
	 * Xerial's listener methods use the native database handle without checking that it is open, and on a closed connection
	 * they crash the JVM. A pool can hand out a connection whose driver connection was closed under it, so refuse one.
	 */
	void install() throws SQLException {
		if (this.registration == null) return;
		if (this.connection.isClosed()) throw new SQLException("The SQLite driver connection is closed", "08003");
		invoke(this.registration.add(), this.registration.listener());
		this.aloneAtInstall = onlyCommitListener();
	}

	/** Closing the driver connection discarded the listener with the database handle. Removing it then would crash the JVM. */
	void detach() throws SQLException {
		if (this.registration == null || this.connection.isClosed()) return;
		invoke(this.registration.remove(), this.registration.listener());
	}

	private void invoke(Method method, Object listener) throws SQLException {
		try {
			method.invoke(this.connection, listener);
		} catch (InvocationTargetException e) {
			Throwable cause = e.getCause();
			if (cause instanceof SQLException failure) throw failure;
			if (cause instanceof RuntimeException failure) throw failure;
			if (cause instanceof Error failure) throw failure;
			throw new SQLException("Unable to configure SQLite rollback listener", cause);
		} catch (IllegalAccessException e) {
			throw new SQLException("Unable to access SQLite rollback listener", e);
		}
	}
}
