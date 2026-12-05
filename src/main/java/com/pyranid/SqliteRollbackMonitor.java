/*
 * Copyright 2026 Revetware LLC.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at https://www.apache.org/licenses/LICENSE-2.0
 */

package com.pyranid;

import org.jspecify.annotations.Nullable;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;

/** Tracks one SQLite transaction. The optional driver listener holds no reference to the Transaction itself. */
final class SqliteRollbackMonitor {
	private static final String ACTIVE_TRANSACTION_ERROR =
			"[SQLITE_ERROR] SQL error or missing database (Safety level may not be changed inside a transaction)";
	private final Connection connection;
	private final @Nullable Registration registration;
	private volatile boolean rolledBack;
	private volatile boolean commitObserved;
	private volatile boolean rollbackDuringUnguardedJdbc;
	// Application access and continuity checks are serialized by the transaction's connection lock.
	private int unguardedDepth;
	private boolean checkRequired;
	private Continuity continuity = Continuity.USABLE;
	private @Nullable Throwable checkFailure;
	private @Nullable SQLException pendingFailure;

	/** {@code PENDING} is only returned by {@link #checkContinuity()}. It is never the recorded continuity. */
	enum Continuity { USABLE, NO_TRANSACTION, INCONCLUSIVE, PENDING }

	private record Registration(Method add, Method remove, Object listener) {}

	private SqliteRollbackMonitor(Connection connection) {
		this.connection = connection;
		this.registration = null;
	}

	private SqliteRollbackMonitor(SqliteDialect.NativeConnection handle, Class<?> listenerType)
			throws NoSuchMethodException {
		this.connection = (Connection) handle.connection();
		Method add = handle.type().getMethod("addCommitListener", listenerType);
		Method remove = handle.type().getMethod("removeCommitListener", listenerType);
		Object listener = Proxy.newProxyInstance(listenerType.getClassLoader(), new Class<?>[]{listenerType},
				(proxy, method, args) -> switch (method.getName()) {
					case "onRollback" -> { this.rolledBack = true; yield null; }
					case "onCommit" -> { this.commitObserved = true; yield null; }
					case "hashCode" -> System.identityHashCode(proxy);
					case "equals" -> proxy == args[0];
					case "toString" -> "Pyranid SQLite rollback listener";
					default -> throw new UnsupportedOperationException(method.getName());
				});
		this.registration = new Registration(add, remove, listener);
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

	boolean hasNativeListener() { return this.registration != null; }

	boolean rolledBack() { return this.rolledBack; }

	void beginUnguardedJdbc() {
		++this.unguardedDepth;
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

	/** Only {@code SQLITE_BUSY} waits out the busy timeout. {@code SQLITE_LOCKED} and {@code SQLITE_INTERRUPT} fail a check at once. */
	boolean blockedByBusyLock() { return this.pendingFailure != null && this.pendingFailure.getErrorCode() == 5; }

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

	boolean workMayHaveCommitted() {
		// Other Xerial listeners can throw before our commit hook receives the event. Once an unguarded
		// application callback could have continued writing, lack of a commit notification proves nothing.
		return this.commitObserved || this.rollbackDuringUnguardedJdbc;
	}

	void install() throws SQLException {
		if (this.registration != null) invoke(this.registration.add(), this.registration.listener());
	}

	void detach() throws SQLException {
		if (this.registration != null) invoke(this.registration.remove(), this.registration.listener());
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
