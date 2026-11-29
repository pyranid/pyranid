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

/** A callback scoped to one SQLite transaction. The driver holds no reference to the Transaction itself. */
final class SqliteRollbackMonitor {
	private final Object connection;
	private final Method add;
	private final Method remove;
	private final Object listener;
	private volatile boolean rolledBack;

	private SqliteRollbackMonitor(SqliteDialect.NativeConnection handle, Class<?> listenerType)
			throws NoSuchMethodException {
		this.connection = handle.connection();
		this.add = handle.type().getMethod("addCommitListener", listenerType);
		this.remove = handle.type().getMethod("removeCommitListener", listenerType);
		this.listener = Proxy.newProxyInstance(listenerType.getClassLoader(), new Class<?>[]{listenerType},
				(proxy, method, args) -> switch (method.getName()) {
					case "onRollback" -> { this.rolledBack = true; yield null; }
					case "onCommit" -> null;
					case "hashCode" -> System.identityHashCode(proxy);
					case "equals" -> proxy == args[0];
					case "toString" -> "Pyranid SQLite rollback listener";
					default -> throw new UnsupportedOperationException(method.getName());
				});
	}

	@Nullable
	static SqliteRollbackMonitor prepare(Connection connection) throws SQLException {
		SqliteDialect.NativeConnection handle = SqliteDialect.nativeConnection(connection);
		if (handle == null) return null;
		try {
			Class<?> listener = Class.forName("org.sqlite.SQLiteCommitListener", false, handle.type().getClassLoader());
			return new SqliteRollbackMonitor(handle, listener);
		} catch (ClassNotFoundException | NoSuchMethodException unavailable) {
			return null;
		}
	}

	boolean rolledBack() { return this.rolledBack; }
	void install() throws SQLException { invoke(this.add); }
	void detach() throws SQLException { invoke(this.remove); }

	private void invoke(Method method) throws SQLException {
		try {
			method.invoke(this.connection, this.listener);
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
