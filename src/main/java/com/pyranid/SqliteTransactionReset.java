/*
 * Copyright 2026 Revetware LLC.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at https://www.apache.org/licenses/LICENSE-2.0
 */

package com.pyranid;

import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;

import static java.util.Objects.requireNonNull;

/**
 * Rolls back whatever transaction a SQLite connection has open and leaves Xerial's JDBC autocommit setting and SQLite in
 * agreement. While the setting is false, Xerial keeps a transaction open, so this then begins one. That transaction is
 * {@code DEFERRED} whatever the configured {@code transaction_mode}: beginning it takes no lock and cannot wait for one.
 * <p>
 * On Xerial's own connection, this does what Xerial's {@code rollback()} does, through the same internal calls. It runs the
 * statements on Xerial's database handle and then updates Xerial's record of the transaction, as its {@code rollback()}
 * does: no statement has run in it, which {@code explicit_readonly} checks before the read-only setting may change, and,
 * when this began one, the transaction is {@code DEFERRED}. Under {@code explicit_readonly}, Xerial upgrades a
 * {@code DEFERRED} transaction with {@code BEGIN IMMEDIATE} at its first read-write statement, so a configured
 * {@code IMMEDIATE} or {@code EXCLUSIVE} mode then still holds the write lock from that statement on. When a wrapper hides
 * Xerial's connection, or the driver lacks those calls, the statements run through JDBC as statement text, which can
 * update neither record: a statement that ran earlier in the transaction still counts, and Xerial keeps the mode it had.
 */
final class SqliteTransactionReset {
	private static final String NO_TRANSACTION_ROLLBACK_ERROR =
			"[SQLITE_ERROR] SQL error or missing database (cannot rollback - no transaction is active)";

	private SqliteTransactionReset() {}

	static void reset(@NonNull Connection connection) throws SQLException {
		requireNonNull(connection);
		SqliteDialect.NativeConnection handle = SqliteDialect.nativeConnection(connection);
		XerialHandle xerial = handle == null ? null : XerialHandle.of(handle);

		if (xerial != null) {
			xerial.reset();
			return;
		}

		SQLException acceptedFailure = null;
		try {
			execute(connection, "ROLLBACK");
		} catch (SQLException failure) {
			// A wrapper that replaces the driver's exceptions hides why the ROLLBACK failed, so ask SQLite whether a transaction
			// is still open. The check needs no exception to read when it finds none.
			if (!rollbackFoundNoTransaction(failure)
					&& SqliteRollbackMonitor.probe(connection).continuity() != SqliteRollbackMonitor.Continuity.NO_TRANSACTION)
				throw failure;
			acceptedFailure = failure;
		}
		try {
			if (!connection.getAutoCommit()) execute(connection, "BEGIN");
		} catch (SQLException | RuntimeException failure) {
			if (acceptedFailure != null && acceptedFailure != failure) failure.addSuppressed(acceptedFailure);
			throw failure;
		}
	}

	/**
	 * Clears Xerial's record that a statement ran in the open transaction, on a connection whose JDBC autocommit setting is
	 * true, so that no transaction is open for the record to describe. Xerial sets it at any statement sent through
	 * {@code Statement.execute}, as HikariCP's validation query is, even in autocommit mode, and keeps it when autocommit is
	 * turned off. Under {@code explicit_readonly}, Xerial then refuses to change the read-only setting, and refuses the
	 * {@code BEGIN IMMEDIATE} upgrade of a {@code DEFERRED} transaction at its first read-write statement. Does nothing when
	 * a wrapper hides Xerial's connection or the driver lacks the call.
	 */
	static void clearStatementRecord(@NonNull Connection connection) throws SQLException {
		requireNonNull(connection);
		SqliteDialect.NativeConnection handle = SqliteDialect.nativeConnection(connection);
		if (handle == null) return;
		Method clearFirstStatement;
		try {
			clearFirstStatement = handle.type().getMethod("setFirstStatementExecuted", boolean.class);
		} catch (NoSuchMethodException | SecurityException unavailable) {
			return;
		}
		XerialHandle.invoke(clearFirstStatement, handle.connection(), false);
	}

	/** Reads the incoming flag before Xerial applies its JDBC read-only mode to an application statement. */
	static boolean readQueryOnly(@NonNull Connection connection, boolean autoCommit) throws SQLException {
		if (autoCommit) return queryOnlyPragma(connection);

		SqliteDialect.NativeConnection handle = SqliteDialect.nativeConnection(connection);
		Boolean flag = handle == null ? null : readNativeQueryOnly(handle);
		return flag != null ? flag : readQueryOnlyThroughStatementText(connection);
	}

	/**
	 * Read SQLite's flag on the prepared statement just as Xerial reads a row. Calling JDBC executeQuery() in a manual
	 * transaction would first enforce Xerial's transaction mode, which can commit or turn on the very flag being read.
	 * Xerial's public safeRunInt keeps the native statement open and holds its database lock during step and column_int.
	 */
	private static @Nullable Boolean readNativeQueryOnly(SqliteDialect.NativeConnection handle) throws SQLException {
		var loader = handle.type().getClassLoader();
		Class<?> statementType;
		Field pointer;
		Method safeRun;
		Object readFlag;
		try {
			statementType = Class.forName("org.sqlite.core.CoreStatement", false, loader);
			var databaseType = Class.forName("org.sqlite.core.DB", false, loader);
			var callbackType = Class.forName("org.sqlite.core.SafeStmtPtr$SafePtrIntFunction", false, loader);
			pointer = statementType.getField("pointer");
			safeRun = pointer.getType().getMethod("safeRunInt", callbackType);
			var step = databaseType.getMethod("step", long.class);
			var throwError = databaseType.getMethod("throwex", int.class);
			var column = databaseType.getMethod("column_int", long.class, int.class);
			readFlag = Proxy.newProxyInstance(loader, new Class<?>[]{callbackType}, (proxy, method, args) -> {
				Object database = args[0];
				Object address = args[1];
				int result = (int) XerialHandle.invoke(step, database, address);
				if (result != 100) XerialHandle.invoke(throwError, database, result); // SQLITE_ROW
				return XerialHandle.invoke(column, database, address, 0);
			});
		} catch (ClassNotFoundException | NoSuchMethodException | NoSuchFieldException | SecurityException unavailable) {
			return null;
		}
		try (var statement = ((Connection) handle.connection()).prepareStatement("PRAGMA query_only")) {
			if (!statementType.isInstance(statement)) return null;
			try {
				return (int) XerialHandle.invoke(safeRun, pointer.get(statement), readFlag) != 0;
			} catch (IllegalAccessException unavailable) {
				return null;
			}
		}
	}

	private static boolean queryOnlyPragma(Connection connection) throws SQLException {
		try (var statement = connection.prepareStatement("PRAGMA query_only"); var rows = statement.executeQuery()) {
			if (!rows.next()) throw new SQLException("SQLite returned no query_only setting");
			int flag = rows.getInt(1);
			if (rows.wasNull() || (flag != 0 && flag != 1)) throw new SQLException("Invalid SQLite query_only setting");
			return flag == 1;
		}
	}

	/**
	 * An opaque wrapper hides Xerial's transaction mode. Xerial runs SQL text sent through executeUpdate without its
	 * enforcement and discards result rows. SQLite accepts an integer LIMIT and rejects NULL with SQLITE_MISMATCH, so
	 * each check can succeed only for the flag it names. No check writes or changes a setting. Qualify the table-valued
	 * pragma in a schema without an object of the same name so an application table or view cannot supply the result.
	 */
	private static boolean readQueryOnlyThroughStatementText(Connection connection) throws SQLException {
		try (Statement statement = connection.createStatement()) {
			String schema = pragmaAvailable(statement, "temp") ? "temp" : "main";
			if (schema.equals("main") && !pragmaAvailable(statement, schema))
				throw new SQLException("SQLite's query_only pragma is shadowed in both temp and main");
			String pragma = schema + ".pragma_query_only()";
			if (acceptsLimit(statement, "SELECT CASE query_only WHEN 0 THEN 0 END FROM " + pragma)) return false;
			if (acceptsLimit(statement, "SELECT CASE query_only WHEN 1 THEN 0 END FROM " + pragma)) return true;
			throw new SQLException("Unable to determine SQLite's query_only setting");
		}
	}

	private static boolean pragmaAvailable(Statement statement, String schema) throws SQLException {
		return acceptsLimit(statement, "SELECT CASE WHEN NOT EXISTS (SELECT 1 FROM " + schema
				+ ".sqlite_schema WHERE name = 'pragma_query_only' COLLATE NOCASE) THEN 0 END");
	}

	private static boolean acceptsLimit(Statement statement, String limit) throws SQLException {
		try {
			statement.executeUpdate("SELECT 1 LIMIT (" + limit + ")");
			return true;
		} catch (SQLException failure) {
			if (failure.getErrorCode() != 20 || JdbcFallbacks.isTerminal(failure)) throw failure;
			return false;
		}
	}

	/**
	 * Sets SQLite's {@code query_only} setting. Under {@code explicit_readonly}, Xerial turns it on at the first
	 * statement of a transaction while the connection's read-only setting is true, and turns it off only when it upgrades a
	 * {@code DEFERRED} transaction at its first read-write statement. While it is on, every write fails, and so does
	 * {@code BEGIN IMMEDIATE} or {@code BEGIN EXCLUSIVE}, which Xerial sends after each commit and rollback when that is the
	 * configured {@code transaction_mode}. The pragma takes no lock and changes no transaction.
	 */
	static void setQueryOnly(@NonNull Connection connection, boolean enabled) throws SQLException {
		requireNonNull(connection);
		execute(connection, enabled ? "PRAGMA query_only = true" : "PRAGMA query_only = false");
	}

	/**
	 * Whether a {@code ROLLBACK} failed because SQLite had no transaction open, and for no other reason. Outside shared-cache
	 * mode, compiling the statement does not read the schema, so another connection's lock cannot block it. In shared-cache
	 * mode, another connection's exclusive lock or uncommitted schema change in the same cache fails it with
	 * {@code SQLITE_LOCKED_SHAREDCACHE}.
	 * https://github.com/sqlite/sqlite/blob/version-3.54.1/src/build.c#L5362-L5378
	 * https://github.com/sqlite/sqlite/blob/version-3.54.1/src/vdbe.c#L4168-L4219
	 * https://github.com/sqlite/sqlite/blob/version-3.54.1/src/prepare.c#L768-L779
	 */
	static boolean rollbackFoundNoTransaction(@NonNull SQLException failure) {
		requireNonNull(failure);
		return "org.sqlite.SQLiteException".equals(failure.getClass().getName()) && failure.getErrorCode() == 1
				&& NO_TRANSACTION_ROLLBACK_ERROR.equals(failure.getMessage());
	}

	/**
	 * Xerial runs statement text sent this way as it is. A {@code PreparedStatement} would first apply its
	 * {@code explicit_readonly} enforcement, which in a {@code DEFERRED} transaction commits and begins again with
	 * {@code BEGIN IMMEDIATE}, so it could end the transaction and wait for another connection's lock.
	 */
	private static void execute(Connection connection, String sql) throws SQLException {
		try (Statement statement = connection.createStatement()) {
			statement.executeUpdate(sql);
		}
	}

	/** Xerial's connection and the calls its own {@code rollback()} makes. */
	private record XerialHandle(Connection connection, Object database, Method exec, Method clearFirstStatement,
															Method setCurrentMode, Object deferredMode) {
		@Nullable
		static XerialHandle of(SqliteDialect.NativeConnection handle) throws SQLException {
			Class<?> type = handle.type();
			try {
				Connection connection = (Connection) handle.connection();
				Method readDatabase = type.getMethod("getDatabase");
				Class<?> modeType = type.getMethod("getCurrentTransactionMode").getReturnType();
				Method setCurrentMode = type.getMethod("setCurrentTransactionMode", modeType);
				Method clearFirstStatement = type.getMethod("setFirstStatementExecuted", boolean.class);
				Method exec = readDatabase.getReturnType().getMethod("exec", String.class, boolean.class);
				Object deferredMode = deferredMode(modeType);
				if (deferredMode == null) return null;
				// Xerial's native calls use the database handle without checking it, so refuse a closed connection first.
				if (connection.isClosed()) throw new SQLException("The SQLite driver connection is closed", "08003");
				Object database = invoke(readDatabase, connection);
				return new XerialHandle(connection, requireNonNull(database), exec, clearFirstStatement, setCurrentMode,
						deferredMode);
			} catch (NoSuchMethodException | SecurityException | ClassCastException unavailable) {
				return null;
			}
		}

		@Nullable
		private static Object deferredMode(Class<?> modeType) {
			Object[] modes = modeType.getEnumConstants();
			if (modes == null) return null;
			for (Object mode : modes)
				if ("DEFERRED".equals(((Enum<?>) mode).name())) return mode;
			return null;
		}

		void reset() throws SQLException {
			try {
				invoke(this.exec, this.database, "rollback;", false);
			} catch (SQLException failure) {
				if (!rollbackFoundNoTransaction(failure)) throw failure;
			}
			if (!this.connection.getAutoCommit()) {
				invoke(this.exec, this.database, "begin;", false);
				invoke(this.setCurrentMode, this.connection, this.deferredMode);
			}
			invoke(this.clearFirstStatement, this.connection, false);
		}

		@Nullable
		private static Object invoke(Method method, Object target, Object... arguments) throws SQLException {
			try {
				return method.invoke(target, arguments);
			} catch (InvocationTargetException e) {
				Throwable cause = e.getCause();
				if (cause instanceof SQLException failure) throw failure;
				if (cause instanceof RuntimeException failure) throw failure;
				if (cause instanceof Error failure) throw failure;
				throw new SQLException("Unable to reset the SQLite connection", cause);
			} catch (IllegalAccessException e) {
				throw new SQLException("Unable to reset the SQLite connection", e);
			}
		}
	}
}
