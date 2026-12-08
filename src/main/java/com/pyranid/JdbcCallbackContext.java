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

import org.jspecify.annotations.Nullable;

import java.sql.Array;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.function.Supplier;

/** Carries a statement's captured connection owner through nested JDBC callback dispatch. */
final class JdbcCallbackContext {
	private static final ThreadLocal<StatementExecution> CURRENT = new ThreadLocal<>();

	private JdbcCallbackContext() {}

	static @Nullable StatementExecution current() {
		return CURRENT.get();
	}

	static @Nullable StatementExecution currentForRows(StatementContext<?> context, ResultSet rows) {
		StatementExecution execution = CURRENT.get();
		return execution != null && execution.ownsRows(context, rows) ? execution : null;
	}

	static Scope activate(StatementExecution execution) {
		StatementExecution previous = CURRENT.get();
		// A standalone operation must also shadow an enclosing transaction's callback context.
		CURRENT.set(execution);
		return new Scope(previous);
	}

	static void requireValidation() {
		StatementExecution execution = CURRENT.get();
		if (execution != null) execution.requireCompletionValidation();
	}

	static <T> Guard<T> guard(Class<T> type, T jdbc) {
		StatementExecution execution = CURRENT.get();
		return execution == null ? new Guard<>(jdbc, null, null) : execution.guard(type, jdbc);
	}

	static Guard<PreparedStatement> guardBinder(StatementContext<?> context, PreparedStatement statement) {
		var guard = guard(PreparedStatement.class, statement);
		// A public binder can also be invoked directly, even from inside another managed callback.
		if (guard.handle != null)
			guard.handle.manageBindingResources(context, statement, ParameterBindingContext.current(context, statement) != null);
		return guard;
	}

	static <T> T delegate(Class<T> type, T jdbc) {
		StatementExecution execution = CURRENT.get();
		return execution == null ? jdbc : execution.delegate(type, jdbc);
	}

	static final class Guard<T> implements AutoCloseable {
		private final T jdbc;
		private final @Nullable PyranidRawConnection handle;
		private final @Nullable StatementExecution execution;

		Guard(T jdbc, @Nullable PyranidRawConnection handle, @Nullable StatementExecution execution) {
			this.jdbc = jdbc;
			this.handle = handle;
			this.execution = execution;
		}

		T jdbc() { return this.jdbc; }

		<R> R guard(Class<R> type, R value) {
			return this.handle == null ? value : this.handle.guard(type, value);
		}

		@Override public void close() {
			if (this.handle != null) this.handle.release();
			if (this.execution != null) this.execution.releaseGuard(this.jdbc);
		}
	}

	@Nullable
	static DatabaseException prepareCapabilityFailure(Supplier<DatabaseException> failure) {
		StatementExecution execution = CURRENT.get();
		return execution == null ? null : execution.prepareCapabilityFailure(failure);
	}

	static void checkMappedColumns(ResultSet rows) throws SQLException {
		StatementExecution execution = CURRENT.get();
		if (execution != null) execution.checkMappedColumns(rows);
	}

	static void checkArrayElements(Array array) throws SQLException {
		StatementExecution execution = CURRENT.get();
		if (execution != null) execution.checkArrayElements(array);
	}

	static void checkSqliteTransaction() {
		StatementExecution execution = CURRENT.get();
		if (execution != null) execution.checkSqliteTransaction();
	}

	static void beforeSqliteFailureDiagnostics() {
		StatementExecution execution = CURRENT.get();
		if (execution != null) execution.beforeSqliteFailureDiagnostics();
	}

	static void checkSqliteFallback(Throwable failure) {
		StatementExecution execution = CURRENT.get();
		if (execution != null) execution.checkSqliteFallback(failure);
	}

	static void recordFailure(Throwable failure) {
		StatementExecution execution = CURRENT.get();
		if (execution != null) execution.recordFailure(failure);
	}

	static final class Scope implements AutoCloseable {
		private final StatementExecution previous;
		private Scope(StatementExecution previous) { this.previous = previous; }
		@Override public void close() {
			if (this.previous == null) CURRENT.remove();
			else CURRENT.set(this.previous);
		}
	}
}
