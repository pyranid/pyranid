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

import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;

import javax.annotation.concurrent.NotThreadSafe;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Optional;

import static java.util.Objects.requireNonNull;

@NotThreadSafe
final class DefaultRow implements Row {
	private @Nullable Thread owner = Thread.currentThread();
	private @Nullable RowProjection<?> projection;
	private @Nullable StatementContext<?> context;
	private @Nullable ResultSet rows;
	private JdbcCallbackContext.@Nullable Guard<ResultSet> cursorGuard;
	private @Nullable StatementExecutor executor;
	private @Nullable StatementExecution execution = JdbcCallbackContext.current();

	DefaultRow(RowProjection<?> projection, StatementContext<?> context, ResultSet rows, StatementExecutor executor) {
		this.projection = projection;
		this.context = context;
		this.rows = rows;
		this.executor = executor;
	}

	@Override
	public @NonNull <S> Optional<@NonNull S> as(@NonNull Class<S> type) throws SQLException {
		requireActive();
		StatementContext<S> derived = requireNonNull(this.projection).contextFor(requireNonNull(this.context), requireNonNull(type));
		StatementExecutor executor = requireNonNull(this.executor);
		StatementExecution execution = requireNonNull(this.execution);
		// A nested query's callback on this thread can still access its enclosing Row.
		try (var ignored = JdbcCallbackContext.current() == execution ? null : JdbcCallbackContext.activate(execution)) {
			Optional<S> value = executor.mapResultSetWithMapper(derived, requireNonNull(this.rows), type);
			if (value == null) throw new DatabaseException("ResultSetMapper.map returned a null Optional");
			return value;
		}
	}

	@Override
	public @NonNull ResultSet resultSet() {
		requireActive();
		if (this.cursorGuard == null)
			this.cursorGuard = requireNonNull(this.execution).guard(ResultSet.class, requireNonNull(this.rows));
		return this.cursorGuard.jdbc();
	}

	@Override
	public @NonNull StatementContext<?> statementContext() {
		requireActive();
		return requireNonNull(this.context);
	}

	void invalidate() {
		if (this.cursorGuard != null) {
			this.cursorGuard.close();
			this.cursorGuard = null;
		}
		this.owner = null;
		this.projection = null;
		this.context = null;
		this.rows = null;
		this.executor = null;
		this.execution = null;
	}

	private void requireActive() {
		if (this.owner != Thread.currentThread())
			throw new IllegalStateException("A Row is usable only on its mapping thread during the RowMapper callback");
	}
}
