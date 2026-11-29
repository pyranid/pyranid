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
	private @Nullable StatementExecutor executor;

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
		Optional<S> value = executor.resultSetMapperFor(derived).map(derived, requireNonNull(this.rows), type, executor.getInstanceProvider());
		if (value == null) throw new DatabaseException("ResultSetMapper.map returned a null Optional");
		return value;
	}

	@Override
	public @NonNull ResultSet resultSet() {
		requireActive();
		return requireNonNull(this.rows);
	}

	@Override
	public @NonNull StatementContext<?> statementContext() {
		requireActive();
		return requireNonNull(this.context);
	}

	void invalidate() {
		this.owner = null;
		this.projection = null;
		this.context = null;
		this.rows = null;
		this.executor = null;
	}

	private void requireActive() {
		if (this.owner != Thread.currentThread())
			throw new IllegalStateException("A Row is usable only on its mapping thread during the RowMapper callback");
	}
}
