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

import javax.annotation.concurrent.NotThreadSafe;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

import static java.util.Objects.requireNonNull;

/** One terminal invocation, cleared even when its diagnostic context outlives the statement. */
@NotThreadSafe
final class RowProjection<T> implements AutoCloseable {
	private @Nullable RowMapper<? extends T> callback;
	private final Map<Class<?>, StatementContext<?>> contexts = new HashMap<>();

	RowProjection(RowMapper<? extends T> callback) {
		this.callback = requireNonNull(callback);
	}

	Optional<T> map(StatementContext<T> context, ResultSet rows, StatementExecutor executor) throws SQLException {
		DefaultRow row = new DefaultRow(this, context, rows, executor);
		try {
			Optional<? extends T> value = requireNonNull(this.callback).map(row);
			return narrow(requireNonNull(value, "RowMapper.map returned a null Optional"));
		} finally {
			row.invalidate();
		}
	}

	@SuppressWarnings("unchecked") // Optional is immutable, so an Optional<? extends T> is safely an Optional<T>.
	private static <T> Optional<T> narrow(Optional<? extends T> value) {
		return (Optional<T>) value;
	}

	@SuppressWarnings("unchecked") // Each Class<S> indexes exactly its StatementContext<S>.
	<S> StatementContext<S> contextFor(StatementContext<?> source, Class<S> type) {
		return (StatementContext<S>) this.contexts.computeIfAbsent(type, source::withRowType);
	}

	@Override
	public void close() {
		this.callback = null;
		this.contexts.clear();
	}
}
