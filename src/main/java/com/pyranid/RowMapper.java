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
import org.jspecify.annotations.NullMarked;

import java.sql.SQLException;
import java.util.Optional;

/**
 * A projection of the current physical result row, including targets with generic type arguments.
 * Each invocation borrows a {@link Row} on its mapping thread until the callback returns.
 * If a mapper is shared by concurrent queries, its implementation must support concurrent calls,
 * including access to any captured state.
 * <p>
 * {@link #map(Row)} returns {@code Optional<? extends T>}, so a lambda may project a subtype where a query terminal
 * expects {@code T}: {@code List<Vehicle> vehicles = query.fetchList(row -> row.as(Car.class))}. An implementing class
 * may declare {@code Optional<T>} or a subtype's optional as its return type. One that returns another mapper's result
 * gets {@code Optional<? extends T>} from it: return {@code delegate.map(row).map(value -> value)}, or declare
 * {@code Optional<? extends T>}.
 *
 * @param <T> projected value type
 * @since 4.10.0
 */
@FunctionalInterface
@NullMarked
public interface RowMapper<T extends @Nullable Object> {
	/**
	 * Projects one row on the current thread. Returning an empty optional maps the row to null.
	 * Query terminals report an ordinary {@link RuntimeException} from this callback as a
	 * {@link DatabaseException} with statement diagnostics and the original cause. An existing
	 * {@code DatabaseException} follows the statement's usual diagnostic and redaction rules.
	 * An {@link Error} propagates unchanged.
	 *
	 * @param row view valid for this invocation
	 * @return the projected value, which may be of a subtype of {@code T}, or an empty optional for a null result
	 * @throws SQLException if a JDBC read fails
	 * @since 4.10.0
	 */
	@NonNull Optional<? extends @NonNull T> map(@NonNull Row row) throws SQLException;
}
