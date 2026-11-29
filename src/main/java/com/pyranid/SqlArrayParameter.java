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

import javax.annotation.concurrent.ThreadSafe;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

/**
 * Encapsulates {@link java.sql.PreparedStatement} parameter data meant to be bound to a formal <a href="https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Array.html" target="_blank">{@code java.sql.Array}</a> type by {@link PreparedStatementBinder}.
 * <p>
 * The {@code baseTypeName} corresponds to the value of <a href="https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Array.html#getBaseTypeName()" target="_blank">{@code java.sql.Array#getBaseTypeName()}</a>
 * and is database-specific.
 * <p>
 * You may determine available {@code baseTypeName} values for your database by examining metadata exposed via {@link Database#readDatabaseMetaData(DatabaseMetaDataReader)}.
 * <p>
 * Standard instances may be constructed via {@link Parameters#sqlArrayOf(String, Object[])},
 * {@link Parameters#sqlArrayOf(String, List)}, or {@link Parameters#sqlArrayOf(String, Class, List)}.
 * A null element container represents SQL NULL, distinct from an empty array. On PostgreSQL the default binder
 * asks the driver to resolve the element's actual array type, preserving typed nulls without column context.
 * Type-name syntax remains driver-specific; for PostgreSQL typed nulls supply the element name, such as
 * {@code "text"}, rather than constructing an array name such as {@code "text[]"}.
 * <p>
 * Elements may themselves be {@code SqlArrayParameter}s. Pyranid materializes nested arrays recursively, but
 * multidimensional support and type-name syntax remain driver-specific; this shape is integration-verified on
 * DuckDB. Each containing array's {@code baseTypeName} must name its element type.
 * <p>
 * DuckDB elements that represent an instant require an explicit {@code TIMESTAMP} or {@code TIMESTAMPTZ}
 * base type. A named type alias does not expose its underlying timestamp semantics through this binding path,
 * so binding an instant-bearing value through one fails fast rather than guessing.
 * <p>
 * Implementations should be threadsafe.
 *
 * @param <E> the Java element type of the array; each element must be bindable to the SQL element type named by {@link #getBaseTypeName()} by the active {@link PreparedStatementBinder}.
 * @author <a href="https://www.revetkn.com">Mark Allen</a>
 * @since 3.0.0
 */
@ThreadSafe
public interface SqlArrayParameter<E> {
	/**
	 * Gets the element type of this SQL ARRAY, which corresponds to the value of <a href="https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Array.html#getBaseTypeName()" target="_blank">{@code java.sql.Array#getBaseTypeName()}</a>
	 * and is database-specific.
	 *
	 * @return the element type of this SQL ARRAY
	 */
	@NonNull
	String getBaseTypeName();

	/**
	 * Gets the elements of this SQL ARRAY. The array and class-token factories preserve the supplied
	 * component type. The list-only factory infers a homogeneous component class when possible and
	 * otherwise returns an {@code Object[]}. {@link #getElementList()} works for either representation.
	 *
	 * @return the elements of this SQL ARRAY
	 */
	@NonNull
	Optional<@Nullable E @NonNull []> getElements();

	/**
	 * Returns an unmodifiable snapshot of the element references. A caller sharing mutable elements
	 * between threads must coordinate access to those elements. SQL NULL, empty arrays, and null
	 * elements remain distinct. This accessor also works with the list factory's erased array type.
	 *
	 * @return the elements, or empty for a SQL NULL array
	 * @since 4.10.0
	 */
	@NonNull
	default Optional<@NonNull List<@Nullable E>> getElementList() {
		return getElements().map(elements -> Collections.unmodifiableList(Arrays.asList(elements.clone())));
	}
}
