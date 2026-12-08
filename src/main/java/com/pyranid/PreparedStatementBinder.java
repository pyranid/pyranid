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

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.List;

import static java.util.Objects.requireNonNull;

/**
 * Contract for binding parameters to SQL prepared statements. During a Pyranid query, the supplied statement
 * and JDBC objects reached through it are guarded and scoped to the binding callback. They work only on the callback's
 * thread. Leave bound temporary values created through the statement's connection open when the callback
 * returns. Pyranid frees those {@link java.sql.Blob}, {@link java.sql.Clob}, {@link java.sql.NClob},
 * {@link java.sql.SQLXML} and {@link java.sql.Array} values when the statement or batch chunk finishes.
 * <p>
 * A production-ready concrete implementation is available via the following static methods:
 * <ul>
 *   <li>{@link #withDefaultConfiguration()}</li>
 *   <li>{@link #withCustomParameterBinders(List)}</li>
 * </ul>
 * How to acquire an instance:
 * <pre>{@code  // With out-of-the-box defaults
 * PreparedStatementBinder default = PreparedStatementBinder.withDefaultConfiguration();
 *
 * // Customized
 * PreparedStatementBinder custom = PreparedStatementBinder.withCustomParameterBinders(List.of(...));}</pre>
 * Or, implement your own: <pre>{@code  PreparedStatementBinder myImpl = new PreparedStatementBinder() {
 *   @Override
 *   <T> void bindParameter(
 *     @NonNull StatementContext<T> statementContext,
 *     @NonNull PreparedStatement preparedStatement,
 *     @NonNull Integer parameterIndex,
 *     @NonNull Object parameter
 *   ) throws SQLException {
 *     // Bind the parameter at the specified index to the PreparedStatement
 *   }
 * };}</pre>
 *
 * @author <a href="https://www.revetkn.com">Mark Allen</a>
 * @since 1.0.0
 */
@FunctionalInterface
public interface PreparedStatementBinder {
	/**
	 * Binds a single parameter to a SQL prepared statement.
	 * <p>
	 * This function is only invoked when {@code parameter} is non-null.
	 *
	 * @param preparedStatement the prepared statement to bind to
	 * @param statementContext  current SQL context
	 * @param parameterIndex    the index of the parameter we are binding
	 * @param parameter         the parameter we are binding to the {@link PreparedStatement}, if any
	 * @throws SQLException if an error occurs during binding
	 */
	<T> void bindParameter(@NonNull StatementContext<T> statementContext,
												 @NonNull PreparedStatement preparedStatement,
												 @NonNull Integer parameterIndex,
												 @NonNull Object parameter) throws SQLException;

	/**
	 * Acquires a concrete implementation of this interface with out-of-the-box defaults.
	 * <p>
	 * The returned instance is thread-safe.
	 *
	 * @return a concrete implementation of this interface with out-of-the-box defaults
	 */
	@NonNull
	static PreparedStatementBinder withDefaultConfiguration() {
		return new DefaultPreparedStatementBinder();
	}

	/**
	 * Acquires a concrete implementation of this interface, specifying "surgical" per-type custom parameter binders to apply in priority order.
	 * <p>
	 * The returned instance is thread-safe.
	 *
	 * @param customParameterBinders the "surgical" per-type custom parameter binders to apply in priority order
	 * @return a concrete implementation of this interface
	 */
	@NonNull
	static PreparedStatementBinder withCustomParameterBinders(@NonNull List<? extends @NonNull CustomParameterBinder> customParameterBinders) {
		requireNonNull(customParameterBinders);
		return new DefaultPreparedStatementBinder(customParameterBinders);
	}
}
