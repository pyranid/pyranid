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
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Stream;

/**
 * Fluent builder for one logical SQL statement.
 * <p>
 * This is not a script runner. Driver behavior for multi-statement strings differs; use
 * {@link Database#useRawConnection(RawConnectionOperation)} with complete, dialect-appropriate commands
 * or a database migration tool for scripts.
 * <p>
 * Obtain instances via {@link Database#query(String)}.
 * Use {@code :name} and {@link #bind(String, Object)} for application bindings. Query creation validates SQL
 * for the database's configured dialect. A plain JDBC {@code ?}, a SQLite native host marker such as {@code @id}
 * or {@code $id}, and an Oracle numeric bind such as {@code :1} each raise {@link IllegalArgumentException}.
 * Mixing PostgreSQL {@code $1} or DuckDB {@code $1}/{@code $name} markers with Pyranid named bindings also
 * raises {@link IllegalArgumentException}. Native-only PostgreSQL and DuckDB server commands such as
 * {@code PREPARE} retain their dollar parameter references.
 * Parameter-looking text inside SQL string literals, quoted identifiers, comments, PostgreSQL dollar-quoted strings,
 * and SQL Server-style bracket-quoted identifiers is ignored. For DuckDB, brackets are parsed as list/subscript syntax,
 * so list literals can contain named parameters. PostgreSQL JSONB/hstore {@code ?}, {@code ?|}, and {@code ?&}
 * operators are supported and are escaped automatically for pgjdbc when the {@link Database} is configured
 * as PostgreSQL.
 * <p>
 * Example usage:
 * <pre>{@code
 * // Query returning one row
 * Optional<Employee> employee = database.query("SELECT * FROM employee WHERE id = :id")
 *   .bind("id", 42)
 *   .fetchObject(Employee.class);
 *
 * // Query returning multiple rows
 * List<Employee> employees = database.query("SELECT * FROM employee WHERE dept = :dept")
 *   .bind("dept", "Engineering")
 *   .fetchList(Employee.class);
 *
 * // DML with no result
 * long rowsAffected = database.query("UPDATE employee SET active = :active WHERE id = :id")
 *   .bind("id", 42)
 *   .bind("active", false)
 *   .execute();
 *
 * // DML with RETURNING clause
 * Optional<Employee> updated = database.query("UPDATE employee SET salary = :salary WHERE id = :id RETURNING *")
 *   .bind("id", 42)
 *   .bind("salary", new BigDecimal("150000"))
 *   .executeForObject(Employee.class);
 * }</pre>
 * <p>
 * Implementations of this interface are intended for use by a single thread.
 *
 * @author <a href="https://www.revetkn.com">Mark Allen</a>
 * @see Database#query(String)
 * @since 4.0.0
 */
@NotThreadSafe
public interface Query {
	/**
	 * Binds a named parameter to a value.
	 *
	 * @param name  the parameter name (without the leading {@code :})
	 * @param value the value to bind (may be {@code null}). Raw {@link java.util.Collection} and array
	 *              values are not expanded; use {@link Parameters#inList(java.util.Collection)},
	 *              {@link Parameters#sqlArrayOf(String, Object[])}, or {@link Parameters#arrayOf(Class, Object)}
	 *              as appropriate.
	 * @return this builder, for chaining
	 */
	@NonNull
	Query bind(@NonNull String name,
						 @Nullable Object value);

	/**
	 * Binds all entries from the given map as named parameters.
	 *
	 * @param parameters map of parameter names to values
	 * @return this builder, for chaining
	 */
	@NonNull
	Query bindAll(@NonNull Map<@NonNull String, ? extends @Nullable Object> parameters);

	/**
	 * Associates an identifier with this query for logging/diagnostics.
	 * <p>
	 * If not called, a default ID will be generated.
	 *
	 * @param id the identifier
	 * @return this builder, for chaining
	 */
	@NonNull
	Query id(@Nullable Object id);

	/**
	 * Configures the JDBC query timeout for this query.
	 * <p>
	 * This maps to {@link java.sql.Statement#setQueryTimeout(int)}. {@code null} leaves the timeout unset so any
	 * {@link Database.Builder#queryTimeout(Duration)} default applies. {@link Duration#ZERO} disables the JDBC timeout.
	 * Positive sub-second durations are rounded up to one second because JDBC accepts whole seconds.
	 *
	 * @param queryTimeout timeout to apply, or {@code null} to inherit the database default
	 * @return this builder, for chaining
	 * @since 4.2.0
	 */
	@NonNull
	default Query queryTimeout(@Nullable Duration queryTimeout) {
		throw new UnsupportedOperationException("queryTimeout is not supported by this Query implementation");
	}

	/**
	 * Configures the JDBC fetch size for this query.
	 * <p>
	 * This maps to {@link java.sql.Statement#setFetchSize(int)}. {@code null} leaves the fetch size unset so any
	 * {@link Database.Builder#fetchSize(Integer)} default applies. A value of {@code 0} uses the driver's default
	 * fetch-size behavior.
	 * Streaming queries also apply dialect rules: PostgreSQL and MariaDB default to 256 when no fetch size is
	 * configured; MySQL preserves positive hints only when Connector/J cursor fetching is positively enabled,
	 * otherwise retaining row streaming. An explicit per-query zero opts into driver-default behavior, which may buffer.
	 *
	 * @param fetchSize fetch size to apply, or {@code null} to inherit the database default
	 * @return this builder, for chaining
	 * @since 4.2.0
	 */
	@NonNull
	default Query fetchSize(@Nullable Integer fetchSize) {
		throw new UnsupportedOperationException("fetchSize is not supported by this Query implementation");
	}

	/**
	 * Configures the JDBC maximum row count for this query.
	 * <p>
	 * This maps to {@link java.sql.Statement#setMaxRows(int)}. {@code null} leaves the maximum row count unset so any
	 * {@link Database.Builder#maxRows(Integer)} default applies. A value of {@code 0} disables the JDBC row limit.
	 *
	 * @param maxRows maximum rows to apply, or {@code null} to inherit the database default
	 * @return this builder, for chaining
	 * @since 4.2.0
	 */
	@NonNull
	default Query maxRows(@Nullable Integer maxRows) {
		throw new UnsupportedOperationException("maxRows is not supported by this Query implementation");
	}

	/**
	 * Configures the maximum number of parameter groups to send in each JDBC batch execution.
	 * <p>
	 * For {@link #executeBatch(List)}, {@code null} sends all parameter groups in one JDBC batch.
	 * {@link #executeBatchIncrementally(Iterable, Consumer)} defaults to 500 groups per chunk.
	 * A positive value selects the chunk size for either method. If this
	 * setting is specified and a non-batch terminal operation is invoked, Pyranid throws {@link IllegalStateException}.
	 * <p>
	 * Chunking is performed by Pyranid. JDBC drivers still execute each chunk as a normal JDBC batch.
	 * If a later chunk fails outside an explicit transaction, earlier chunks may already be committed depending on
	 * autocommit and driver behavior. Wrap chunked batches in {@link Database#transaction(TransactionalOperation)} when
	 * all-or-nothing behavior is required.
	 *
	 * @param batchChunkSize maximum parameter groups per JDBC batch execution, or {@code null} for the method default
	 * @return this builder, for chaining
	 * @throws IllegalArgumentException if {@code batchChunkSize} is less than or equal to {@code 0}
	 * @since 4.2.0
	 */
	@NonNull
	default Query batchChunkSize(@Nullable Integer batchChunkSize) {
		throw new UnsupportedOperationException("batchChunkSize is not supported by this Query implementation");
	}

	/**
	 * Overrides the {@link Database}-wide {@link ResultSetMapper} for this query only.
	 * <p>
	 * This enables per-query inline mapping - for example, projecting an ad-hoc join or computed columns -
	 * without configuring a database-wide mapper. Its generic mapping method requires an implementation
	 * rather than a lambda: <pre>{@code  database.query("SELECT name, COUNT(*) AS total FROM employee GROUP BY name")
	 *   .resultSetMapper(new ResultSetMapper() {
	 *     @Override
	 *     public <T> Optional<T> map(StatementContext<T> ctx, ResultSet rs, Class<T> type,
	 *         InstanceProvider ip) throws SQLException {
	 *       return Optional.of(type.cast(new NameCount(rs.getString(1), rs.getLong(2))));
	 *     }
	 *   })
	 *   .fetchList(NameCount.class);}</pre>
	 * The override applies to every row this query maps (including {@link #fetchStream} rows and DML-returning
	 * results). Other queries on the same {@link Database} are unaffected. Metrics, statement logging, and
	 * exception diagnostics behave identically with an override present.
	 *
	 * @param resultSetMapper the mapper to use for this query, or {@code null} to inherit the database-wide mapper
	 * @return this builder, for chaining
	 * @since 4.5.0
	 */
	@NonNull
	default Query resultSetMapper(@Nullable ResultSetMapper resultSetMapper) {
		throw new UnsupportedOperationException("resultSetMapper is not supported by this Query implementation");
	}

	/**
	 * Overrides the {@link Database}-wide {@link PreparedStatementBinder} for this query only.
	 * <p>
	 * The override receives every non-null parameter for this query - including expanded IN-list elements and
	 * each batch group's parameters. As with the database-wide SPI, {@link SecureParameter} and {@link java.util.Optional}
	 * wrappers are unwrapped by Pyranid <em>before</em> the binder is invoked, so custom binders receive bound-ready
	 * raw values and need no unwrap logic. {@code null} parameters never reach the binder; Pyranid binds them via
	 * {@link java.sql.PreparedStatement#setNull(int, int)} even when an override is present.
	 * <p>
	 * Other queries on the same {@link Database} are unaffected.
	 *
	 * @param preparedStatementBinder the binder to use for this query, or {@code null} to inherit the database-wide binder
	 * @return this builder, for chaining
	 * @since 4.5.0
	 */
	@NonNull
	default Query preparedStatementBinder(@Nullable PreparedStatementBinder preparedStatementBinder) {
		throw new UnsupportedOperationException("preparedStatementBinder is not supported by this Query implementation");
	}

	/**
	 * Customizes the {@link java.sql.PreparedStatement} before execution.
	 * <p>
	 * If called multiple times, the most recent customizer wins. The customizer runs after database-wide statement
	 * settings and this query's {@link #queryTimeout(Duration)}, {@link #fetchSize(Integer)}, and
	 * {@link #maxRows(Integer)} settings, so it can override them when needed. It runs before Pyranid binds parameters.
	 * <p>
	 * For dialect-managed streams, Pyranid may apply driver-specific stream settings after this callback
	 * unless this query explicitly configured a fetch size. MySQL may still replace a positive hint with its
	 * row-streaming sentinel unless Connector/J cursor fetching is positively enabled.
	 * <p>
	 * For driver-specific cancellation beyond {@link #queryTimeout(Duration)}, application code may capture the
	 * {@link java.sql.PreparedStatement} here and call {@link java.sql.Statement#cancel()} from its own cancellation path.
	 * Only cancellation remains available on that view after this callback returns, including from another thread.
	 * Until Pyranid starts closing the statement, the driver determines what a cancel does. That includes the time
	 * Pyranid spends closing the statement's results, which some drivers do by reading the rest of a result that a
	 * stream stopped early. After that, {@code cancel()} throws {@link java.sql.SQLException} without reaching the
	 * driver, as JDBC specifies for a closed statement, so a cancellation path that catches {@code SQLException} can
	 * safely lose the race with completion. Other calls on the view, and on JDBC objects obtained from it, work only on
	 * the callback's thread, during the callback.
	 *
	 * @param preparedStatementCustomizer customization callback
	 * @return this builder, for chaining
	 */
	@NonNull
	Query customize(@NonNull PreparedStatementCustomizer preparedStatementCustomizer);

	/**
	 * Acquires a result type token for fetching rows as insertion-ordered {@code Map<String, Object>} instances,
	 * usable anywhere a result type token is accepted.
	 * <p>
	 * Java's type erasure means there is no {@code Map<String, Object>.class} literal - a raw {@code Map.class}
	 * token can only ever infer the raw {@code Map} type at fetch sites. This method returns the same runtime
	 * {@code Map.class} token, statically typed as {@code Class<Map<String, Object>>} so results are properly
	 * parameterized without caller-side casts:
	 * <pre>{@code  List<Map<String, Object>> rows = database.query("SELECT * FROM car")
	 *   .fetchList(Query.mapRowType());}</pre>
	 * This is safe because Pyranid's default mapping produces {@code LinkedHashMap<String, Object>} rows for this
	 * token. Note that a custom {@link ResultSetMapper} receiving this token observes the raw {@code Map.class}.
	 *
	 * @return a {@code Map<String, Object>} result type token
	 * @since 4.5.0
	 */
	@NonNull
	@SuppressWarnings("unchecked")
	static Class<Map<String, Object>> mapRowType() {
		return (Class<Map<String, Object>>) (Class<?>) Map.class;
	}

	/**
	 * Executes the query and returns a single result.
	 *
	 * @param resultType the type to marshal each row to
	 * @param <T>        the result type
	 * @return the single result, or empty if no rows
	 * @throws DatabaseException if more than one row is returned
	 */
	@NonNull
	<T> Optional<T> fetchObject(@NonNull Class<T> resultType);

	/**
	 * Executes the query and returns all results as a list.
	 *
	 * @param resultType the type to marshal each row to
	 * @param <T>        the result type
	 * @return list of results (empty if no rows)
	 */
	@NonNull
	<T> List<@Nullable T> fetchList(@NonNull Class<T> resultType);

	/**
	 * Executes the query and provides a {@link Stream} backed by the underlying {@link java.sql.ResultSet}.
	 * <p>
	 * This approach is useful for processing very large resultsets (e.g. millions of rows), where it's impractical to load all rows into memory at once.
	 * <p>
	 * JDBC resources are closed automatically when {@code streamFunction} returns (or throws), so the stream must be fully consumed
	 * within that callback. Do not escape the stream from the function.
	 * <p>
	 * The stream must be consumed within the scope of the transaction or connection that created it.
	 * Inside a Pyranid transaction, consume and close the stream on the thread that opened it. Calling
	 * {@link Stream#parallel()} in that callback still traverses the JDBC cursor sequentially.
	 * <p>
	 * When fetching or mapping a row fails, or closing the cursor after the last row fails, Pyranid closes the stream
	 * and throws that failure. The iterator's next attempt to advance the cursor throws {@link IllegalStateException}
	 * with the failure as its cause.
	 * <p>
	 * If you close the stream before the iterator reports the end, the next attempt to advance the cursor throws
	 * {@link IllegalStateException} ("Stream is closed"). A row already buffered by {@code hasNext()} remains available
	 * through {@code next()}. A callback that consumes that row and stops may return normally.
	 * After either {@link IllegalStateException}, the iterator reports no more rows. If {@code streamFunction} catches
	 * that exception and returns normally, this method throws {@link IllegalStateException} with the original failure,
	 * if any, as its cause. Once {@code hasNext()} has returned {@code false}, it keeps returning {@code false}.
	 * <p>
	 * PostgreSQL streams default to a fetch size of 256 inside and outside Pyranid transactions. Outside a transaction,
	 * Pyranid temporarily disables autocommit to enable cursor fetching. MariaDB uses forward-only/read-only statements
	 * and a default fetch size of 256. MySQL uses row streaming unless a positive hint and Connector/J's
	 * {@code useCursorFetch=true} enable cursor fetching. Opaque wrappers retain row streaming when cursor mode
	 * cannot be established. Explicit per-query {@code fetchSize(0)} requests the driver default, which may buffer. A database-wide zero
	 * still receives the dialect streaming default.
	 * A standalone PostgreSQL stream holds its connection through the callback and its stream close handlers.
	 * A failure rolls back the owned transaction even when the result was fully consumed or explicitly closed.
	 * Fully consume or close a MySQL/MariaDB stream before another statement uses the same connection; early close
	 * may drain remaining rows. Streams bound driver buffering, but collecting the entire result still retains all values.
	 *
	 * @param resultType     the type to marshal each row to
	 * @param streamFunction function that consumes the stream and returns a result
	 * @param <T>            the result type
	 * @param <R>            the return type
	 * @return the value returned by {@code streamFunction}
	 */
	@Nullable
	<T, R> R fetchStream(@NonNull Class<T> resultType,
											 @NonNull Function<? super Stream<@Nullable T>, ? extends R> streamFunction);

	/**
	 * Projects a query with at most one physical row. More than one row raises a {@link DatabaseException}.
	 *
	 * @param mapper callback that projects the current row
	 * @param <T> projected value type
	 * @return the projected value, or empty for a missing or null row
	 * @since 4.10.0
	 */
	@NonNull
	default <T> Optional<@NonNull T> fetchObject(@NonNull RowMapper<? extends T> mapper) {
		throw new UnsupportedOperationException("This Query does not support row mapper projections");
	}

	/**
	 * Projects each query row in order. An empty projection result contributes a null list element.
	 *
	 * @param mapper callback that projects the current row
	 * @param <T> projected value type
	 * @return the projected values
	 * @since 4.10.0
	 */
	@NonNull
	default <T> List<@Nullable T> fetchList(@NonNull RowMapper<? extends T> mapper) {
		throw new UnsupportedOperationException("This Query does not support row mapper projections");
	}

	/**
	 * Projects rows lazily within the same scoped stream contract as {@link #fetchStream(Class, Function)}.
	 *
	 * @param mapper callback that projects the current row
	 * @param <T> projected value type
	 * @param streamFunction function that consumes the scoped stream
	 * @param <R> consumer result type
	 * @return the stream consumer result
	 * @since 4.10.0
	 */
	@Nullable
	default <T, R> R fetchStream(@NonNull RowMapper<? extends T> mapper,
			@NonNull Function<? super @NonNull Stream<@Nullable T>, ? extends @Nullable R> streamFunction) {
		throw new UnsupportedOperationException("This Query does not support row mapper projections");
	}

	/**
	 * Projects at most one row returned by a DML statement such as an INSERT with RETURNING.
	 *
	 * @param mapper callback that projects the current row
	 * @param <T> projected value type
	 * @return the projected value, or empty for a missing or null row
	 * @since 4.10.0
	 */
	@NonNull
	default <T> Optional<@NonNull T> executeForObject(@NonNull RowMapper<? extends T> mapper) {
		throw new UnsupportedOperationException("This Query does not support row mapper projections");
	}

	/**
	 * Projects each row returned by a DML statement in order, including null projections.
	 *
	 * @param mapper callback that projects the current row
	 * @param <T> projected value type
	 * @return the projected values
	 * @since 4.10.0
	 */
	@NonNull
	default <T> List<@Nullable T> executeForList(@NonNull RowMapper<? extends T> mapper) {
		throw new UnsupportedOperationException("This Query does not support row mapper projections");
	}


	/**
	 * Executes a DML statement (INSERT, UPDATE, DELETE) with no resultset.
	 *
	 * @return the driver's affected-row count, which may be negative when the driver supplies no count
	 */
	@NonNull
	Long execute();

	/**
	 * Executes a DML statement and maps a single JDBC-generated key row.
	 * <p>
	 * This uses JDBC {@link java.sql.Statement#RETURN_GENERATED_KEYS}. It is intended for database-generated values such
	 * as identity/auto-increment primary keys. If your SQL returns rows directly via database syntax such as PostgreSQL
	 * {@code RETURNING} or SQL Server {@code OUTPUT}, use {@link #executeForObject(Class)} instead.
	 * <p>
	 * With its default settings, MariaDB Connector/J returns only the first generated ID for one multi-row
	 * {@code INSERT}. Receiving one generated-key row therefore does not establish that only one row was inserted.
	 * To retrieve every inserted ID on MariaDB, use {@code INSERT ... RETURNING} with {@link #executeForList(Class)}.
	 * Explicit key column names do not change this default driver behavior.
	 * <p>
	 * For SQL Server multi-row identity inserts, use {@code OUTPUT} with {@link #executeForList(Class)} instead of JDBC
	 * generated keys. MySQL {@code INSERT ... ON DUPLICATE KEY UPDATE} can produce extra JDBC-generated key rows
	 * derived from the affected-row count, even with {@code id = LAST_INSERT_ID(id)}. A single-key call can therefore
	 * throw after the update has executed, while a multiple-key call can include IDs of rows that were not changed.
	 * For a single-row upsert, use {@link #execute()} with {@code id = LAST_INSERT_ID(id)} in the update clause, then
	 * immediately query {@code SELECT LAST_INSERT_ID()} in the same {@link Database#transaction(ReturningTransactionalOperation)}
	 * callback so both statements use one connection. See the
	 * <a href="https://www.pyranid.com/docs/database-specific-recipes#retrieve-the-id-from-a-my-sql-upsert">MySQL upsert recipe</a>.
	 * <p>
	 * Oracle requires explicit generated-key column names; use {@link #executeReturningGeneratedKey(Class, String...)}
	 * instead.
	 *
	 * @param resultType the type to marshal the generated-key row to
	 * @param <T>        the result type
	 * @return the single generated key row, or empty if the driver returns no generated keys
	 * @throws DatabaseException if more than one generated-key row is returned
	 * @since 4.2.0
	 */
	@NonNull
	default <T> Optional<T> executeReturningGeneratedKey(@NonNull Class<T> resultType) {
		throw new UnsupportedOperationException("executeReturningGeneratedKey is not supported by this Query implementation");
	}

	/**
	 * Executes a DML statement and maps a single JDBC-generated key row.
	 * <p>
	 * This uses JDBC {@link java.sql.Connection#prepareStatement(String, String[])} with the supplied key column names.
	 * Some drivers require column names to return generated keys for specific columns, especially when more than one
	 * generated value is available. If {@code keyColumnNames} is empty, this behaves like
	 * {@link #executeReturningGeneratedKey(Class)}, except for dialects such as Oracle which require explicit names.
	 * <p>
	 * With its default settings, MariaDB Connector/J returns only the first generated ID for one multi-row
	 * {@code INSERT}. Receiving one generated-key row therefore does not establish that only one row was inserted.
	 * To retrieve every inserted ID on MariaDB, use {@code INSERT ... RETURNING} with {@link #executeForList(Class)}.
	 * Explicit key column names do not change this default driver behavior.
	 * <p>
	 * For SQL Server multi-row identity inserts, use {@code OUTPUT} with {@link #executeForList(Class)} instead of JDBC
	 * generated keys. MySQL {@code INSERT ... ON DUPLICATE KEY UPDATE} can produce extra JDBC-generated key rows
	 * derived from the affected-row count, even with {@code id = LAST_INSERT_ID(id)}. A single-key call can therefore
	 * throw after the update has executed, while a multiple-key call can include IDs of rows that were not changed.
	 * For a single-row upsert, use {@link #execute()} with {@code id = LAST_INSERT_ID(id)} in the update clause, then
	 * immediately query {@code SELECT LAST_INSERT_ID()} in the same {@link Database#transaction(ReturningTransactionalOperation)}
	 * callback so both statements use one connection. See the
	 * <a href="https://www.pyranid.com/docs/database-specific-recipes#retrieve-the-id-from-a-my-sql-upsert">MySQL upsert recipe</a>.
	 *
	 * @param resultType      the type to marshal the generated-key row to
	 * @param keyColumnNames generated-key column names requested from the driver
	 * @param <T>             the result type
	 * @return the single generated key row, or empty if the driver returns no generated keys
	 * @throws DatabaseException if more than one generated-key row is returned
	 * @since 4.2.0
	 */
	@NonNull
	default <T> Optional<T> executeReturningGeneratedKey(@NonNull Class<T> resultType,
																											 @NonNull String @NonNull ... keyColumnNames) {
		throw new UnsupportedOperationException("executeReturningGeneratedKey is not supported by this Query implementation");
	}

	/**
	 * Executes a DML statement and maps all JDBC-generated key rows.
	 * <p>
	 * This uses JDBC {@link java.sql.Statement#RETURN_GENERATED_KEYS}. It is intended for database-generated values such
	 * as identity/auto-increment primary keys. If your SQL returns rows directly via database syntax such as PostgreSQL
	 * {@code RETURNING} or SQL Server {@code OUTPUT}, use {@link #executeForList(Class)} instead.
	 * <p>
	 * With its default settings, MariaDB Connector/J returns only the first generated ID for one multi-row
	 * {@code INSERT}. Receiving one generated-key row therefore does not establish that only one row was inserted.
	 * To retrieve every inserted ID on MariaDB, use {@code INSERT ... RETURNING} with {@link #executeForList(Class)}.
	 * Explicit key column names do not change this default driver behavior.
	 * <p>
	 * For SQL Server multi-row identity inserts, use {@code OUTPUT} with {@link #executeForList(Class)} instead of JDBC
	 * generated keys. MySQL {@code INSERT ... ON DUPLICATE KEY UPDATE} can produce extra JDBC-generated key rows
	 * derived from the affected-row count, even with {@code id = LAST_INSERT_ID(id)}. A single-key call can therefore
	 * throw after the update has executed, while a multiple-key call can include IDs of rows that were not changed.
	 * For a single-row upsert, use {@link #execute()} with {@code id = LAST_INSERT_ID(id)} in the update clause, then
	 * immediately query {@code SELECT LAST_INSERT_ID()} in the same {@link Database#transaction(ReturningTransactionalOperation)}
	 * callback so both statements use one connection. See the
	 * <a href="https://www.pyranid.com/docs/database-specific-recipes#retrieve-the-id-from-a-my-sql-upsert">MySQL upsert recipe</a>.
	 * <p>
	 * Oracle requires explicit generated-key column names; use {@link #executeReturningGeneratedKeys(Class, String...)}
	 * instead.
	 *
	 * @param resultType the type to marshal each generated-key row to
	 * @param <T>        the result type
	 * @return list of generated key rows
	 * @since 4.2.0
	 */
	@NonNull
	default <T> List<@Nullable T> executeReturningGeneratedKeys(@NonNull Class<T> resultType) {
		throw new UnsupportedOperationException("executeReturningGeneratedKeys is not supported by this Query implementation");
	}

	/**
	 * Executes a DML statement and maps all JDBC-generated key rows.
	 * <p>
	 * This uses JDBC {@link java.sql.Connection#prepareStatement(String, String[])} with the supplied key column names.
	 * Some drivers require column names to return generated keys for specific columns, especially when more than one
	 * generated value is available. If {@code keyColumnNames} is empty, this behaves like
	 * {@link #executeReturningGeneratedKeys(Class)}, except for dialects such as Oracle which require explicit names.
	 * <p>
	 * With its default settings, MariaDB Connector/J returns only the first generated ID for one multi-row
	 * {@code INSERT}. Receiving one generated-key row therefore does not establish that only one row was inserted.
	 * To retrieve every inserted ID on MariaDB, use {@code INSERT ... RETURNING} with {@link #executeForList(Class)}.
	 * Explicit key column names do not change this default driver behavior.
	 * <p>
	 * For SQL Server multi-row identity inserts, use {@code OUTPUT} with {@link #executeForList(Class)} instead of JDBC
	 * generated keys. MySQL {@code INSERT ... ON DUPLICATE KEY UPDATE} can produce extra JDBC-generated key rows
	 * derived from the affected-row count, even with {@code id = LAST_INSERT_ID(id)}. A single-key call can therefore
	 * throw after the update has executed, while a multiple-key call can include IDs of rows that were not changed.
	 * For a single-row upsert, use {@link #execute()} with {@code id = LAST_INSERT_ID(id)} in the update clause, then
	 * immediately query {@code SELECT LAST_INSERT_ID()} in the same {@link Database#transaction(ReturningTransactionalOperation)}
	 * callback so both statements use one connection. See the
	 * <a href="https://www.pyranid.com/docs/database-specific-recipes#retrieve-the-id-from-a-my-sql-upsert">MySQL upsert recipe</a>.
	 *
	 * @param resultType      the type to marshal each generated-key row to
	 * @param keyColumnNames generated-key column names requested from the driver
	 * @param <T>             the result type
	 * @return list of generated key rows
	 * @since 4.2.0
	 */
	@NonNull
	default <T> List<@Nullable T> executeReturningGeneratedKeys(@NonNull Class<T> resultType,
																														 @NonNull String @NonNull ... keyColumnNames) {
		throw new UnsupportedOperationException("executeReturningGeneratedKeys is not supported by this Query implementation");
	}

	/**
	 * Executes a DML statement in batch over groups of named parameters.
	 * <p>
	 * Any parameters already bound on this {@code Query} apply to all groups; group values override them.
	 * Each group must provide a complete set of parameter values after merging; groups must be non-null and
	 * expand to the same number of JDBC parameters (for example, IN-list sizes must match).
	 * Batch statements must not return result rows, including through {@code RETURNING} or {@code OUTPUT}.
	 * To collect IDs from a multi-row insert, use a single returning statement with {@link #executeForList(Class)},
	 * or perform a JDBC generated-key batch inside {@link Database#useRawConnection(RawConnectionOperation)}.
	 * This method returns update counts, not generated keys.
	 *
	 * @param parameterGroups groups of named parameter values (without the leading {@code :})
	 * @return the number of rows affected by the SQL statement per-group
	 */
	@NonNull
	List<Long> executeBatch(@NonNull List<? extends @NonNull Map<@NonNull String, ? extends @Nullable Object>> parameterGroups);

	/**
	 * Reads parameter groups once, executing one chunk at a time and passing its immutable JDBC update counts
	 * to the consumer in input order. The default chunk size is 500. Use {@link #batchChunkSize(Integer)} to
	 * override it. Empty input produces no statement and no callback.
	 * <p>
	 * Each chunk is a separate batch execution with its own statement customization, diagnostics and resource
	 * scope. The groups within each chunk must expand to the same SQL. Group bindings override the bindings on
	 * this query. A producer may reuse its parameter map; keep the bound values valid until the chunk executes.
	 * The consumer runs synchronously before the next chunk is read. Counts can include JDBC batch sentinels.
	 * <p>
	 * An input, validation, execution or consumer failure stops processing. Earlier chunks may already be
	 * committed when running outside a transaction. Enclose the call in
	 * {@link Database#transaction(TransactionalOperation)} and let failures escape that boundary when every
	 * chunk must commit together. In that case callbacks observe execution before the enclosing commit.
	 * A retried transaction needs fresh or replayable input on every attempt, so create the source inside the
	 * transaction: an {@code Iterable} that returns the same iterator again resumes where the failed attempt
	 * stopped and skips the groups that attempt read. Chunk callbacks can repeat.
	 *
	 * @param <M> the type of each parameter group
	 * @param parameterGroups source of named parameter groups, for example {@code stream::iterator}
	 * @param onChunk consumer of the update counts for each successfully executed chunk
	 * @since 4.10.0
	 */
	default <M extends @NonNull Map<@NonNull String, ? extends @Nullable Object>> void executeBatchIncrementally(
			@NonNull Iterable<? extends @NonNull M> parameterGroups,
			@NonNull Consumer<? super @NonNull List<@NonNull Long>> onChunk) {
		throw new UnsupportedOperationException("executeBatchIncrementally is not supported by this Query implementation");
	}

	/**
	 * Executes a DML statement that returns a single row (for example, with PostgreSQL/SQLite {@code RETURNING},
	 * MariaDB {@code INSERT ... RETURNING}, or SQL Server {@code OUTPUT}).
	 *
	 * @param resultType the type to marshal the row to
	 * @param <T>        the result type
	 * @return the single result, or empty if no rows
	 * @throws DatabaseException if more than one row is returned
	 */
	@NonNull
	<T> Optional<T> executeForObject(@NonNull Class<T> resultType);

	/**
	 * Executes a DML statement that returns multiple rows (for example, with PostgreSQL/SQLite {@code RETURNING},
	 * MariaDB {@code INSERT ... RETURNING}, or SQL Server {@code OUTPUT}).
	 *
	 * @param resultType the type to marshal each row to
	 * @param <T>        the result type
	 * @return list of results
	 */
	@NonNull
	<T> List<@Nullable T> executeForList(@NonNull Class<T> resultType);
}
