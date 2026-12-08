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
import javax.annotation.concurrent.ThreadSafe;
import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.UnaryOperator;
import java.util.regex.Pattern;

import static java.lang.String.format;
import static java.lang.System.nanoTime;
import static java.util.Objects.requireNonNull;

/**
 * Main class for performing database access operations.
 *
 * @author <a href="https://www.revetkn.com">Mark Allen</a>
 * @since 1.0.0
 */
@ThreadSafe
public final class Database {
	private static final int DEFAULT_PARSED_SQL_CACHE_CAPACITY = 1024;
	private static final int MAX_DIAGNOSTIC_MESSAGE_LENGTH = 1024;
	private static final int MAX_DIAGNOSTIC_PARAMETER_LENGTH = 256;
	private static final int MAX_DIAGNOSTIC_PARAMETERS_LENGTH = 2048;
	private static final int MAX_DIAGNOSTIC_SQL_LENGTH = 2048;
	@NonNull
	private static final String TRUNCATED_SUFFIX = "... (truncated)";
	@NonNull
	private static final Pattern DIAGNOSTIC_WHITESPACE_PATTERN = Pattern.compile("\\s+");

	@NonNull
	private final DataSource dataSource;
	@NonNull
	private final DatabaseType databaseType;
	@NonNull
	private final DatabaseDialect databaseDialect;
	@NonNull
	private final ZoneId timeZone;
	@NonNull
	private final AmbiguousTimestampBindingStrategy ambiguousTimestampBindingStrategy;
	@NonNull
	private final InstanceProvider instanceProvider;
	@NonNull
	private final ResultSetMapper resultSetMapper;
	@NonNull
	private final ParameterRedactor parameterRedactor;
	@NonNull
	private final MetricsCollectorDispatcher metricsCollectorDispatcher;
	@NonNull
	private final TransactionCoordinator transactions;
	@Nullable
	private final Duration queryTimeout;
	@Nullable
	private final Integer fetchSize;
	@Nullable
	private final Integer maxRows;
	@NonNull
	private final SqlCompiler sqlCompiler;
	@NonNull
	private final AtomicLong defaultIdGenerator;

	@NonNull
	private final StatementExecutor statementExecutor;

	private Database(@NonNull Builder builder) {
		requireNonNull(builder);

		this.dataSource = requireNonNull(builder.dataSource);
		this.databaseType = builder.databaseType;
		this.databaseDialect = this.databaseType.dialect();
		this.timeZone = builder.timeZone == null ? ZoneId.systemDefault() : builder.timeZone;
		this.ambiguousTimestampBindingStrategy = builder.ambiguousTimestampBindingStrategy == null
				? AmbiguousTimestampBindingStrategy.TIMESTAMP_WITH_TIME_ZONE
				: builder.ambiguousTimestampBindingStrategy;
		this.instanceProvider = builder.instanceProvider == null ? new InstanceProvider() {} : builder.instanceProvider;
		PreparedStatementBinder preparedStatementBinder = builder.preparedStatementBinder == null ? PreparedStatementBinder.withDefaultConfiguration() : builder.preparedStatementBinder;
		this.resultSetMapper = builder.resultSetMapper == null ? ResultSetMapper.withDefaultConfiguration() : builder.resultSetMapper;
		StatementLogger statementLogger = builder.statementLogger == null ? (statementLog) -> {} : builder.statementLogger;
		this.parameterRedactor = builder.parameterRedactor == null ? ParameterRedactor.none() : builder.parameterRedactor;
		this.metricsCollectorDispatcher = new MetricsCollectorDispatcher(builder.metricsCollector);
		this.transactions = new TransactionCoordinator(this.dataSource, this.metricsCollectorDispatcher,
				this.databaseType);
		this.queryTimeout = validateQueryTimeout(builder.queryTimeout);
		this.fetchSize = validateNonNegativeStatementSetting("fetchSize", builder.fetchSize);
		this.maxRows = validateNonNegativeStatementSetting("maxRows", builder.maxRows);
		if (builder.parsedSqlCacheCapacity != null && builder.parsedSqlCacheCapacity < 0)
			throw new IllegalArgumentException("parsedSqlCacheCapacity must be >= 0");

		int parsedSqlCacheCapacity = builder.parsedSqlCacheCapacity == null
				? DEFAULT_PARSED_SQL_CACHE_CAPACITY
				: builder.parsedSqlCacheCapacity;
		this.sqlCompiler = new SqlCompiler(this.databaseType, parsedSqlCacheCapacity);
		this.defaultIdGenerator = new AtomicLong();
		this.statementExecutor = new StatementExecutor(this, this.instanceProvider, this.resultSetMapper, preparedStatementBinder,
				statementLogger, this.metricsCollectorDispatcher, new StatementConnections(this.dataSource,
				this::currentTransactionForDatabaseOperation, connection -> closeConnection(connection, this.databaseDialect),
				this.databaseType, this.databaseDialect));
	}

	/**
	 * Provides a {@link Database} builder for the given {@link DataSource} and database type.
	 * <p>
	 * Neither creating the builder nor calling {@link Builder#build()} acquires a connection or inspects JDBC metadata.
	 *
	 * @param dataSource data source used to create the {@link Database} builder
	 * @param databaseType database type to use; choose {@link DatabaseType#GENERIC} for a database without dedicated handling
	 * @return a {@link Database} builder
	 * @since 4.8.0
	 */
	@NonNull
	public static Builder with(@NonNull DataSource dataSource, @NonNull DatabaseType databaseType) {
		return new Builder(dataSource, databaseType);
	}

	/**
	 * Gets a reference to the current transaction, if any.
	 *
	 * @return the current transaction
	 */
	@NonNull
	public Optional<Transaction> currentTransaction() {
		return this.transactions.currentTransaction();
	}

	@NonNull
	Optional<Transaction> currentTransactionForDatabaseOperation() {
		return this.transactions.currentTransactionForDatabaseOperation();
	}

	static boolean hasAmbientTransaction() {
		return TransactionCoordinator.hasAmbientTransaction();
	}

	/**
	 * Performs an operation transactionally.
	 * <p>
	 * The transaction will be automatically rolled back if an exception bubbles out of {@code transactionalOperation}.
	 * <p>
	 * On PostgreSQL and DuckDB, pre-commit validation can refuse commit even when the callback returns normally:
	 * the transaction may be aborted, or a required check may be unable to establish transaction usability.
	 * Pyranid attempts the normal rollback path and this method throws {@link DatabaseException}; handling a
	 * statement failure inside the callback does not guarantee successful completion.
	 * <p>
	 * Nested calls to {@code transaction(...)} are independent transactions with independent JDBC connections; they do
	 * not automatically join an outer transaction. Use {@link #participate(Transaction, TransactionalOperation)} to join an
	 * existing transaction explicitly. A transaction is scoped to the {@link DataSource} instance that created it; a
	 * {@link Database} using a different {@link DataSource} fails fast instead of joining it.
	 *
	 * @param transactionalOperation the operation to perform transactionally
	 * @throws DatabaseException if pre-commit validation detects an aborted transaction or cannot establish usability
	 */
	public void transaction(@NonNull TransactionalOperation transactionalOperation) {
		requireNonNull(transactionalOperation);

		transaction(() -> {
			transactionalOperation.perform();
			return Optional.empty();
		});
	}

	/**
	 * Performs an operation transactionally with the given options.
	 * <p>
	 * The transaction will be automatically rolled back if an exception bubbles out of {@code transactionalOperation}.
	 * <p>
	 * On PostgreSQL and DuckDB, pre-commit validation can refuse commit even when the callback returns normally:
	 * the transaction may be aborted, or a required check may be unable to establish transaction usability.
	 * Pyranid attempts the normal rollback path and this method throws {@link DatabaseException}; handling a
	 * statement failure inside the callback does not guarantee successful completion.
	 * <p>
	 * Nested calls to {@code transaction(...)} are independent transactions with independent JDBC connections; they do
	 * not automatically join an outer transaction. Use {@link #participate(Transaction, TransactionalOperation)} to join an
	 * existing transaction explicitly. A transaction is scoped to the {@link DataSource} instance that created it; a
	 * {@link Database} using a different {@link DataSource} fails fast instead of joining it.
	 *
	 * @param transactionOptions     options to apply to the transaction
	 * @param transactionalOperation the operation to perform transactionally
	 * @throws DatabaseException if pre-commit validation detects an aborted transaction or cannot establish usability
	 * @since 4.2.0
	 */
	public void transaction(@NonNull TransactionOptions transactionOptions,
													@NonNull TransactionalOperation transactionalOperation) {
		requireNonNull(transactionOptions);
		requireNonNull(transactionalOperation);

		transaction(transactionOptions, () -> {
			transactionalOperation.perform();
			return Optional.empty();
		});
	}

	/**
	 * Performs an operation transactionally and optionally returns a value.
	 * <p>
	 * The transaction will be automatically rolled back if an exception bubbles out of {@code transactionalOperation}.
	 * <p>
	 * On PostgreSQL and DuckDB, pre-commit validation can refuse commit even when the callback returns normally:
	 * the transaction may be aborted, or a required check may be unable to establish transaction usability.
	 * Pyranid attempts the normal rollback path and this method throws {@link DatabaseException}; handling a
	 * statement failure inside the callback does not guarantee successful completion.
	 * <p>
	 * Nested calls to {@code transaction(...)} are independent transactions with independent JDBC connections; they do
	 * not automatically join an outer transaction. Use {@link #participate(Transaction, ReturningTransactionalOperation)} to
	 * join an existing transaction explicitly. A transaction is scoped to the {@link DataSource} instance that created it; a
	 * {@link Database} using a different {@link DataSource} fails fast instead of joining it.
	 *
	 * @param transactionalOperation the operation to perform transactionally
	 * @param <T>                    the type to be returned
	 * @return the result of the transactional operation
	 * @throws DatabaseException if pre-commit validation detects an aborted transaction or cannot establish usability
	 */
	@NonNull
	public <T> Optional<T> transaction(@NonNull ReturningTransactionalOperation<? extends T> transactionalOperation) {
		requireNonNull(transactionalOperation);
		return transaction(TransactionOptions.DEFAULT, transactionalOperation);
	}

	/**
	 * Performs an operation transactionally with the given options, optionally returning a value.
	 * <p>
	 * The transaction will be automatically rolled back if an exception bubbles out of {@code transactionalOperation}.
	 * <p>
	 * On PostgreSQL and DuckDB, pre-commit validation can refuse commit even when the callback returns normally:
	 * the transaction may be aborted, or a required check may be unable to establish transaction usability.
	 * Pyranid attempts the normal rollback path and this method throws {@link DatabaseException}; handling a
	 * statement failure inside the callback does not guarantee successful completion.
	 * <p>
	 * Ordinary failure-derived interruption is restored after cleanup and post-transaction hooks, only when no enclosing
	 * Pyranid transaction remains bound. Handling a nested failure does not defer cancellation to the outer boundary;
	 * callers that intend cancellation must rethrow or restore the flag. A final propagating {@link Error} restores its
	 * reachable interruption evidence even with an enclosing transaction.
	 * <p>
	 * Nested calls to {@code transaction(...)} are independent transactions with independent JDBC connections; they do
	 * not automatically join an outer transaction. Use {@link #participate(Transaction, ReturningTransactionalOperation)} to
	 * join an existing transaction explicitly. A transaction is scoped to the {@link DataSource} instance that created it; a
	 * {@link Database} using a different {@link DataSource} fails fast instead of joining it.
	 *
	 * @param transactionOptions     options to apply to the transaction
	 * @param transactionalOperation the operation to perform transactionally
	 * @param <T>                    the type to be returned
	 * @return the result of the transactional operation
	 * @throws DatabaseException if pre-commit validation detects an aborted transaction or cannot establish usability
	 * @since 4.2.0
	 */
	@NonNull
	public <T> Optional<T> transaction(@NonNull TransactionOptions transactionOptions,
																		 @NonNull ReturningTransactionalOperation<? extends T> transactionalOperation) {
		return this.transactions.run(transactionOptions, transactionalOperation);
	}

	/**
	 * Performs one independent transaction attempt and returns its database outcome and invocation failure.
	 * Uses the default options and performs no automatic retry. A normal rollback-only callback has no failure unless
	 * completion reports one: a physical begin failure the callback caught, a refusal after uncertain internal
	 * parameter-metadata protection, a failed rollback, connection cleanup or post-transaction hook, or an uncertain SQLite
	 * outcome. A committed transaction can likewise retain a cleanup or hook failure.
	 * <p>
	 * On PostgreSQL and DuckDB, pre-commit validation can refuse commit after a normal callback return if the
	 * transaction is aborted or a required check cannot establish usability. The refusal is retained in the outcome's
	 * failure. Acknowledged rollback reports {@link TransactionResult#ROLLED_BACK}, as does an observed full SQLite
	 * rollback when Pyranid can establish that no application work committed. An uncertain outcome after application
	 * work could have executed reports {@link TransactionResult#IN_DOUBT}. A final {@link Error} still escapes.
	 *
	 * @param operation the transactional operation
	 * @return the completed transaction outcome, with no attempted value
	 * @since 4.9.0
	 */
	@NonNull
	public TransactionOutcome<Void> transactionWithOutcome(@NonNull TransactionalOperation operation) {
		return transactionWithOutcome(TransactionOptions.DEFAULT, operation);
	}

	/**
	 * Performs one independent transaction attempt with explicit options, returning its result and ordinary failure.
	 * Argument validation still throws normally; an operational acquisition/begin failure produces an outcome.
	 * Nested calls own independent connections. Use {@code participate(...)} to join a transaction explicitly.
	 * <p>
	 * On PostgreSQL and DuckDB, pre-commit validation can refuse commit after a normal callback return if the
	 * transaction is aborted or a required check cannot establish usability. The refusal is retained in the outcome's
	 * failure. Acknowledged rollback reports {@link TransactionResult#ROLLED_BACK}, as does an observed full SQLite
	 * rollback when Pyranid can establish that no application work committed. An uncertain outcome after application
	 * work could have executed reports {@link TransactionResult#IN_DOUBT}. A final {@link Error} still escapes.
	 *
	 * @param options transaction options
	 * @param operation the transactional operation
	 * @return the completed transaction outcome, with no attempted value
	 * @since 4.9.0
	 */
	@NonNull
	public TransactionOutcome<Void> transactionWithOutcome(@NonNull TransactionOptions options,
			@NonNull TransactionalOperation operation) {
		requireNonNull(options);
		requireNonNull(operation);
		return transactionWithOutcome(options, () -> {
			operation.perform();
			return Optional.empty();
		});
	}

	/**
	 * Performs one independent transaction attempt and retains the value returned normally by its callback.
	 * The attempted value is available even if completion rolls back, becomes uncertain or fails after commit.
	 * Uses default options; see the options overload for failure and interruption semantics.
	 * <p>
	 * On PostgreSQL and DuckDB, pre-commit validation can refuse commit after a normal callback return if the
	 * transaction is aborted or a required check cannot establish usability. The refusal is retained in the outcome's
	 * failure. Acknowledged rollback reports {@link TransactionResult#ROLLED_BACK}, as does an observed full SQLite
	 * rollback when Pyranid can establish that no application work committed. An uncertain outcome after application
	 * work could have executed reports {@link TransactionResult#IN_DOUBT}. A final {@link Error} still escapes.
	 *
	 * @param operation the transactional operation
	 * @param <T> the callback value type
	 * @return the completed transaction outcome and attempted callback value
	 * @since 4.9.0
	 */
	@NonNull
	public <T> TransactionOutcome<T> transactionWithOutcome(@NonNull ReturningTransactionalOperation<? extends T> operation) {
		return transactionWithOutcome(TransactionOptions.DEFAULT, operation);
	}

	/**
	 * Performs one independent transaction attempt, returning its final completion and attempted callback value.
	 * <p>
	 * The callback runs once. Ordinary invocation failures, including programming errors, are retained instead of
	 * thrown, with the traditional API's wrapping, causes and suppressed failures. A final {@link Error} escapes
	 * after best-effort completion and observation. Null arguments and failures before a boundary exists still throw.
	 * An empty or accidentally null callback Optional is normalized to empty; a callback that throws has no value.
	 * <p>
	 * Result, value and failure describe separate facts. Rollback-only completion can retain a value without a
	 * failure, and successful commit can retain a cleanup or hook failure. The configured completion observer sees
	 * the same completion after cleanup and hooks. Its own failure remains contained.
	 * <p>
	 * With no enclosing transaction, interruption from a returned failure is restored before return. With an enclosing
	 * transaction, Pyranid preserves an already-pending flag but does not newly publish interruption from a handled
	 * outcome; that evidence remains in its failure. A propagating final Error follows the throwing API's restoration.
	 * <p>
	 * This method never retries and does not join an ambient transaction. Do not combine it with retries by nesting
	 * it inside {@code transactionWithRetry(...)}: that creates an independent transaction. An uncertain result needs
	 * application reconciliation under the original durable operation identity; it does not authorize replay.
	 * <p>
	 * On PostgreSQL and DuckDB, pre-commit validation can refuse commit after a normal callback return if the
	 * transaction is aborted or a required check cannot establish usability. The refusal is retained in the outcome's
	 * failure. Acknowledged rollback reports {@link TransactionResult#ROLLED_BACK}, as does an observed full SQLite
	 * rollback when Pyranid can establish that no application work committed. An uncertain outcome after application
	 * work could have executed reports {@link TransactionResult#IN_DOUBT}. A final {@link Error} still escapes.
	 *
	 * @param options transaction options
	 * @param operation the transactional operation
	 * @param <T> the callback value type
	 * @return the completed transaction outcome and attempted callback value
	 * @since 4.9.0
	 */
	@NonNull
	public <T> TransactionOutcome<T> transactionWithOutcome(@NonNull TransactionOptions options,
			@NonNull ReturningTransactionalOperation<? extends T> operation) {
		return this.transactions.runWithOutcome(options, operation);
	}

	/**
	 * Performs an operation transactionally, retrying according to the given retry policy.
	 * <p>
	 * The entire transaction closure may run more than once. Keep non-idempotent external side effects outside the closure
	 * unless they are safe to repeat.
	 * <p>
	 * For a {@link DatabaseException}, Pyranid consults the retry policy only when replay is known to be safe. Body
	 * failures require a proven rollback and no retained committed, in-doubt or cancellation evidence. This includes
	 * a full SQLite rollback when the native listener establishes that no application work committed. A failure before
	 * a physical transaction becomes available to application work can also be eligible even if best-effort rollback of that
	 * discarded begin candidate fails. The retry policy still decides whether an eligible failure should be retried.
	 * <p>
	 * A physical commit failure is eligible only when the original driver's exception has a direct, readable SQLState
	 * {@code 40001}, the dialect classifies it as a serialization failure, its cause/next/suppressed evidence is consistent
	 * and readable, and the follow-up rollback succeeds. Transport or causal I/O failures, missing or different subordinate
	 * SQLStates, and vendor-only diagnostics such as Oracle {@code 8177} or SQL Server {@code 3960} do not establish that
	 * proof. On SQLite, a commit failure is also eligible when SQLite shows that the {@code COMMIT} applied nothing and that
	 * nothing committed before it: the failure is Xerial's own exception, the transaction is still open, and Pyranid's
	 * commit listener saw no commit or rollback and could not have missed one, as the transaction guide describes; the
	 * follow-up rollback must succeed. The tested DuckDB driver supplies no SQLState for commit conflicts, so those outcomes remain
	 * {@link TransactionResult#IN_DOUBT} and are not retried. Other uncertain commit outcomes, failed rollback after
	 * application work could execute, and failures after successful commit are never replayed.
	 * <p>
	 * On PostgreSQL and DuckDB, pre-commit validation can refuse completion after a normal callback return. The refusal
	 * can inherit classification from an earlier handled failure; after acknowledged rollback, an accepting retry policy
	 * can therefore rerun that normally returned callback. Keep the entire callback safe to replay.
	 * <p>
	 * A savepoint-scope ownership conflict at completion is never replayed, with or without a successful rollback: the
	 * guard raises an {@link IllegalStateException}, not a {@link DatabaseException}, so the conflict leaves this method
	 * without reaching the retry policy. What a successful rollback changes is the attempt's outcome evidence; the conflict
	 * no longer records an indeterminate outcome, so a conflict raised and handled by an independent transaction inside the
	 * closure no longer fences a retry of a later failure.
	 * <p>
	 * Unlike {@link #transaction(TransactionalOperation)} and related transaction methods, retrying methods return
	 * {@link TransactionRetryResult} so callers can inspect failures that were recovered before success.
	 * <p>
	 * This method rejects a call when the innermost ambient transaction on the calling thread uses the same
	 * {@link DataSource} instance, including across different {@code Database} wrappers. Only that innermost transaction
	 * is checked. If a transaction on another source hides an older matching transaction, this method starts an independent
	 * retrying transaction; retries do not restart either surrounding transaction.
	 *
	 * @param retryPolicy           retry policy to apply
	 * @param transactionalOperation the operation to perform transactionally
	 * @return retry result containing any failures retried before success
	 * @since 4.4.0
	 */
	@NonNull
	public TransactionRetryResult<Void> transactionWithRetry(@NonNull RetryPolicy retryPolicy,
																													@NonNull TransactionalOperation transactionalOperation) {
		requireNonNull(retryPolicy);
		requireNonNull(transactionalOperation);

		return transactionWithRetry(retryPolicy, () -> {
			transactionalOperation.perform();
			return Optional.<Void>empty();
		});
	}

	/**
	 * Performs an operation transactionally with the given options, retrying according to the given retry policy.
	 * <p>
	 * The entire transaction closure may run more than once. Keep non-idempotent external side effects outside the closure
	 * unless they are safe to repeat.
	 * <p>
	 * For a {@link DatabaseException}, Pyranid consults the retry policy only when replay is known to be safe. Body
	 * failures require a proven rollback and no retained committed, in-doubt or cancellation evidence. This includes
	 * a full SQLite rollback when the native listener establishes that no application work committed. A failure before
	 * a physical transaction becomes available to application work can also be eligible even if best-effort rollback of that
	 * discarded begin candidate fails. The retry policy still decides whether an eligible failure should be retried.
	 * <p>
	 * A physical commit failure is eligible only when the original driver's exception has a direct, readable SQLState
	 * {@code 40001}, the dialect classifies it as a serialization failure, its cause/next/suppressed evidence is consistent
	 * and readable, and the follow-up rollback succeeds. Transport or causal I/O failures, missing or different subordinate
	 * SQLStates, and vendor-only diagnostics such as Oracle {@code 8177} or SQL Server {@code 3960} do not establish that
	 * proof. On SQLite, a commit failure is also eligible when SQLite shows that the {@code COMMIT} applied nothing and that
	 * nothing committed before it: the failure is Xerial's own exception, the transaction is still open, and Pyranid's
	 * commit listener saw no commit or rollback and could not have missed one, as the transaction guide describes; the
	 * follow-up rollback must succeed. The tested DuckDB driver supplies no SQLState for commit conflicts, so those outcomes remain
	 * {@link TransactionResult#IN_DOUBT} and are not retried. Other uncertain commit outcomes, failed rollback after
	 * application work could execute, and failures after successful commit are never replayed.
	 * <p>
	 * On PostgreSQL and DuckDB, pre-commit validation can refuse completion after a normal callback return. The refusal
	 * can inherit classification from an earlier handled failure; after acknowledged rollback, an accepting retry policy
	 * can therefore rerun that normally returned callback. Keep the entire callback safe to replay.
	 * <p>
	 * A savepoint-scope ownership conflict at completion is never replayed, with or without a successful rollback: the
	 * guard raises an {@link IllegalStateException}, not a {@link DatabaseException}, so the conflict leaves this method
	 * without reaching the retry policy. What a successful rollback changes is the attempt's outcome evidence; the conflict
	 * no longer records an indeterminate outcome, so a conflict raised and handled by an independent transaction inside the
	 * closure no longer fences a retry of a later failure.
	 * <p>
	 * Unlike {@link #transaction(TransactionOptions, TransactionalOperation)} and related transaction methods, retrying
	 * methods return {@link TransactionRetryResult} so callers can inspect failures that were recovered before success.
	 * <p>
	 * This method rejects a call when the innermost ambient transaction on the calling thread uses the same
	 * {@link DataSource} instance, including across different {@code Database} wrappers. Only that innermost transaction
	 * is checked. If a transaction on another source hides an older matching transaction, this method starts an independent
	 * retrying transaction; retries do not restart either surrounding transaction.
	 *
	 * @param retryPolicy           retry policy to apply
	 * @param transactionOptions     options to apply to each transaction attempt
	 * @param transactionalOperation the operation to perform transactionally
	 * @return retry result containing any failures retried before success
	 * @since 4.4.0
	 */
	@NonNull
	public TransactionRetryResult<Void> transactionWithRetry(@NonNull RetryPolicy retryPolicy,
																													@NonNull TransactionOptions transactionOptions,
																													@NonNull TransactionalOperation transactionalOperation) {
		requireNonNull(retryPolicy);
		requireNonNull(transactionOptions);
		requireNonNull(transactionalOperation);

		return transactionWithRetry(retryPolicy, transactionOptions, () -> {
			transactionalOperation.perform();
			return Optional.<Void>empty();
		});
	}

	/**
	 * Performs an operation transactionally and optionally returns a value, retrying according to the given retry policy.
	 * <p>
	 * The entire transaction closure may run more than once. Keep non-idempotent external side effects outside the closure
	 * unless they are safe to repeat.
	 * <p>
	 * For a {@link DatabaseException}, Pyranid consults the retry policy only when replay is known to be safe. Body
	 * failures require a proven rollback and no retained committed, in-doubt or cancellation evidence. This includes
	 * a full SQLite rollback when the native listener establishes that no application work committed. A failure before
	 * a physical transaction becomes available to application work can also be eligible even if best-effort rollback of that
	 * discarded begin candidate fails. The retry policy still decides whether an eligible failure should be retried.
	 * <p>
	 * A physical commit failure is eligible only when the original driver's exception has a direct, readable SQLState
	 * {@code 40001}, the dialect classifies it as a serialization failure, its cause/next/suppressed evidence is consistent
	 * and readable, and the follow-up rollback succeeds. Transport or causal I/O failures, missing or different subordinate
	 * SQLStates, and vendor-only diagnostics such as Oracle {@code 8177} or SQL Server {@code 3960} do not establish that
	 * proof. On SQLite, a commit failure is also eligible when SQLite shows that the {@code COMMIT} applied nothing and that
	 * nothing committed before it: the failure is Xerial's own exception, the transaction is still open, and Pyranid's
	 * commit listener saw no commit or rollback and could not have missed one, as the transaction guide describes; the
	 * follow-up rollback must succeed. The tested DuckDB driver supplies no SQLState for commit conflicts, so those outcomes remain
	 * {@link TransactionResult#IN_DOUBT} and are not retried. Other uncertain commit outcomes, failed rollback after
	 * application work could execute, and failures after successful commit are never replayed.
	 * <p>
	 * On PostgreSQL and DuckDB, pre-commit validation can refuse completion after a normal callback return. The refusal
	 * can inherit classification from an earlier handled failure; after acknowledged rollback, an accepting retry policy
	 * can therefore rerun that normally returned callback. Keep the entire callback safe to replay.
	 * <p>
	 * A savepoint-scope ownership conflict at completion is never replayed, with or without a successful rollback: the
	 * guard raises an {@link IllegalStateException}, not a {@link DatabaseException}, so the conflict leaves this method
	 * without reaching the retry policy. What a successful rollback changes is the attempt's outcome evidence; the conflict
	 * no longer records an indeterminate outcome, so a conflict raised and handled by an independent transaction inside the
	 * closure no longer fences a retry of a later failure.
	 * <p>
	 * Unlike {@link #transaction(ReturningTransactionalOperation)} and related transaction methods, retrying methods return
	 * {@link TransactionRetryResult} so callers can inspect failures that were recovered before success.
	 * <p>
	 * This method rejects a call when the innermost ambient transaction on the calling thread uses the same
	 * {@link DataSource} instance, including across different {@code Database} wrappers. Only that innermost transaction
	 * is checked. If a transaction on another source hides an older matching transaction, this method starts an independent
	 * retrying transaction; retries do not restart either surrounding transaction.
	 *
	 * @param retryPolicy           retry policy to apply
	 * @param transactionalOperation the operation to perform transactionally
	 * @param <T>                    the type to be returned
	 * @return retry result containing the final completion, callback value and any previously retried failures
	 * @since 4.4.0
	 */
	@NonNull
	public <T> TransactionRetryResult<T> transactionWithRetry(@NonNull RetryPolicy retryPolicy,
																													 @NonNull ReturningTransactionalOperation<? extends T> transactionalOperation) {
		requireNonNull(retryPolicy);
		requireNonNull(transactionalOperation);

		return transactionWithRetry(retryPolicy, TransactionOptions.DEFAULT, transactionalOperation);
	}

	/**
	 * Performs an operation transactionally with the given options and optionally returns a value, retrying according to the
	 * given retry policy.
	 * <p>
	 * The entire transaction closure may run more than once. Keep non-idempotent external side effects outside the closure
	 * unless they are safe to repeat.
	 * <p>
	 * For a {@link DatabaseException}, Pyranid consults the retry policy only when replay is known to be safe. Body
	 * failures require a proven rollback and no retained committed, in-doubt or cancellation evidence. This includes
	 * a full SQLite rollback when the native listener establishes that no application work committed. A failure before
	 * a physical transaction becomes available to application work can also be eligible even if best-effort rollback of that
	 * discarded begin candidate fails. The retry policy still decides whether an eligible failure should be retried.
	 * <p>
	 * A physical commit failure is eligible only when the original driver's exception has a direct, readable SQLState
	 * {@code 40001}, the dialect classifies it as a serialization failure, its cause/next/suppressed evidence is consistent
	 * and readable, and the follow-up rollback succeeds. Transport or causal I/O failures, missing or different subordinate
	 * SQLStates, and vendor-only diagnostics such as Oracle {@code 8177} or SQL Server {@code 3960} do not establish that
	 * proof. On SQLite, a commit failure is also eligible when SQLite shows that the {@code COMMIT} applied nothing and that
	 * nothing committed before it: the failure is Xerial's own exception, the transaction is still open, and Pyranid's
	 * commit listener saw no commit or rollback and could not have missed one, as the transaction guide describes; the
	 * follow-up rollback must succeed. The tested DuckDB driver supplies no SQLState for commit conflicts, so those outcomes remain
	 * {@link TransactionResult#IN_DOUBT} and are not retried. Other uncertain commit outcomes, failed rollback after
	 * application work could execute, and failures after successful commit are never replayed.
	 * <p>
	 * On PostgreSQL and DuckDB, pre-commit validation can refuse completion after a normal callback return. The refusal
	 * can inherit classification from an earlier handled failure; after acknowledged rollback, an accepting retry policy
	 * can therefore rerun that normally returned callback. Keep the entire callback safe to replay.
	 * <p>
	 * A savepoint-scope ownership conflict at completion is never replayed, with or without a successful rollback: the
	 * guard raises an {@link IllegalStateException}, not a {@link DatabaseException}, so the conflict leaves this method
	 * without reaching the retry policy. What a successful rollback changes is the attempt's outcome evidence; the conflict
	 * no longer records an indeterminate outcome, so a conflict raised and handled by an independent transaction inside the
	 * closure no longer fences a retry of a later failure.
	 * <p>
	 * Unlike {@link #transaction(TransactionOptions, ReturningTransactionalOperation)} and related transaction methods,
	 * retrying methods return {@link TransactionRetryResult} so callers can inspect failures that were recovered before
	 * success.
	 * <p>
	 * This method rejects a call when the innermost ambient transaction on the calling thread uses the same
	 * {@link DataSource} instance, including across different {@code Database} wrappers. Only that innermost transaction
	 * is checked. If a transaction on another source hides an older matching transaction, this method starts an independent
	 * retrying transaction; retries do not restart either surrounding transaction.
	 *
	 * @param retryPolicy           retry policy to apply
	 * @param transactionOptions     options to apply to each transaction attempt
	 * @param transactionalOperation the operation to perform transactionally
	 * @param <T>                    the type to be returned
	 * @return retry result containing the final completion, callback value and any previously retried failures
	 * @since 4.4.0
	 */
	@NonNull
	public <T> TransactionRetryResult<T> transactionWithRetry(@NonNull RetryPolicy retryPolicy,
																													 @NonNull TransactionOptions transactionOptions,
																													 @NonNull ReturningTransactionalOperation<? extends T> transactionalOperation) {
		requireNonNull(retryPolicy);
		requireNonNull(transactionOptions);
		requireNonNull(transactionalOperation);

		if (currentTransaction().isPresent())
			throw new IllegalStateException("transactionWithRetry must not be called within an existing transaction");

		var attempts = RetryExecutor.DEFAULT.execute(retryPolicy, () -> this.transactions.<T>runAttempt(transactionOptions, transactionalOperation));
		return new TransactionRetryResult<>(attempts.value().attemptedValue(), attempts.value().completion(), attempts.priorFailures());
	}

	static void closeConnection(@NonNull Connection connection, @NonNull DatabaseDialect databaseDialect) {
		requireNonNull(connection);
		requireNonNull(databaseDialect);

		try {
			connection.close();
		} catch (SQLException e) {
			throw DatabaseException.wrapSafely("Unable to close database connection", e, databaseDialect);
		}
	}

	@NonNull
	static DatabaseException databaseExceptionWithStatementContext(@NonNull StatementContext<?> context, @NonNull Throwable cause) {
		return databaseExceptionWithStatementContext(JdbcCallbackContext.current(), context, null, cause);
	}

	@NonNull
	static DatabaseException databaseExceptionWithStatementContext(@NonNull StatementContext<?> context,
			@NonNull String message, @NonNull Throwable cause) {
		return databaseExceptionWithStatementContext(JdbcCallbackContext.current(), context, message, cause);
	}

	static DatabaseException databaseExceptionWithStatementContext(@Nullable StatementExecution execution,
			StatementContext<?> context, @Nullable String message, Throwable cause) {
		// Exception accessors, parameter redaction and diagnostic rendering may all reenter the database.
		boolean beforeContinuityLoss = execution != null && execution.beforeSqliteFailureDiagnostics();
		DatabaseException wrapped = formatStatementFailure(context, message, cause);
		if (beforeContinuityLoss) execution.recordSqliteReportedFailure(cause instanceof Error ? cause : wrapped);
		return wrapped;
	}

	private static DatabaseException formatStatementFailure(StatementContext<?> context, @Nullable String message, Throwable cause) {
		if (message == null && cause instanceof DatabaseException exception && exception.areStatementDiagnosticsApplied())
			return exception;

		boolean useCauseMessage = message == null;
		if (message == null) message = DatabaseException.messageSafely(cause, "Database operation failed");
		SecureParameterSupport.DiagnosticScrub scrub = diagnosticScrubForStatementContext(context);
		if (useCauseMessage && cause instanceof DatabaseException exception
				&& scrub.redactor() == null && scrub.needleRenderingFailureDescriptions().isEmpty())
			return exception;
		return databaseExceptionWithStatementContext(context, message, cause, scrub);
	}

	@NonNull
	static DatabaseException databaseExceptionWithStatementContext(@NonNull StatementContext<?> statementContext,
																															@NonNull String message,
																															@NonNull Throwable cause,
																															SecureParameterSupport.@NonNull DiagnosticScrub diagnosticScrub) {
		requireNonNull(statementContext);
		requireNonNull(message);
		requireNonNull(cause);
		requireNonNull(diagnosticScrub);

		UnaryOperator<String> diagnosticRedactor = diagnosticScrub.redactor();

		// Scrub the RAW message before whitespace-collapsing/truncation: bounding first would break needles
		// containing consecutive whitespace and can cut a secret mid-way, leaving an unmatchable prefix
		String scrubbedMessage;
		try {
			scrubbedMessage = diagnosticRedactor == null ? message : diagnosticRedactor.apply(message);
		} catch (Throwable diagnosticFailure) {
			if (cause != diagnosticFailure) cause.addSuppressed(diagnosticFailure);
			// A failed redactor must not expose the unredacted driver text as the replacement message.
			scrubbedMessage = "Database operation failed";
		}

		StatementDiagnostic statementDiagnostic = statementDiagnostic(statementContext);
		String diagnosticMessage = format("%s [%s]",
				boundedDiagnosticMessage(scrubbedMessage), statementDiagnostic.diagnostic());
		DatabaseException databaseException = DatabaseException.wrapSafely(diagnosticMessage, cause,
				statementContext.getDatabaseDialect(), diagnosticRedactor);
		databaseException.markStatementDiagnosticsApplied();

		if (statementDiagnostic.parameterRenderingFailure() != null)
			databaseException.addSuppressed(statementDiagnostic.parameterRenderingFailure());

		for (String failureDescription : diagnosticScrub.needleRenderingFailureDescriptions())
			databaseException.addSuppressed(new RuntimeException(format(
					"Unable to render a secure parameter for diagnostic scrubbing: %s", failureDescription)));

		return databaseException;
	}

	private static SecureParameterSupport.@NonNull DiagnosticScrub diagnosticScrubForStatementContext(@NonNull StatementContext<?> statementContext) {
		requireNonNull(statementContext);

		try {
			return SecureParameterSupport.diagnosticScrubForParameters(statementContext.getParameters());
		} catch (Throwable ignored) {
			// Per-needle failures are handled inside diagnosticScrubForParameters; reaching here would be
			// catastrophic (a plain getter throwing) - fall back to no scrubbing rather than losing the exception
			return SecureParameterSupport.DiagnosticScrub.NONE;
		}
	}

	@NonNull
	private DatabaseException databaseExceptionWithRawConnectionContext(@NonNull Exception cause) {
		requireNonNull(cause);
		return DatabaseException.wrapSafely(DatabaseException.messageSafely(cause, "Database operation failed"),
				cause, this.databaseDialect);
	}

	@NonNull
	private static StatementDiagnostic statementDiagnostic(@NonNull StatementContext<?> statementContext) {
		requireNonNull(statementContext);

		Statement statement = statementContext.getStatement();
		String parameters;
		Throwable parameterRenderingFailure = null;

		try {
			parameters = boundedDiagnosticParameters(statementContext.getRedactedParameters());
		} catch (Throwable t) {
			parameters = "<unavailable>";
			parameterRenderingFailure = t;
		}

		String diagnostic = format("statementId=%s, sql=%s, parameters=%s",
				statement.getId(), boundedSql(statement.getSql()), parameters);

		if (parameterRenderingFailure != null)
			diagnostic = format("%s, parameterRenderingFailure=%s", diagnostic,
					boundedDiagnosticParameter(parameterRenderingFailureDiagnostic(parameterRenderingFailure)));

		return new StatementDiagnostic(diagnostic, parameterRenderingFailure);
	}

	private record StatementDiagnostic(@NonNull String diagnostic,
																		 @Nullable Throwable parameterRenderingFailure) {}

	@NonNull
	private static String parameterRenderingFailureDiagnostic(@NonNull Throwable parameterRenderingFailure) {
		requireNonNull(parameterRenderingFailure);

		String message;

		try {
			message = parameterRenderingFailure.getMessage();
		} catch (Throwable ignored) {
			message = null;
		}

		if (message == null || message.trim().length() == 0)
			return parameterRenderingFailure.getClass().getName();

		return format("%s: %s", parameterRenderingFailure.getClass().getName(), message);
	}

	@Nullable
	static Long sumBatchUpdateCounts(@NonNull List<Long> updateCounts) {
		requireNonNull(updateCounts);

		long total = 0L;

		for (Long updateCount : updateCounts) {
			if (updateCount == null || updateCount < 0L)
				return null;

			try {
				total = Math.addExact(total, updateCount);
			} catch (ArithmeticException e) {
				return null;
			}
		}

		return total;
	}

	@NonNull
	private static String boundedDiagnosticMessage(@NonNull String message) {
		requireNonNull(message);

		String compactMessage = DIAGNOSTIC_WHITESPACE_PATTERN.matcher(message).replaceAll(" ").trim();

		if (compactMessage.length() <= MAX_DIAGNOSTIC_MESSAGE_LENGTH)
			return compactMessage;

		int prefixLength = Math.max(0, MAX_DIAGNOSTIC_MESSAGE_LENGTH - TRUNCATED_SUFFIX.length());
		return compactMessage.substring(0, prefixLength) + TRUNCATED_SUFFIX;
	}

	@NonNull
	private static String boundedSql(@NonNull String sql) {
		requireNonNull(sql);

		String compactSql = DIAGNOSTIC_WHITESPACE_PATTERN.matcher(sql).replaceAll(" ").trim();

		if (compactSql.length() <= MAX_DIAGNOSTIC_SQL_LENGTH)
			return compactSql;

		int prefixLength = Math.max(0, MAX_DIAGNOSTIC_SQL_LENGTH - TRUNCATED_SUFFIX.length());
		return compactSql.substring(0, prefixLength) + TRUNCATED_SUFFIX;
	}

	@NonNull
	private static String boundedDiagnosticParameters(@NonNull List<@Nullable Object> parameters) {
		requireNonNull(parameters);

		StringBuilder parametersBuilder = new StringBuilder("[");

		for (int i = 0; i < parameters.size(); ++i) {
			String separator = i == 0 ? "" : ", ";
			String renderedParameter = boundedDiagnosticParameter(parameters.get(i));
			int requiredLength = parametersBuilder.length() + separator.length() + renderedParameter.length() + 1;

			if (requiredLength > MAX_DIAGNOSTIC_PARAMETERS_LENGTH) {
				int availableLength = MAX_DIAGNOSTIC_PARAMETERS_LENGTH
						- parametersBuilder.length()
						- separator.length()
						- TRUNCATED_SUFFIX.length()
						- 1;

				parametersBuilder.append(separator);

				if (availableLength > 0)
					parametersBuilder.append(renderedParameter, 0, Math.min(availableLength, renderedParameter.length()));

				parametersBuilder.append(TRUNCATED_SUFFIX).append(']');
				if (parametersBuilder.length() > MAX_DIAGNOSTIC_PARAMETERS_LENGTH) {
					parametersBuilder.setLength(MAX_DIAGNOSTIC_PARAMETERS_LENGTH - 1);
					parametersBuilder.append(']');
				}
				return parametersBuilder.toString();
			}

			parametersBuilder.append(separator).append(renderedParameter);
		}

		parametersBuilder.append(']');
		return parametersBuilder.toString();
	}

	@NonNull
	private static String boundedDiagnosticParameter(@Nullable Object parameter) {
		String renderedParameter = String.valueOf(parameter);
		String compactParameter = DIAGNOSTIC_WHITESPACE_PATTERN.matcher(renderedParameter).replaceAll(" ").trim();

		if (compactParameter.length() <= MAX_DIAGNOSTIC_PARAMETER_LENGTH)
			return compactParameter;

		int prefixLength = Math.max(0, MAX_DIAGNOSTIC_PARAMETER_LENGTH - TRUNCATED_SUFFIX.length());
		return compactParameter.substring(0, prefixLength) + TRUNCATED_SUFFIX;
	}

	/**
	 * Performs an operation in the context of a pre-existing transaction.
	 * <p>
	 * No commit or rollback on the transaction will occur when {@code transactionalOperation} completes.
	 * <p>
	 * However, if an exception bubbles out of {@code transactionalOperation}, the transaction will be marked as rollback-only.
	 * <p>
	 * The transaction must have been created by this {@link Database}, or by another {@link Database} using the same
	 * {@link DataSource} instance.
	 * <p>
	 * If this thread is interrupted while waiting for another participant to release the transaction connection, Pyranid
	 * restores the interrupt flag and throws {@link DatabaseException}.
	 * <p>
	 * Failure-derived interruption from the callback is restored after removing this participation context only
	 * when no Pyranid transaction remains bound on the calling thread. Same-thread participation inside its
	 * owner does not newly publish that flag; already-pending flags are preserved. If a caller handles the
	 * failure inside the owner and intends cancellation, it must rethrow or restore the flag explicitly.
	 * Handled failures do not queue later interruption restoration; the owner is still marked rollback-only.
	 *
	 * @param transaction            the transaction in which to participate
	 * @param transactionalOperation the operation that should participate in the transaction
	 */
	public void participate(@NonNull Transaction transaction,
													@NonNull TransactionalOperation transactionalOperation) {
		requireNonNull(transaction);
		requireNonNull(transactionalOperation);

		participate(transaction, () -> {
			transactionalOperation.perform();
			return Optional.empty();
		});
	}

	/**
	 * Performs an operation in the context of a pre-existing transaction, optionally returning a value.
	 * <p>
	 * No commit or rollback on the transaction will occur when {@code transactionalOperation} completes.
	 * <p>
	 * However, if an exception bubbles out of {@code transactionalOperation}, the transaction will be marked as rollback-only.
	 * <p>
	 * The transaction must have been created by this {@link Database}, or by another {@link Database} using the same
	 * {@link DataSource} instance.
	 * <p>
	 * If this thread is interrupted while waiting for another participant to release the transaction connection, Pyranid
	 * restores the interrupt flag and throws {@link DatabaseException}.
	 * <p>
	 * Failure-derived interruption from the callback is restored after removing this participation context only
	 * when no Pyranid transaction remains bound on the calling thread. Same-thread participation inside its
	 * owner does not newly publish that flag; already-pending flags are preserved. If a caller handles the
	 * failure inside the owner and intends cancellation, it must rethrow or restore the flag explicitly.
	 * Handled failures do not queue later interruption restoration; the owner is still marked rollback-only.
	 *
	 * @param transaction            the transaction in which to participate
	 * @param transactionalOperation the operation that should participate in the transaction
	 * @param <T>                    the type to be returned
	 * @return the result of the transactional operation
	 */
	@NonNull
	public <T> Optional<T> participate(@NonNull Transaction transaction,
																		 @NonNull ReturningTransactionalOperation<? extends T> transactionalOperation) {
		return this.transactions.participate(transaction, transactionalOperation);
	}

	/**
	 * Creates a fluent builder for executing SQL.
	 * <p>
	 * Named parameters use the {@code :paramName} syntax and are bound via {@link Query#bind(String, Object)}.
	 * The configured dialect determines which names can be bound. See {@link Query} for native parameter rules.
	 * Pyranid ignores parameter-looking text inside SQL string literals, quoted identifiers, comments, PostgreSQL
	 * dollar-quoted strings, and SQL Server-style bracket-quoted identifiers. PostgreSQL JSONB/hstore {@code ?},
	 * {@code ?|}, and {@code ?&} operators are supported; when running against {@link DatabaseType#POSTGRESQL}, Pyranid
	 * emits pgjdbc's escaped {@code ??} form automatically. Unterminated quotes and comments fail fast.
	 * <p>
	 * Example:
	 * <pre>{@code
	 * Optional<Employee> employee = database.query("SELECT * FROM employee WHERE id = :id")
	 *   .bind("id", 42)
	 *   .fetchObject(Employee.class);
	 * }</pre>
	 *
	 * @param sql SQL containing {@code :paramName} placeholders
	 * @return a fluent builder for binding parameters and executing
	 * @since 4.0.0
	 */
	@NonNull
	public Query query(@NonNull String sql) {
		requireNonNull(sql);
		return new DefaultQuery(this, sql, this.sqlCompiler, this.statementExecutor);
	}

	/**
	 * Performs a portable connectivity check using JDBC {@link Connection#isValid(int)}.
	 * <p>
	 * This method borrows a fresh connection from this database's {@link DataSource}, calls
	 * {@link Connection#isValid(int)}, and closes the connection before returning. It does <strong>not</strong>
	 * participate in an active Pyranid transaction, if one exists.
	 * <p>
	 * JDBC accepts timeout values in whole seconds. Positive sub-second durations are rounded up to one second;
	 * {@link Duration#ZERO} passes a timeout of {@code 0} to the driver.
	 * <p>
	 * If the failure this method propagates carries evidence of thread interruption, Pyranid restores the interrupt
	 * flag before throwing, as long as no Pyranid transaction is open on the calling thread. Inside a transaction this
	 * method restores nothing, and nothing restores the flag for a failure the caller handles there. A caller that
	 * handles one of these failures inside a transaction and wants to act on the cancellation must call
	 * {@link Thread#interrupt()} itself.
	 *
	 * @param timeout maximum time to wait for driver validation
	 * @throws IllegalArgumentException if {@code timeout} is negative or too large for JDBC's integer-second timeout
	 * @throws DatabaseException if connection acquisition fails, validation throws, or the driver reports the
	 *                           connection is not valid
	 * @since 4.2.0
	 */
	public void performHealthCheck(@NonNull Duration timeout) {
		requireNonNull(timeout);
		int timeoutSeconds = healthCheckTimeoutSeconds(timeout);

		performRawConnectionOperation(connection -> {
			boolean valid;

			try {
				valid = connection.isValid(timeoutSeconds);
			} catch (SQLException e) {
				throw DatabaseException.wrapSafely("Unable to perform database health check", e,
						this.databaseDialect);
			}

			if (!valid)
				throw new DatabaseException("Database health check failed: connection is not valid");

			return Optional.empty();
		}, false);
	}

	static void restoreInterruptIfNeeded(@NonNull Throwable throwable) {
		requireNonNull(throwable);
		// Failure inspection is best effort; it must never prevent cleanup or replace the primary exception.
		if (ThrowableGraph.inspect(throwable, current -> current instanceof InterruptedException ? 1 : 0, 0) != 0)
			Thread.currentThread().interrupt();
	}

	static void lockInterruptibly(@NonNull ReentrantLock lock,
																				@NonNull String operation) {
		requireNonNull(lock);
		requireNonNull(operation);

		try {
			lock.lockInterruptibly();
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw new DatabaseException(format("Interrupted while waiting to %s", operation), e);
		}
	}

	@Nullable
	static Throwable closeStatementContextResources(@NonNull StatementContext<?> statementContext,
																													@Nullable Throwable cleanupFailure) {
		requireNonNull(statementContext);

		Queue<AutoCloseable> cleanupOperations = statementContext.getCleanupOperations();
		AutoCloseable cleanupOperation;

		while ((cleanupOperation = cleanupOperations.poll()) != null) {
			try {
				cleanupOperation.close();
			} catch (Throwable cleanupException) {
				cleanupFailure = appendCleanupFailure(cleanupFailure, cleanupException);
			}
		}

		return cleanupFailure;
	}

	/** Keeps the first failure while allowing cleanup to continue when a driver reuses an exception instance. */
	@NonNull
	static Throwable appendCleanupFailure(@Nullable Throwable existing, @NonNull Throwable additional) {
		requireNonNull(additional);
		if (existing == null)
			return additional;
		// Several cleanup steps can report one shared failure, such as a refusal the transaction reuses. Record it once.
		if (existing == additional) return existing;
		// Compare by identity: an application exception's equals can treat distinct failures as one, or throw.
		for (Throwable suppressed : existing.getSuppressed())
			if (suppressed == additional) return existing;
		existing.addSuppressed(additional);
		return existing;
	}

	@Nullable
	static Duration validateQueryTimeout(@Nullable Duration queryTimeout) {
		if (queryTimeout != null) {
			if (queryTimeout.isNegative())
				throw new IllegalArgumentException("queryTimeout must be >= 0");

			queryTimeoutSeconds(queryTimeout);
		}

		return queryTimeout;
	}

	@Nullable
	static Integer validateNonNegativeStatementSetting(@NonNull String name,
																														 @Nullable Integer value) {
		requireNonNull(name);

		if (value != null && value < 0)
			throw new IllegalArgumentException(format("%s must be >= 0", name));

		return value;
	}

	@Nullable
	static Integer validatePositiveQuerySetting(@NonNull String name,
																										 @Nullable Integer value) {
		requireNonNull(name);

		if (value != null && value <= 0)
			throw new IllegalArgumentException(format("%s must be > 0", name));

		return value;
	}

	private static int queryTimeoutSeconds(@NonNull Duration queryTimeout) {
		requireNonNull(queryTimeout);

		long seconds = queryTimeout.getSeconds();

		if (queryTimeout.getNano() > 0) {
			if (seconds == Long.MAX_VALUE)
				throw new IllegalArgumentException(format("queryTimeout must be <= %s seconds", Integer.MAX_VALUE));

			++seconds;
		}

		if (seconds > Integer.MAX_VALUE)
			throw new IllegalArgumentException(format("queryTimeout must be <= %s seconds", Integer.MAX_VALUE));

		return (int) seconds;
	}

	private static int healthCheckTimeoutSeconds(@NonNull Duration timeout) {
		requireNonNull(timeout);

		if (timeout.isNegative())
			throw new IllegalArgumentException("timeout must be >= 0");

		long seconds = timeout.getSeconds();

		if (timeout.getNano() > 0) {
			if (seconds == Long.MAX_VALUE)
				throw new IllegalArgumentException(format("timeout must be <= %s seconds", Integer.MAX_VALUE));

			++seconds;
		}

		if (seconds > Integer.MAX_VALUE)
			throw new IllegalArgumentException(format("timeout must be <= %s seconds", Integer.MAX_VALUE));

		return (int) seconds;
	}

	/**
	 * Exposes a temporary handle to JDBC {@link DatabaseMetaData}, which provides comprehensive vendor-specific information about this database as a whole.
	 * <p>
	 * This method acquires {@link DatabaseMetaData} on its own newly-borrowed connection, which it manages internally.
	 * <p>
	 * It does <strong>not</strong> participate in the active transaction, if one exists.
	 * <p>
	 * The reader receives guarded JDBC metadata. Its {@link DatabaseMetaData#getConnection()} returns a guarded
	 * view of the separate checkout. The metadata and its JDBC views expire when the reader returns. Use them only on the
	 * reader's thread, under the same rules as {@link #useRawConnection(RawConnectionOperation)}: another thread may
	 * only cancel a statement the reader creates, until the reader calls its {@code close()} or returns.
	 * <p>
	 * See <a href="https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/DatabaseMetaData.html">{@code DatabaseMetaData} Javadoc</a> for details.
	 * <p>
	 * If the failure this method propagates carries evidence of thread interruption, Pyranid restores the interrupt
	 * flag before throwing, as long as no Pyranid transaction is open on the calling thread. Inside a transaction this
	 * method restores nothing, and nothing restores the flag for a failure the caller handles there. A caller that
	 * handles one of these failures inside a transaction and wants to act on the cancellation must call
	 * {@link Thread#interrupt()} itself.
	 */
	public void readDatabaseMetaData(@NonNull DatabaseMetaDataReader databaseMetaDataReader) {
		requireNonNull(databaseMetaDataReader);

		useGuardedConnection(connection -> {
			databaseMetaDataReader.read(connection.getMetaData());
			return Optional.empty();
		}, false);
	}

	/**
	 * Performs raw JDBC work with a Pyranid-managed {@link Connection}.
	 * <p>
	 * If called inside a Pyranid transaction, this operation uses the transaction's connection and participates in that
	 * transaction. Otherwise, Pyranid borrows a connection for the duration of the callback and closes it afterwards.
	 * <p>
	 * The {@link Connection} passed to {@code rawConnectionOperation} is a guarded handle. Normal JDBC operations are
	 * delegated to the underlying driver connection, but lifecycle, transaction-management, and connection-wide state
	 * methods such as
	 * {@link Connection#close()}, {@link Connection#commit()}, {@link Connection#rollback()},
	 * {@link Connection#setAutoCommit(boolean)}, {@link Connection#setCatalog(String)}, {@link Connection#setSchema(String)}, and
	 * {@link Connection#setNetworkTimeout(java.util.concurrent.Executor, int)} throw {@link IllegalStateException}. Use
	 * Pyranid transaction APIs instead.
	 * For vendor interfaces, request the driver's connection type with {@link #useRawConnection(Class, RawConnectionOperation)}.
	 * JDBC objects created from this handle are also guarded. {@link java.sql.Statement#getConnection()} and
	 * {@link java.sql.DatabaseMetaData#getConnection()} return the Pyranid-managed handle, and
	 * {@link ResultSet#getStatement()} returns a guarded statement. Guarded statements, resultsets, and metadata refuse
	 * driver-specific {@code unwrap(...)} calls that could expose the driver's underlying connection.
	 * <p>
	 * The connection handle is valid only for the duration of the callback. Do not close it, retain it, or use it after this
	 * method returns.
	 * <p>
	 * Use the handle and the JDBC objects obtained from it only on the thread that runs the callback. Calls from other
	 * threads throw {@link IllegalStateException}, with one exception: another thread, such as a watchdog, may call
	 * {@link java.sql.Statement#cancel()} on a statement created from this handle until the callback calls that
	 * statement's {@code close()} or returns. After either event, {@code cancel()} throws
	 * {@link java.sql.SQLException} with the message "Statement is closed" and no SQLState. A statement the
	 * driver closes by itself, for example one marked {@link java.sql.Statement#closeOnCompletion()} whose result set the
	 * callback closed, stays cancellable until then, and such a cancel still reaches the driver, which may have reused the
	 * statement for other work. Call {@code close()} on it first. While a cancel is in progress, the callback's
	 * {@code close()} of any statement created from this handle, and its return, wait for the driver to finish it, however
	 * long the driver takes. So no cancel reaches the driver after the callback has closed that statement or returned.
	 * If the driver's {@code close()} throws, a later {@code close()} on the same view reports the earlier failure.
	 * The driver may already have recycled the statement by then.
	 * <p>
	 * What a cancel stops is up to the driver. SQLite's driver interrupts whatever the connection is running, and the
	 * interrupt stays pending while any statement on the connection is active, such as one the callback left open or a
	 * Pyranid stream open in the same transaction. That work then fails with {@code SQLITE_INTERRUPT}. MySQL and MariaDB
	 * drivers can send {@code KILL QUERY}, which stops whatever the session is running when it arrives.
	 * <p>
	 * For other JDBC work across threads, request a driver-specific connection type with
	 * {@link #useRawConnection(Class, RawConnectionOperation)}. Pyranid does not wait for other threads that use that
	 * handle.
	 * <p>
	 * If the failure this method propagates carries evidence of thread interruption, Pyranid restores the interrupt
	 * flag before throwing, as long as no Pyranid transaction is open on the calling thread. Inside a transaction this
	 * method restores nothing, and nothing restores the flag for a failure the caller handles there. A caller that
	 * handles one of these failures inside a transaction and wants to act on the cancellation must call
	 * {@link Thread#interrupt()} itself.
	 *
	 * @param rawConnectionOperation the raw JDBC operation to perform
	 * @param <T>                    the type to be returned
	 * @return the operation result
	 * @throws DatabaseException if connection acquisition, callback execution, or cleanup fails
	 * @since 4.2.0
	 */
	@NonNull
	public <T> Optional<T> useRawConnection(@NonNull RawConnectionOperation<Connection, ? extends T> rawConnectionOperation) {
		requireNonNull(rawConnectionOperation);

		return useGuardedConnection(rawConnectionOperation, true);
	}

	private <T> Optional<T> useGuardedConnection(RawConnectionOperation<Connection, ? extends T> operation, boolean participate) {
		return performRawConnectionOperation(connection -> {
			Transaction sqliteTransaction = participate
					? currentTransaction().filter(owner -> owner.getDatabaseType() == DatabaseType.SQLITE).orElse(null) : null;
			PyranidRawConnection rawConnection = new PyranidRawConnection(connection, sqliteTransaction, null, true);

			try {
				return TransactionCoordinator.callbackResult(operation.perform(rawConnection));
			} finally {
				rawConnection.release();
			}
		}, participate);
	}

	/**
	 * Performs raw JDBC work with a Pyranid-managed connection of the requested type.
	 * <p>
	 * If called inside a Pyranid transaction, this operation uses the transaction's connection. Standard JDBC work
	 * participates in that transaction; driver-extension APIs may impose additional transaction-start or lifecycle rules.
	 * Otherwise, Pyranid borrows a connection for the duration of the callback and closes it afterwards.
	 * <p>
	 * Requesting {@code Connection.class} supplies the same guarded, callback-scoped JDBC handle as
	 * {@link #useRawConnection(RawConnectionOperation)}, with the same thread rules.
	 * <p>
	 * Requesting a driver-specific {@link Connection} subtype supplies an <strong>unguarded</strong> handle.
	 * Pyranid passes the managed connection directly if it implements the requested type, or obtains that type
	 * through {@link Connection#unwrap(Class)}. Failure to obtain the requested type results in a {@link DatabaseException}.
	 * Leave {@link Connection#close()}, {@link Connection#commit()}, {@link Connection#rollback()},
	 * {@link Connection#setAutoCommit(boolean)} and connection-wide settings under Pyranid's control. With SQLite, propagate a
	 * failure that may have ended the transaction immediately. A later write through the unguarded handle can
	 * autocommit inside the callback, leaving the outcome {@link TransactionResult#IN_DOUBT}. A commit through the handle,
	 * by these methods or by SQL text such as {@code COMMIT}, ends the managed SQLite transaction. Pyranid's listener sees
	 * it, so Pyranid refuses further managed work and its own commit, and reports {@link TransactionResult#IN_DOUBT}.
	 * Without that listener, for example behind a wrapper that does not unwrap to Xerial's connection, Pyranid cannot see
	 * such a commit, so a SQLite transaction whose callback received this handle reports {@link TransactionResult#IN_DOUBT}
	 * even after a successful rollback. A refused unwrap hands out no handle and does not count.
	 * <p>
	 * The connection and every object obtained from it are valid only for the duration of the callback. Statements, result
	 * sets, appenders, readers, and other derived resources must be closed before this method returns. Retaining or using any
	 * of these objects after the callback returns has undefined behavior. Pyranid does not confine a driver-specific handle
	 * to the callback's thread, and it does not wait for other threads that use it. Finish every such call, including
	 * {@link java.sql.Statement#cancel()}, before the callback returns. A late cancel can interrupt later work on the same
	 * connection, such as the transaction's next statement or, with a pool, another caller's statement.
	 * <p>
	 * If the failure this method propagates carries evidence of thread interruption, Pyranid restores the interrupt
	 * flag before throwing, as long as no Pyranid transaction is open on the calling thread. Inside a transaction this
	 * method restores nothing, and nothing restores the flag for a failure the caller handles there. A caller that
	 * handles one of these failures inside a transaction and wants to act on the cancellation must call
	 * {@link Thread#interrupt()} itself.
	 *
	 * @param connectionType         {@code Connection.class} for guarded JDBC access, or a driver-specific connection subtype
	 * @param rawConnectionOperation the raw JDBC operation to perform
	 * @param <C>                    the requested connection type
	 * @param <T>                    the type to be returned
	 * @return the operation result
	 * @throws DatabaseException if connection acquisition, unwrapping, callback execution, or cleanup fails
	 * @throws IllegalArgumentException if the supplied class token is not a JDBC connection type
	 * @since 4.7.0
	 */
	@NonNull
	public <C extends Connection, T> Optional<T> useRawConnection(@NonNull Class<C> connectionType,
																											@NonNull RawConnectionOperation<? super C, ? extends T> rawConnectionOperation) {
		requireNonNull(connectionType);
		requireNonNull(rawConnectionOperation);

		if (connectionType == Connection.class)
			return useRawConnection(guarded -> rawConnectionOperation.perform(connectionType.cast(guarded)));
		if (!Connection.class.isAssignableFrom(connectionType))
			throw new IllegalArgumentException("The requested driver type must extend java.sql.Connection");

		return performRawConnectionOperation(connection -> {
			C rawConnection = connectionType.isInstance(connection)
					? connectionType.cast(connection)
					: connection.unwrap(connectionType);
			if (rawConnection == null)
				throw new SQLException(format("Connection.unwrap(%s) returned null", connectionType.getName()));

			// A refused unwrap hands out nothing, so only a handle the callback receives counts as unguarded JDBC.
			Transaction owner = currentTransaction().filter(transaction -> transaction.getDatabaseType() == DatabaseType.SQLITE).orElse(null);
			if (owner != null) owner.beginUnguardedJdbc();
			try {
				return TransactionCoordinator.callbackResult(rawConnectionOperation.perform(rawConnection));
			} finally {
				if (owner != null) owner.finishedUnguardedJdbc();
			}
		}, true);
	}

	/**
	 * Performs an operation with one callback-scoped database-notification listener session.
	 * <p>
	 * This method is synchronous and blocking. It acquires at most one listener connection from this
	 * {@code Database}'s configured {@link DataSource}, registers every requested channel, invokes {@code operation}
	 * at most once, expires the supplied {@link NotificationSession}, and completes cleanup before returning or
	 * throwing. It never reconnects.
	 * <p>
	 * The configured source must preserve one physical backend session for the entire checkout. For PostgreSQL,
	 * direct connections and session pooling are suitable. Using PgBouncer transaction or statement pooling as the
	 * listener source is unsupported: registration can appear to succeed before backend-session affinity is lost and
	 * notification delivery silently stops. Pyranid does not inspect or validate proxy topology. Applications whose
	 * ordinary source cannot provide the required affinity should construct a separate {@code Database} over a suitable
	 * listener source and invoke this method on that instance.
	 * <p>
	 * Notifications are lossy hints. Durable applications should normally reconcile authoritative state as the first
	 * callback action. The operation may use ordinary database methods, but those methods acquire or select their
	 * connection normally and never reuse the listener connection. Pyranid transaction entry is interrupt-sensitive;
	 * when a receive returns a batch with a racing interrupt, temporarily clear and remember the flag during bounded
	 * reconciliation and restore it afterward as described by {@link NotificationSession#awaitNotifications(Duration)}.
	 * <p>
	 * A terminal receive failure is retained by the session and rethrown after cleanup even if {@code operation} catches
	 * it and returns. A retained transport {@link Error} propagates as that exact, unwrapped instance. If the callback
	 * instead throws a distinct {@code Error}, that callback error remains primary and the retained transport failure is
	 * suppressed beneath it.
	 *
	 * @param channels  fixed, nonempty set of nonblank channels to register
	 * @param operation operation to invoke after every channel has been registered
	 * @throws NullPointerException if {@code channels}, a channel, or {@code operation} is null
	 * @throws IllegalArgumentException if the set is empty or a channel violates common or backend-specific limits
	 * @throws IllegalStateException if any Pyranid transaction is active on the calling thread
	 * @throws InterruptedException if cooperative interruption wins after any required cleanup
	 * @throws UnsupportedOperationException if notification listening is unavailable through the database dialect or
	 * runtime driver, or is unsupported or disabled for the current server version or configuration
	 * @throws DatabaseException if connection acquisition, setup, receive, callback execution, or cleanup fails
	 * @since 4.6.0
	 */
	public void withNotificationSession(@NonNull Set<@NonNull String> channels,
																			@NonNull NotificationSessionOperation operation)
			throws InterruptedException {
		NotificationSessionRunner.run(this, channels, operation);
	}

	/**
	 * Performs an operation with one callback-scoped database-notification listener session for a single channel.
	 * <p>
	 * This is the single-channel convenience form of
	 * {@link #withNotificationSession(Set, NotificationSessionOperation)}. The listener connection comes from this
	 * {@code Database}'s configured {@link DataSource}, which must preserve physical backend-session affinity for the
	 * entire checkout. For PostgreSQL, using PgBouncer transaction or statement pooling as the listener source is
	 * unsupported: registration can appear to succeed before affinity is lost and delivery silently stops. Pyranid does
	 * not inspect or validate proxy topology.
	 * <p>
	 * A terminal receive failure is retained and rethrown after cleanup even if {@code operation} catches it and returns.
	 * A retained transport {@link Error} propagates as the exact, unwrapped instance unless a distinct callback
	 * {@code Error} takes precedence as described by the set-based overload.
	 *
	 * @param channel   nonblank channel to register
	 * @param operation operation to invoke after the channel has been registered
	 * @throws NullPointerException if {@code channel} or {@code operation} is null
	 * @throws IllegalArgumentException if the channel violates common or backend-specific limits
	 * @throws IllegalStateException if any Pyranid transaction is active on the calling thread
	 * @throws InterruptedException if cooperative interruption wins after any required cleanup
	 * @throws UnsupportedOperationException if notification listening is unavailable through the database dialect or
	 * runtime driver, or is unsupported or disabled for the current server version or configuration
	 * @throws DatabaseException if connection acquisition, setup, receive, callback execution, or cleanup fails
	 * @since 4.6.0
	 */
	public void withNotificationSession(@NonNull String channel,
																			@NonNull NotificationSessionOperation operation)
			throws InterruptedException {
		requireNonNull(channel);
		requireNonNull(operation);
		withNotificationSession(Set.of(channel), operation);
	}

	/**
	 * Sends a transient database notification without specifying a payload.
	 * <p>
	 * Sending follows ordinary Pyranid statement and transaction selection. On PostgreSQL, a send inside a Pyranid
	 * transaction becomes visible only if that transaction commits. Payload representation is database-specific;
	 * PostgreSQL converts the resulting null payload to the empty string.
	 *
	 * @param channel nonblank notification channel
	 * @throws NullPointerException if {@code channel} is null
	 * @throws IllegalArgumentException if the channel violates common or backend-specific limits
	 * @throws UnsupportedOperationException if notification sending is unavailable through the database dialect, or is
	 * unsupported or disabled for the current server version or configuration
	 * @throws DatabaseException if the send fails
	 * @since 4.6.0
	 */
	public void sendNotification(@NonNull String channel) {
		sendNotification(channel, null);
	}

	/**
	 * Sends a transient database notification.
	 * <p>
	 * Sending follows ordinary Pyranid statement and transaction selection, including connection ownership,
	 * parameter binding and redaction, statement logging, timeout configuration, and metrics. Payload nullability
	 * and null/empty-string handling are database-specific; Pyranid performs no generic normalization.
	 * <p>
	 * On PostgreSQL this executes bound {@code pg_catalog.pg_notify(?, ?)} SQL. PostgreSQL converts a null payload to the empty
	 * string. Delivery occurs only after commit and is discarded by rollback; notification delivery itself remains
	 * non-durable and may be coalesced.
	 *
	 * @param channel nonblank notification channel
	 * @param payload notification payload, possibly null or empty
	 * @throws NullPointerException if {@code channel} is null
	 * @throws IllegalArgumentException if the channel or payload violates common or backend-specific limits
	 * @throws UnsupportedOperationException if notification sending is unavailable through the database dialect, or is
	 * unsupported or disabled for the current server version or configuration
	 * @throws DatabaseException if the send fails
	 * @since 4.6.0
	 */
	public void sendNotification(@NonNull String channel,
												 @Nullable String payload) {
		Notification.validateChannel(channel);
		DatabaseNotificationSupport notificationSupport = getDatabaseDialect().notificationSupport();

		notificationSupport.validateChannel(channel);
		notificationSupport.validatePayload(payload);

		if (!notificationSupport.isSendSupported())
			throw new UnsupportedOperationException(format(
					"Database type %s does not support notification sends", getDatabaseType()));

		Statement statement = Statement.of(generateId(), notificationSupport.sendStatementSql());
		StatementContext<Void> statementContext = StatementContext.<Void>with(statement, this)
				.parameters(channel, payload)
				.build();

		PreparedStatementCustomizer defaultPreparedStatementCustomizer = hasDefaultPreparedStatementSettings()
				? (context, preparedStatement) -> applyDefaultPreparedStatementSettings(preparedStatement)
				: null;

		// Scoped deliberately to PreparedStatement.execute(). Connection acquisition, result draining and
		// JDBC cleanup can all raise these same SQLStates for unrelated reasons.
		AtomicReference<SQLException> sendStatementFailure = new AtomicReference<>();

		try {
			this.statementExecutor.performDatabaseOperation(statementContext, Arrays.asList(channel, payload),
					defaultPreparedStatementCustomizer, (preparedStatement, timing) -> {
				long startTime = nanoTime();

				boolean resultAvailable;

				try {
					resultAvailable = preparedStatement.execute();
				} catch (SQLException e) {
					if (isNotificationStatementUnsupported(e))
						sendStatementFailure.set(e);

					throw e;
				}

				drainStatementResults(preparedStatement, resultAvailable);

				return new StatementExecutor.DatabaseOperationResult(
						Duration.ofNanos(nanoTime() - startTime), null, StatementResult.empty());
			});
		} catch (DatabaseException e) {
			// The send statement is Pyranid's own, so the server rejecting it as unsupported syntax or an
			// unavailable function is a server-capability issue rather than malformed caller SQL.
			if (sendStatementFailure.get() != null)
				throw new UnsupportedOperationException(
						notificationServerCapabilityUnavailableMessage(getDatabaseType()), e);

			throw e;
		}
	}

	/**
	 * Reports whether the configured database dialect and currently loadable runtime adapter expose the APIs required
	 * to attempt a notification-listening session.
	 * <p>
	 * This method uses the configured database type without acquiring a connection or inspecting JDBC metadata.
	 * It does not verify whether notifications are enabled or supported by the current server version or configuration,
	 * acquire a listener session, inspect pool or proxy mode,
	 * prove backend-session affinity, unwrap a physical listener connection, or emit notification-session lifecycle
	 * metrics.
	 *
	 * @return true if notification listening can be attempted with the current dialect and runtime
	 * @since 4.6.0
	 */
	@NonNull
	public Boolean isNotificationListeningSupported() {
		return getDatabaseDialect().notificationSupport().isReceiveRuntimeAvailable();
	}

	static void drainStatementResults(@NonNull PreparedStatement preparedStatement,
			boolean resultAvailable) throws SQLException {
		requireNonNull(preparedStatement);

		for (;;) {
			if (resultAvailable) {
				ResultSet resultSet = preparedStatement.getResultSet();
				Throwable resultSetFailure = null;
				try {
					if (resultSet != null) {
						while (resultSet.next()) {
							// Drain every row before advancing to a possible subsequent result.
						}
					}
				} catch (SQLException | RuntimeException | Error failure) {
					resultSetFailure = failure;
					throw failure;
				} finally {
					JdbcResources.close(resultSet, resultSetFailure);
				}
			} else if (preparedStatement.getUpdateCount() == -1) {
				break;
			}

			resultAvailable = preparedStatement.getMoreResults(java.sql.Statement.CLOSE_CURRENT_RESULT);
		}
	}

	static boolean isNotificationStatementUnsupported(@Nullable Throwable throwable) {
		return NotificationSessionRunner.isNotificationStatementUnsupported(throwable);
	}

	@NonNull
	private String notificationServerCapabilityUnavailableMessage(@NonNull DatabaseType databaseType) {
		return NotificationSessionRunner.notificationServerCapabilityUnavailableMessage(databaseType);
	}

	boolean hasDefaultPreparedStatementSettings() {
		return this.queryTimeout != null || this.fetchSize != null || this.maxRows != null;
	}

	void applyDefaultPreparedStatementSettings(@NonNull PreparedStatement preparedStatement) throws SQLException {
		requireNonNull(preparedStatement);
		applyPreparedStatementSettings(preparedStatement, this.queryTimeout, this.fetchSize, this.maxRows);
	}

	static void applyPreparedStatementSettings(@NonNull PreparedStatement preparedStatement,
																										 @Nullable Duration queryTimeout,
																										 @Nullable Integer fetchSize,
																										 @Nullable Integer maxRows) throws SQLException {
		requireNonNull(preparedStatement);

		if (queryTimeout != null)
			preparedStatement.setQueryTimeout(queryTimeoutSeconds(queryTimeout));

		if (fetchSize != null)
			preparedStatement.setFetchSize(fetchSize);

		if (maxRows != null)
			preparedStatement.setMaxRows(maxRows);
	}

	@FunctionalInterface
	interface InternalRawConnectionOperation<R> {
		@NonNull
		Optional<R> perform(@NonNull Connection connection) throws Exception;
	}

	/**
	 * Gets the database type configured when this database was built.
	 *
	 * @return the configured database type
	 * @since 3.0.0
	 */
	@NonNull
	public DatabaseType getDatabaseType() {
		return this.databaseType;
	}

	@NonNull
	DatabaseDialect getDatabaseDialect() {
		return this.databaseDialect;
	}

	/**
	 * @since 3.0.0
	 */
	@NonNull
	public ZoneId getTimeZone() {
		return this.timeZone;
	}

	/**
	 * How should Pyranid bind {@link java.time.Instant} and {@link java.time.OffsetDateTime} parameters when JDBC
	 * parameter metadata cannot identify whether the target is {@code TIMESTAMP} or {@code TIMESTAMP WITH TIME ZONE}?
	 *
	 * @return behavior to use when timestamp target metadata is unavailable or non-identifying
	 * @since 4.2.0
	 */
	@NonNull
	public AmbiguousTimestampBindingStrategy getAmbiguousTimestampBindingStrategy() {
		return this.ambiguousTimestampBindingStrategy;
	}

	/**
	 * Gets the configured redactor used for non-secure parameters in diagnostics.
	 *
	 * @return the configured parameter redactor
	 * @since 4.4.0
	 */
	@NonNull
	public ParameterRedactor getParameterRedactor() {
		return this.parameterRedactor;
	}

	/**
	 * Useful for single-shot "utility" calls that operate outside of normal query operations, e.g. pulling DB metadata.
	 * <p>
	 * Example: {@link #readDatabaseMetaData(DatabaseMetaDataReader)}.
	 */
	@NonNull
	<R> Optional<R> performRawConnectionOperation(@NonNull InternalRawConnectionOperation<R> rawConnectionOperation,
																													@NonNull Boolean shouldParticipateInExistingTransactionIfPossible) {
		requireNonNull(rawConnectionOperation);
		requireNonNull(shouldParticipateInExistingTransactionIfPossible);

		if (shouldParticipateInExistingTransactionIfPossible) {
			Optional<Transaction> transaction = currentTransactionForDatabaseOperation();
			ReentrantLock connectionLock = transaction.isPresent() ? transaction.get().getConnectionLock() : null;
			// Try to participate in txn if it's available
			Connection connection = null;
			Throwable thrown = null;
			boolean connectionLockAcquired = false;

			try {
				if (connectionLock != null) {
					lockInterruptibly(connectionLock, "use the transaction connection for a raw connection operation");
					connectionLockAcquired = true;
				}

				if (transaction.isPresent()) {
					connection = transaction.get().getConnection();
				} else {
					try {
						connection = getDataSource().getConnection();
					} catch (SQLException e) {
						throw DatabaseException.wrapSafely("Unable to acquire database connection", e,
								this.databaseDialect);
					}
				}

				if (transaction.isPresent()) transaction.get().requireCompletionValidation();
				return rawConnectionOperation.perform(connection);
			} catch (DatabaseException e) {
				thrown = e;
				if (connection != null && transaction.isPresent()) transaction.get().recordSuspectFailure(e);
				throw e;
			} catch (Error e) {
				thrown = e;
				if (connection != null && transaction.isPresent()) transaction.get().recordSuspectFailure(e);
				throw e;
			} catch (Exception e) {
				boolean beforeContinuityLoss = connection != null && transaction.isPresent() && transaction.get().beforeSqliteFailureDiagnostics();
				DatabaseException wrapped = databaseExceptionWithRawConnectionContext(e);
				if (beforeContinuityLoss) transaction.get().recordSqliteReportedFailure(wrapped);
				thrown = wrapped;
				if (connection != null && transaction.isPresent()) transaction.get().recordSuspectFailure(wrapped);
				throw wrapped;
			} finally {
				Throwable cleanupFailure = null;

				try {
					// If this was a single-shot operation (not in a transaction), close the connection
					if (connection != null && !transaction.isPresent()) {
						try {
							closeConnection(connection, this.databaseDialect);
						} catch (Throwable cleanupException) {
							cleanupFailure = cleanupException;
						}
					}
				} finally {
					if (connectionLockAcquired)
						connectionLock.unlock();

					Throwable exitThrown = thrown;

					if (cleanupFailure != null) {
						if (thrown != null) {
							appendCleanupFailure(thrown, cleanupFailure);
						} else {
							exitThrown = cleanupFailure instanceof RuntimeException || cleanupFailure instanceof Error
									? cleanupFailure : new RuntimeException(cleanupFailure);
						}
					}

					// Closing the borrowed connection can introduce interruption after the operation's catch block, and a
					// cleanup failure can replace the primary failure outright. Restore from the failure that actually exits,
					// and only outside a transaction: publishing the interrupt here would abort an ambient transaction's next
					// statement on this thread, on a failure the caller handles.
					if (exitThrown != null && transaction.isEmpty())
						restoreInterruptIfNeeded(exitThrown);

					if (thrown == null && exitThrown != null) {
						if (exitThrown instanceof Error error)
							throw error;

						throw (RuntimeException) exitThrown;
					}
				}
			}
		} else {
			boolean acquiredConnection = false;
			Connection connection = null;
			Throwable thrown = null;

			// Always get a fresh connection no matter what and close it afterwards
			try {
				connection = getDataSource().getConnection();
				acquiredConnection = true;
				return rawConnectionOperation.perform(connection);
			} catch (DatabaseException e) {
				thrown = e;
				throw e;
			} catch (Error e) {
				thrown = e;
				throw e;
			} catch (Exception e) {
				DatabaseException wrapped = acquiredConnection
						? databaseExceptionWithRawConnectionContext(e)
						: DatabaseException.wrapSafely("Unable to acquire database connection", e,
								this.databaseDialect);
				thrown = wrapped;
				throw wrapped;
			} finally {
				Throwable exitThrown = thrown;

				if (connection != null) {
					try {
						closeConnection(connection, this.databaseDialect);
					} catch (Throwable cleanupException) {
						if (thrown != null) {
							appendCleanupFailure(thrown, cleanupException);
						} else {
							exitThrown = cleanupException instanceof RuntimeException || cleanupException instanceof Error
									? cleanupException : new RuntimeException(cleanupException);
						}
					}
				}

				// Closing the borrowed connection can introduce interruption after the operation's catch block, and a
				// cleanup failure can replace the primary failure outright. Restore from the failure that actually exits,
				// and only outside a transaction: this branch never participates, but an ambient transaction on this thread
				// must not have its next statement aborted here.
				if (exitThrown != null && !hasAmbientTransaction())
					restoreInterruptIfNeeded(exitThrown);

				if (thrown == null && exitThrown != null) {
					if (exitThrown instanceof Error error)
						throw error;

					throw (RuntimeException) exitThrown;
				}
			}
		}
	}

	@NonNull
	DataSource getDataSource() {
		return this.dataSource;
	}

	@NonNull
	InstanceProvider getInstanceProvider() {
		return this.instanceProvider;
	}

	@NonNull
	ResultSetMapper getResultSetMapper() {
		return this.resultSetMapper;
	}

	@NonNull
	public MetricsCollector getMetricsCollector() {
		return getMetricsCollectorDispatcher().getMetricsCollector();
	}

	@NonNull
	MetricsCollectorDispatcher getMetricsCollectorDispatcher() {
		return this.metricsCollectorDispatcher;
	}

	@NonNull
	Object generateId() {
		// "Unique" keys
		return this.defaultIdGenerator.incrementAndGet();
	}

	/**
	 * Builder used to construct instances of {@link Database}.
	 * <p>
	 * This class is intended for use by a single thread.
	 *
	 * @author <a href="https://www.revetkn.com">Mark Allen</a>
	 * @since 1.0.0
	 */
	@NotThreadSafe
	public static class Builder {
		@NonNull
		private final DataSource dataSource;
		@NonNull
		private final DatabaseType databaseType;
		@Nullable
		private ZoneId timeZone;
		@Nullable
		private AmbiguousTimestampBindingStrategy ambiguousTimestampBindingStrategy;
		@Nullable
		private InstanceProvider instanceProvider;
		@Nullable
		private PreparedStatementBinder preparedStatementBinder;
		@Nullable
		private ResultSetMapper resultSetMapper;
		@Nullable
		private StatementLogger statementLogger;
		@Nullable
		private ParameterRedactor parameterRedactor;
		@Nullable
		private MetricsCollector metricsCollector;
		@Nullable
		private Duration queryTimeout;
		@Nullable
		private Integer fetchSize;
		@Nullable
		private Integer maxRows;
		@Nullable
		private Integer parsedSqlCacheCapacity;

		private Builder(@NonNull DataSource dataSource, @NonNull DatabaseType databaseType) {
			this.dataSource = requireNonNull(dataSource);
			this.databaseType = requireNonNull(databaseType);
			this.metricsCollector = null;
			this.queryTimeout = null;
			this.fetchSize = null;
			this.maxRows = null;
			this.parsedSqlCacheCapacity = null;
		}

		/**
		 * Configures the database time zone Pyranid should use when converting zone-less temporal values.
		 * <p>
		 * This value is used when mapping {@code TIMESTAMP} values to instant-based Java types, and when binding
		 * {@link java.time.Instant} or {@link java.time.OffsetDateTime} parameters to known {@code TIMESTAMP}
		 * targets. It also applies to ambiguous timestamp bindings if
		 * {@link #ambiguousTimestampBindingStrategy(AmbiguousTimestampBindingStrategy)} is configured with
		 * {@link AmbiguousTimestampBindingStrategy#TIMESTAMP_WITHOUT_TIME_ZONE}.
		 * MySQL/MariaDB ambiguous instant-bearing parameters also use this zone. Local dates and date-times bound to
		 * known zoned timestamps are interpreted in this zone, as are zone-less results mapped to {@link java.sql.Timestamp}.
		 * <p>
		 * If {@code null}, Pyranid uses {@link ZoneId#systemDefault()}.
		 *
		 * @param timeZone database time zone to use, or {@code null} for the JVM default zone
		 * @return this {@code Builder}, for chaining
		 * @since 3.0.0
		 */
		@NonNull
		public Builder timeZone(@Nullable ZoneId timeZone) {
			this.timeZone = timeZone;
			return this;
		}

		/**
		 * Configures how Pyranid binds {@link java.time.Instant} and {@link java.time.OffsetDateTime} parameters
		 * when JDBC parameter metadata cannot identify whether the target is {@code TIMESTAMP} or
		 * {@code TIMESTAMP WITH TIME ZONE}.
		 * <p>
		 * The default, {@link AmbiguousTimestampBindingStrategy#TIMESTAMP_WITH_TIME_ZONE}, is appropriate for
		 * timestamp-with-time-zone targets. Use
		 * {@link AmbiguousTimestampBindingStrategy#TIMESTAMP_WITHOUT_TIME_ZONE} for drivers or proxies that
		 * cannot provide identifying parameter metadata when your target columns are zone-less {@code TIMESTAMP}
		 * values that should be interpreted in {@link #timeZone(ZoneId)}.
		 * Non-timestamp metadata such as {@code VARCHAR} or {@code DATE} is also ambiguous for these values.
		 * MySQL and MariaDB prefer local timestamps in the configured zone regardless of this preference when the
		 * metadata does not positively identify a zoned timestamp. SQLite's zoned/ambiguous path uses canonical UTC text.
		 * Oracle's recognized internal metadata-parser failure refuses temporal binding when it removes identifying
		 * target metadata; this preference does not bypass that check. Use a target-family SQL cast or custom binder.
		 *
		 * @param ambiguousTimestampBindingStrategy strategy to use, or {@code null} for the default
		 * @return this {@code Builder}, for chaining
		 * @since 4.2.0
		 */
		@NonNull
		public Builder ambiguousTimestampBindingStrategy(@Nullable AmbiguousTimestampBindingStrategy ambiguousTimestampBindingStrategy) {
			this.ambiguousTimestampBindingStrategy = ambiguousTimestampBindingStrategy;
			return this;
		}

		@NonNull
		public Builder instanceProvider(@Nullable InstanceProvider instanceProvider) {
			this.instanceProvider = instanceProvider;
			return this;
		}

		@NonNull
		public Builder preparedStatementBinder(@Nullable PreparedStatementBinder preparedStatementBinder) {
			this.preparedStatementBinder = preparedStatementBinder;
			return this;
		}

		@NonNull
		public Builder resultSetMapper(@Nullable ResultSetMapper resultSetMapper) {
			this.resultSetMapper = resultSetMapper;
			return this;
		}

		/**
		 * Configures the statement logger for the {@link Database} being built.
		 * <p>
		 * {@link StatementLogger} failures are fail-fast: a logger exception can make a successful statement operation throw,
		 * and inside a Pyranid transaction it participates in normal rollback handling. If the database statement itself failed,
		 * logger failures are suppressed onto the primary statement failure.
		 *
		 * @param statementLogger statement logger to use, or {@code null} for a no-op logger
		 * @return this {@code Builder}, for chaining
		 */
		@NonNull
		public Builder statementLogger(@Nullable StatementLogger statementLogger) {
			this.statementLogger = statementLogger;
			return this;
		}

		/**
		 * Configures the redactor used for non-secure parameters in diagnostics.
		 * <p>
		 * {@link SecureParameter} values always render via {@link SecureParameter#getMask()} and are never passed to this
		 * redactor. Batch executions render a bounded batch summary instead of invoking the redactor for each batch value.
		 * Specify {@code null} or omit this setter to render non-secure, non-batch values verbatim.
		 *
		 * @param parameterRedactor parameter redactor to use, or {@code null} for the default
		 * @return this {@code Builder}, for chaining
		 * @since 4.4.0
		 */
		@NonNull
		public Builder parameterRedactor(@Nullable ParameterRedactor parameterRedactor) {
			this.parameterRedactor = parameterRedactor;
			return this;
		}

		/**
		 * Configures the metrics collector for the {@link Database} being built.
		 * <p>
		 * Like all {@code Database} configuration, this value is fixed at {@link #build()} time. Specify {@code null}
		 * or omit this setter to disable metrics collection.
		 *
		 * @param metricsCollector metrics collector to use, or {@code null} to disable
		 * @return this {@code Builder}, for chaining
		 * @since 4.2.0
		 */
		@NonNull
		public Builder metricsCollector(@Nullable MetricsCollector metricsCollector) {
			this.metricsCollector = metricsCollector;
			return this;
		}

		/**
		 * Configures a database-wide JDBC query timeout default.
		 * <p>
		 * This maps to {@link java.sql.Statement#setQueryTimeout(int)}. {@code null} leaves the timeout unset.
		 * {@link Duration#ZERO} disables the JDBC timeout. Positive sub-second durations are rounded up to one second
		 * because JDBC accepts whole seconds. Per-query {@link Query#queryTimeout(Duration)} settings override this value,
		 * and {@link Query#customize(PreparedStatementCustomizer)} can override both settings before parameter binding.
		 *
		 * @param queryTimeout timeout to apply by default, or {@code null} to leave unset
		 * @return this {@code Builder}, for chaining
		 * @since 4.2.0
		 */
		@NonNull
		public Builder queryTimeout(@Nullable Duration queryTimeout) {
			this.queryTimeout = validateQueryTimeout(queryTimeout);
			return this;
		}

		/**
		 * Configures a database-wide JDBC fetch size default.
		 * <p>
		 * This maps to {@link java.sql.Statement#setFetchSize(int)}. {@code null} leaves the fetch size unset. A value
		 * of {@code 0} uses the driver's default fetch-size behavior. Per-query {@link Query#fetchSize(Integer)}
		 * settings override this value, and {@link Query#customize(PreparedStatementCustomizer)} can override both
		 * settings before parameter binding.
		 * Streaming queries may replace this default with dialect streaming settings, including when it is zero.
		 * Use per-query {@code fetchSize(0)} to request driver-default stream behavior, which may buffer results.
		 * MySQL streams keep row streaming for positive hints unless Connector/J cursor fetching is positively enabled.
		 *
		 * @param fetchSize fetch size to apply by default, or {@code null} to leave unset
		 * @return this {@code Builder}, for chaining
		 * @since 4.2.0
		 */
		@NonNull
		public Builder fetchSize(@Nullable Integer fetchSize) {
			this.fetchSize = validateNonNegativeStatementSetting("fetchSize", fetchSize);
			return this;
		}

		/**
		 * Configures a database-wide JDBC maximum row count default.
		 * <p>
		 * This maps to {@link java.sql.Statement#setMaxRows(int)}. {@code null} leaves the maximum row count unset. A
		 * value of {@code 0} disables the JDBC row limit. Per-query {@link Query#maxRows(Integer)} settings override
		 * this value, and {@link Query#customize(PreparedStatementCustomizer)} can override both settings before parameter
		 * binding.
		 *
		 * @param maxRows maximum rows to apply by default, or {@code null} to leave unset
		 * @return this {@code Builder}, for chaining
		 * @since 4.2.0
		 */
		@NonNull
		public Builder maxRows(@Nullable Integer maxRows) {
			this.maxRows = validateNonNegativeStatementSetting("maxRows", maxRows);
			return this;
		}

		/**
		 * Configures the size of the parsed SQL cache.
		 * <p>
		 * A value of {@code 0} disables caching. A value of {@code null} uses the default size.
		 *
		 * @param parsedSqlCacheCapacity cache size (0 disables caching, null uses default)
		 * @return this {@code Builder}, for chaining
		 */
		@NonNull
		public Builder parsedSqlCacheCapacity(@Nullable Integer parsedSqlCacheCapacity) {
			if (parsedSqlCacheCapacity != null && parsedSqlCacheCapacity < 0)
				throw new IllegalArgumentException("parsedSqlCacheCapacity must be >= 0");

			this.parsedSqlCacheCapacity = parsedSqlCacheCapacity;
			return this;
		}

		@NonNull
		public Database build() {
			return new Database(this);
		}
	}

}
