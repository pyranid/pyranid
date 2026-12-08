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
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Spliterator;
import java.util.Spliterators;
import java.util.function.Consumer;

import static java.lang.String.format;
import static java.lang.System.nanoTime;
import static java.util.Objects.requireNonNull;

import static com.pyranid.Database.*;

@NotThreadSafe
final class StreamCursor<T> implements java.util.Iterator<T>, AutoCloseable {
	private final StatementExecutor executor;
	private final StatementContext<T> statementContext;
	private final List<Object> parameters;
	@Nullable
	private final PreparedStatementCustomizer preparedStatementCustomizer;
	private final StatementExecution lease;
	@Nullable
	private Connection connection;
	@Nullable
	private PreparedStatement preparedStatement;
	@Nullable
	private ResultSet resultSet;
	private boolean closed;
	private boolean cursorClosed;
	@Nullable
	private Throwable cursorCleanupFailure;
	private boolean hasNextEvaluated;
	private boolean hasNext;
	@Nullable
	private Duration preparationDuration;
	@Nullable
	private Duration executionDuration;
	private long resultSetMappingNanos;
	@Nullable
	private Exception exception;
	@Nullable
	private Throwable thrown;
	private long rowsConsumed;
	private long openStartTime;
	private boolean exhausted;
	private boolean openFailed;
	private boolean terminalMetricsEmitted;
	@Nullable
	private Throwable callbackThrowable;
	@Nullable
	private Throwable iterationThrowable;
	private boolean iterationRefused;
	@Nullable
	private Throwable cleanupFailure;
	@NonNull
	private DatabaseDialect databaseStreamDialect = GenericDialect.INSTANCE;
	@NonNull
	private DatabaseStreamState databaseStreamState = DatabaseStreamState.none();
	private final boolean queryFetchSizeConfigured;

	StreamCursor(@NonNull StatementExecutor executor,
														 @NonNull StatementContext<T> statementContext,
														 @NonNull List<Object> parameters,
														 @Nullable PreparedStatementCustomizer preparedStatementCustomizer,
														 boolean queryFetchSizeConfigured) {
		this.executor = requireNonNull(executor);
		this.statementContext = requireNonNull(statementContext);
		this.parameters = requireNonNull(parameters);
		this.preparedStatementCustomizer = preparedStatementCustomizer;
		this.lease = new StatementExecution(statementContext, executor.connections, executor.getMetricsCollectorDispatcher());
		this.queryFetchSizeConfigured = queryFetchSizeConfigured;

		open();
	}

	private void open() {
		long startTime = nanoTime();
		this.openStartTime = startTime;
		this.executor.getMetricsCollectorDispatcher().willExecuteStatement(this.statementContext);
		this.executor.getMetricsCollectorDispatcher().willOpenStream(this.statementContext);
		try (var ignored = JdbcCallbackContext.activate(this.lease)) {
			this.connection = this.lease.acquire("open a stream on the transaction connection");
			startTime = nanoTime();

			ParameterBindingContext.Scope bindingScope = null;
			try {
				try {
					this.databaseStreamDialect = this.executor.connections.dialect();
					this.databaseStreamState = this.databaseStreamDialect.configureStreamingConnection(requireNonNull(this.connection), this.lease.transactional());

					this.preparedStatement = this.databaseStreamDialect.prepareStreamingStatement(requireNonNull(this.connection), this.statementContext);
					bindingScope = ParameterBindingContext.activate(this.statementContext, this.preparedStatement,
							new DefaultPreparedStatementBinder.ParameterSqlTypeResolver(this.statementContext, this.preparedStatement));
					this.executor.applyPreparedStatementCustomizer(this.statementContext, this.preparedStatement, this.preparedStatementCustomizer);
					this.databaseStreamDialect.configureStreamingPreparedStatement(this.preparedStatement, this.databaseStreamState,
							this.lease.transactional(), this.queryFetchSizeConfigured);
					if (this.parameters.size() > 0)
						this.executor.performPreparedStatementBinding(this.statementContext, this.preparedStatement, this.parameters);
				} finally {
					this.preparationDuration = Duration.ofNanos(nanoTime() - startTime);
				}

				startTime = nanoTime();
				try {
					this.lease.checkSqliteTransaction();
					this.resultSet = this.preparedStatement.executeQuery();
				} finally {
					this.executionDuration = Duration.ofNanos(nanoTime() - startTime);
				}
			} finally {
				if (bindingScope != null) bindingScope.close();
			}
			this.executor.getMetricsCollectorDispatcher().didOpenStream(this.statementContext, Duration.ofNanos(nanoTime() - this.openStartTime));
		} catch (DatabaseException e) {
			DatabaseException wrapped = this.lease.statementFailure(e);
			this.exception = wrapped;
			this.thrown = wrapped;
			this.lease.recordFailure(wrapped);
			this.openFailed = true;
			this.executor.getMetricsCollectorDispatcher().didFailToOpenStream(this.statementContext, this.executor.connections.databaseType(),
					Duration.ofNanos(nanoTime() - this.openStartTime), wrapped);
			close();
			throw wrapped;
		} catch (Exception e) {
			DatabaseException wrapped = this.lease.statementFailure(e);
			this.exception = wrapped;
			this.thrown = wrapped;
			this.lease.recordFailure(wrapped);
			this.openFailed = true;
			this.executor.getMetricsCollectorDispatcher().didFailToOpenStream(this.statementContext, this.executor.connections.databaseType(),
					Duration.ofNanos(nanoTime() - this.openStartTime), wrapped);
			close();
			throw wrapped;
		} catch (Error e) {
			this.exception = this.lease.statementFailure(e);
			this.thrown = e;
			this.lease.recordFailure(e);
			this.openFailed = true;
			this.executor.getMetricsCollectorDispatcher().didFailToOpenStream(this.statementContext, this.executor.connections.databaseType(),
					Duration.ofNanos(nanoTime() - this.openStartTime), e);
			close();
			throw e;
		}
	}

	Spliterator<T> spliterator() {
		if (!this.lease.transactional())
			return Spliterators.spliteratorUnknownSize(this, Spliterator.ORDERED);

		// Exhausting the cursor releases a transaction lock held by the opening thread.
		return new Spliterators.AbstractSpliterator<>(Long.MAX_VALUE, Spliterator.ORDERED) {
			@Override
			public @Nullable Spliterator<T> trySplit() { return null; }

			@Override
			public boolean tryAdvance(Consumer<? super T> action) {
				requireNonNull(action);
				if (!hasNext()) return false;
				action.accept(next());
				return true;
			}
		};
	}

	@Override
	public boolean hasNext() {
		// Only the end of the result ends a stream. Answering false after a failed step or an early close would look the
		// same, so a caller that caught the failure or closed the stream and kept iterating would see a short result. The
		// failed step reported its own failure; continuing after it is misuse, like iterating a closed stream, so the next
		// call refuses with a distinct exception. Later calls answer false so that a loop catching every exception still
		// ends, and refuseNormalReturnAfterRefusedIteration() makes the callback fail if it then returns normally.
		if (this.iterationRefused) return false;

		if (this.iterationThrowable != null) {
			this.iterationRefused = true;
			throw new IllegalStateException("Stream iteration failed and cannot continue", this.iterationThrowable);
		}

		if (this.cursorClosed) {
			if (this.exhausted) return false;
			this.iterationRefused = true;
			throw new IllegalStateException("Stream is closed");
		}

		if (!this.hasNextEvaluated) {
			try {
				long startTime = nanoTime();
				try {
					this.hasNext = this.resultSet != null && this.lease.nextResultSetRow(this.resultSet);
				} finally {
					this.resultSetMappingNanos += nanoTime() - startTime;
				}
				this.hasNextEvaluated = true;
				if (!this.hasNext) {
					this.exhausted = true;
					closeCursor();
				}
			} catch (SQLException e) {
				DatabaseException wrapped = this.lease.statementFailure(e);
				this.exception = wrapped;
				this.thrown = wrapped;
				this.lease.recordFailure(wrapped);
				this.iterationThrowable = wrapped;
				close();
				throw wrapped;
			} catch (RuntimeException e) {
				this.exception = e;
				this.thrown = e;
				this.lease.recordFailure(e);
				this.iterationThrowable = e;
				close();
				throw e;
			} catch (Exception e) {
				// A driver can throw a checked exception that its declarations do not allow; it ends the stream like any other.
				DatabaseException wrapped = this.lease.statementFailure(e);
				this.exception = wrapped;
				this.thrown = wrapped;
				this.lease.recordFailure(wrapped);
				this.iterationThrowable = wrapped;
				close();
				throw wrapped;
			} catch (Error e) {
				this.exception = this.lease.statementFailure(e);
				this.thrown = e;
				this.lease.recordFailure(e);
				this.iterationThrowable = e;
				close();
				throw e;
			}
		}

		return this.hasNext;
	}

	@Override
	public T next() {
		if (!hasNext())
			throw new java.util.NoSuchElementException();

		this.hasNextEvaluated = false;
		long startTime = nanoTime();

		try (var ignored = JdbcCallbackContext.activate(this.lease)) {
			T value;
			try {
				value = this.executor.mapResultSetRow(this.statementContext, requireNonNull(this.resultSet))
						.orElse(null);
			} finally {
				this.resultSetMappingNanos += nanoTime() - startTime;
			}
			this.rowsConsumed++;
			return value;
		} catch (SQLException e) {
			DatabaseException wrapped = this.lease.rowMappingFailure(e);
			this.exception = wrapped;
			this.thrown = wrapped;
			this.lease.recordFailure(wrapped);
			this.iterationThrowable = wrapped;
			close();
			throw wrapped;
		} catch (DatabaseException e) {
			DatabaseException wrapped = this.lease.statementFailure(e);
			this.exception = wrapped;
			this.thrown = wrapped;
			this.lease.recordFailure(wrapped);
			this.iterationThrowable = wrapped;
			close();
			throw wrapped;
		} catch (RuntimeException e) {
			this.exception = e;
			this.thrown = e;
			this.lease.recordFailure(e);
			this.iterationThrowable = e;
			close();
			throw e;
		} catch (Exception e) {
			// A RowMapper or ResultSetMapper written in Kotlin, or one that throws sneakily, can throw a checked exception
			// that the interface does not declare. Unhandled, it would leave the stream open on the next row.
			DatabaseException wrapped = this.lease.rowMappingFailure(e);
			this.exception = wrapped;
			this.thrown = wrapped;
			this.lease.recordFailure(wrapped);
			this.iterationThrowable = wrapped;
			close();
			throw wrapped;
		} catch (Error e) {
			this.exception = this.lease.rowMappingFailure(e);
			this.thrown = e;
			this.lease.recordFailure(e);
			this.iterationThrowable = e;
			close();
			throw e;
		}
	}

	// A callback that met the refusal from hasNext() or next() and then returned normally processed only part of the
	// result, so it fails here rather than letting its transaction commit.
	void refuseNormalReturnAfterRefusedIteration() {
		if (!this.iterationRefused) return;
		if (this.iterationThrowable != null)
			throw new IllegalStateException("Stream callback returned normally after iterating past a failed step",
					this.iterationThrowable);
		throw new IllegalStateException("Stream callback returned normally after iterating a closed stream");
	}

	void callbackFailed(@NonNull Throwable throwable) {
		requireNonNull(throwable);
		this.callbackThrowable = throwable;
		this.lease.recordFailure(throwable);
	}

	// User-supplied Stream.onClose handlers run after the application callback can return successfully.
	void recordStreamCloseFailureIfPending(Throwable failure) {
		if (!this.closed && this.callbackThrowable == null) callbackFailed(failure);
	}

	// A standalone PostgreSQL stream owns a transaction through the callback and its close handlers.
	// Return the cursor resources promptly, retaining only the connection needed for commit or rollback.
	void closeCursor() {
		if (!this.databaseStreamState.isManagedTransactionStarted()) {
			close();
			return;
		}
		closeCursorResources();
		if (this.cursorCleanupFailure != null) close();
	}

	private void closeCursorResources() {
		if (this.cursorClosed) return;
		this.lease.assertCloseThread();
		this.cursorClosed = true;
		Throwable cleanupFailure = null;
		try {
			if (this.resultSet != null) {
				try {
					this.resultSet.close();
				} catch (Throwable cleanupException) {
					this.lease.beforeSqliteFailureDiagnostics();
					cleanupFailure = appendCleanupFailure(cleanupFailure, cleanupException);
				}
			}
		} finally {
			// The statement stays active while some drivers close an unfinished result by reading the rest of it, so a
			// customizer's cancel keeps reaching the driver until then, as on the non-streaming path.
			this.lease.finishCancellation();
		}

		if (this.preparedStatement != null) {
			try {
				this.preparedStatement.close();
			} catch (Throwable cleanupException) {
				this.lease.beforeSqliteFailureDiagnostics();
				cleanupFailure = appendCleanupFailure(cleanupFailure, cleanupException);
			}
		}

		// After the cursor and statement, never before: a streamed execution is still consuming the values it
		// was given as parameters while it delivers rows.
		cleanupFailure = closeStatementContextResources(this.statementContext, cleanupFailure);
		this.resultSet = null;
		this.preparedStatement = null;
		this.cursorCleanupFailure = cleanupFailure;
	}

	@Override
	public void close() {
		if (this.closed) return;
		this.lease.assertCloseThread();
		this.closed = true;
		Throwable cleanupFailure = null;

		try {
			closeCursorResources();
			cleanupFailure = this.cursorCleanupFailure;
			cleanupFailure = completeDialectStreamingConnectionIfNeeded(cleanupFailure);

		} finally {
			Throwable primary = this.thrown != null ? this.thrown : this.callbackThrowable;
			cleanupFailure = normalizeCleanupFailure(cleanupFailure, primary);
			cleanupFailure = this.lease.close(cleanupFailure);
			cleanupFailure = normalizeCleanupFailure(cleanupFailure, primary);

			Throwable statementFailure = this.thrown != null ? this.thrown : this.exception;
			if (statementFailure == null && primary == null) statementFailure = cleanupFailure;
			if (this.exception == null && statementFailure != null)
				this.exception = statementFailure instanceof Exception failure ? failure
						: this.lease.statementFailure(statementFailure);

			Duration mappingDuration = this.resultSetMappingNanos == 0L ? null : Duration.ofNanos(this.resultSetMappingNanos);

			StatementLog statementLog =
					StatementLog.withStatementContext(this.statementContext)
							.connectionAcquisitionDuration(this.lease.acquisitionDuration())
							.elapsedDuration(this.lease.elapsedDuration())
							.preparationDuration(this.preparationDuration)
							.executionDuration(this.executionDuration)
							.resultSetMappingDuration(mappingDuration)
							.exception(this.exception)
							.build();

			if (statementFailure == null) {
				this.executor.getMetricsCollectorDispatcher().didExecuteStatement(this.statementContext, statementLog, StatementResult.empty());
			} else {
				this.executor.getMetricsCollectorDispatcher().didFailToExecuteStatement(this.statementContext, statementLog,
						this.executor.connections.databaseType(), statementFailure);
			}

			try {
				this.executor.getStatementLogger().log(statementLog);
			} catch (Throwable cleanupException) {
				cleanupFailure = appendCleanupFailure(cleanupFailure, cleanupException);
			}
		}

		cleanupFailure = normalizeCleanupFailure(cleanupFailure, this.thrown != null ? this.thrown : this.callbackThrowable);
		this.cleanupFailure = cleanupFailure;

		if (cleanupFailure != null) {
			Throwable primary = this.thrown != null ? this.thrown : this.callbackThrowable;
			if (primary != null) {
				appendCleanupFailure(primary, cleanupFailure);
			} else if (cleanupFailure instanceof RuntimeException) {
				throw (RuntimeException) cleanupFailure;
			} else if (cleanupFailure instanceof Error) {
				throw (Error) cleanupFailure;
			} else {
				throw new RuntimeException(cleanupFailure);
			}
		}
	}

	@Nullable
	private Throwable normalizeCleanupFailure(@Nullable Throwable failure, @Nullable Throwable primary) {
		if (failure == null || primary != null || failure instanceof Error) return failure;
		return this.lease.statementFailure(failure);
	}

	@Nullable
	private Throwable completeDialectStreamingConnectionIfNeeded(@Nullable Throwable cleanupFailure) {
		if (this.connection == null)
			return cleanupFailure;

		boolean streamSucceeded = cleanupFailure == null && this.thrown == null && this.exception == null && this.callbackThrowable == null && !this.openFailed;
		cleanupFailure = this.databaseStreamDialect.completeStreamingConnection(requireNonNull(this.connection),
				this.databaseStreamState, streamSucceeded, cleanupFailure);

		this.databaseStreamDialect = GenericDialect.INSTANCE;
		this.databaseStreamState = DatabaseStreamState.none();
		return cleanupFailure;
	}

	void emitTerminalMetrics() {
		if (this.terminalMetricsEmitted)
			return;

		this.terminalMetricsEmitted = true;

		if (this.openFailed)
			return;

		MetricsCollector.StreamTerminalOutcome outcome;
		Throwable throwable;

		if (this.iterationThrowable != null) {
			outcome = MetricsCollector.StreamTerminalOutcome.ITERATION_FAILURE;
			throwable = this.iterationThrowable;
		} else if (this.callbackThrowable != null) {
			outcome = MetricsCollector.StreamTerminalOutcome.CALLBACK_FAILURE;
			throwable = this.callbackThrowable;
		} else if (this.exhausted) {
			outcome = MetricsCollector.StreamTerminalOutcome.COMPLETED_NORMALLY;
			throwable = this.cleanupFailure;
		} else {
			outcome = MetricsCollector.StreamTerminalOutcome.EARLY_CLOSE;
			throwable = this.cleanupFailure;
		}

		this.executor.getMetricsCollectorDispatcher().didCloseStream(this.statementContext, outcome, this.rowsConsumed,
				Duration.ofNanos(nanoTime() - this.openStartTime), throwable);
	}

}
