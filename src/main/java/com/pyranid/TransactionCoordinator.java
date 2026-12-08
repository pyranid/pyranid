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

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Optional;
import java.util.function.Consumer;
import java.util.logging.Level;
import java.util.logging.Logger;

import static java.lang.String.format;
import static java.lang.System.nanoTime;
import static java.util.Objects.requireNonNull;

/** Coordinates transaction boundaries while retaining a thread-wide ambient stack. */
final class TransactionCoordinator {
	static final ThreadLocal<Deque<Transaction>> TRANSACTION_STACK_HOLDER = new ThreadLocal<>();

	private final DataSource dataSource;
	private final MetricsCollectorDispatcher metrics;
	private final DatabaseType databaseType;
	private final Logger logger = Logger.getLogger(TransactionCoordinator.class.getName());

	TransactionCoordinator(DataSource dataSource, MetricsCollectorDispatcher metrics,
			DatabaseType databaseType) {
		this.dataSource = requireNonNull(dataSource);
		this.metrics = requireNonNull(metrics);
		this.databaseType = requireNonNull(databaseType);
	}

	@NonNull
	Optional<Transaction> currentTransaction() {
		@Nullable Deque<Transaction> transactionStack = TRANSACTION_STACK_HOLDER.get();
		Transaction transaction = transactionStack == null || transactionStack.isEmpty() ? null : transactionStack.peek();

		if (transaction == null || !isTransactionOwnedByThisDatabase(transaction))
			return Optional.empty();

		return Optional.of(transaction);
	}

	@NonNull
	Optional<Transaction> currentTransactionForDatabaseOperation() {
		@Nullable Deque<Transaction> transactionStack = TRANSACTION_STACK_HOLDER.get();
		Transaction transaction = transactionStack == null || transactionStack.isEmpty() ? null : transactionStack.peek();

		if (transaction == null)
			return Optional.empty();

		if (!isTransactionOwnedByThisDatabase(transaction))
			throw wrongDatabaseTransactionException(transaction);

		return Optional.of(transaction);
	}

	/**
	 * A callback's result as the caller's type. A null {@code Optional} keeps its existing meaning, empty. Optional is
	 * immutable, so an {@code Optional<? extends T>} is safely an {@code Optional<T>}.
	 */
	@SuppressWarnings("unchecked")
	@NonNull
	static <T> Optional<T> callbackResult(@Nullable Optional<? extends T> result) {
		return result == null ? Optional.empty() : (Optional<T>) result;
	}

	static boolean hasAmbientTransaction() {
		Deque<Transaction> transactionStack = TRANSACTION_STACK_HOLDER.get();
		return transactionStack != null && !transactionStack.isEmpty();
	}

	/** Reject a proven shared lease before the inner boundary can change or dispose of the owner's handle. */
	static void assertIndependentConnection(Transaction transaction, Connection candidate) {
		Deque<Transaction> transactionStack = TRANSACTION_STACK_HOLDER.get();
		if (transactionStack == null) return;
		for (Transaction enclosing : transactionStack)
			if (enclosing != transaction && enclosing.hasExistingConnectionIdentity(candidate))
				throw new DatabaseException("DataSource returned a connection already owned by an enclosing transaction. "
						+ "Independent transactions require exclusive connection leases; use participate or withSavepoint to share an existing transaction.");
	}

	@NonNull
	private Deque<Transaction> transactionStackForPush() {
		Deque<Transaction> transactionStack = TRANSACTION_STACK_HOLDER.get();

		if (transactionStack == null) {
			transactionStack = new ArrayDeque<>();
			TRANSACTION_STACK_HOLDER.set(transactionStack);
		}

		return transactionStack;
	}

	private boolean isTransactionOwnedByThisDatabase(@NonNull Transaction transaction) {
		requireNonNull(transaction);
		return transaction.isOwnedBy(this.dataSource);
	}

	@NonNull
	private DatabaseException wrongDatabaseTransactionException(@NonNull Transaction transaction) {
		requireNonNull(transaction);
		return new DatabaseException(format("Transaction %s belongs to a different %s than this %s. "
						+ "Use the %s instance that created the transaction, or explicitly participate only with a transaction "
						+ "created from the same %s.",
				transaction.id(), DataSource.class.getSimpleName(), Database.class.getSimpleName(),
				Database.class.getSimpleName(), DataSource.class.getSimpleName()));
	}

	@NonNull
	<T> Optional<T> run(@NonNull TransactionOptions transactionOptions,
			@NonNull ReturningTransactionalOperation<? extends T> transactionalOperation) {
		return this.<T>runAttempt(transactionOptions, transactionalOperation).attemptedValue();
	}

	<T> Execution<T> runAttempt(TransactionOptions transactionOptions,
			ReturningTransactionalOperation<? extends T> transactionalOperation) {
		Execution<T> execution = executeBoundary(transactionOptions, transactionalOperation, false);
		rethrowFailure(execution.completion().getFailure().orElse(null));
		return execution;
	}

	@NonNull
	<T> TransactionOutcome<T> runWithOutcome(@NonNull TransactionOptions transactionOptions,
			@NonNull ReturningTransactionalOperation<? extends T> transactionalOperation) {
		Execution<T> execution = executeBoundary(transactionOptions, transactionalOperation, true);
		Throwable failure = execution.completion().getFailure().orElse(null);
		if (failure instanceof Error error) throw error;
		return new TransactionOutcome<>(execution.completion(), execution.attemptedValue());
	}

	private <T> Execution<T> executeBoundary(TransactionOptions transactionOptions,
			ReturningTransactionalOperation<? extends T> transactionalOperation, boolean captureFailure) {
		requireNonNull(transactionOptions);
		requireNonNull(transactionalOperation);
		Transaction transaction = new Transaction(this.dataSource, transactionOptions, this.metrics, this.databaseType);
		try (var ignored = transaction.retrySafety().activate()) {
			return execute(transaction, transactionOptions, transactionalOperation, captureFailure);
		}
	}

	record Execution<T>(Optional<T> attemptedValue, TransactionCompletion completion) {}

	private static void rethrowFailure(Throwable failure) {
		if (failure instanceof Error error) throw error;
		if (failure instanceof RuntimeException runtimeException) throw runtimeException;
		if (failure != null) throw new IllegalStateException("Unexpected checked transaction failure", failure);
	}

	private <T> Execution<T> execute(Transaction transaction, TransactionOptions transactionOptions,
			ReturningTransactionalOperation<? extends T> transactionalOperation, boolean captureFailure) {
		Deque<Transaction> transactionStack = transactionStackForPush();
		Long enclosingTransactionId = transactionStack.isEmpty() ? null : transactionStack.peek().id();
		transactionStack.push(transaction);
		boolean committed = false;
		boolean commitFailed = false;
		boolean rollbackFailed = false;
		boolean rollbackAttempted = false;
		Throwable thrown = null;
		Optional<T> attemptedValue = Optional.empty();
		TransactionCompletion completion = null;
		boolean interruptedOnEntry = Thread.currentThread().isInterrupted();
		long transactionStartTime = nanoTime();
		this.metrics.didEnterTransactionClosure(transaction, transactionOptions.getIsolation(), transaction.getDatabaseType());

		try {
			try {
				// Capture before any completion step can fail, normalizing the existing null-Optional convention.
				attemptedValue = callbackResult(transactionalOperation.perform());
			} finally {
				// Close public admission before waiting for the JDBC lock on either the success or failure path.
				transaction.beginCompletion();
			}

			transaction.getConnectionLock().lock();

			try {
				// A failed physical begin is terminal for this transaction even if application code caught its first
				// manifestation. Never commit, or report success from a rollback-only path, through a partially initialized
				// connection.
				transaction.throwPhysicalTransactionBeginFailureIfPresent();
				transaction.throwMetadataProtectionFailureIfPresent();

				if (transaction.isRollbackOnly()) {
					rollbackAttempted = true;
					transaction.rollback();
					if (transaction.sqliteOutcomeUncertain()) throw transaction.uncertainSqliteRefusal();
				} else {
					try {
						transaction.commit();
					} catch (Throwable e) {
						// Preserve the physical driver's acknowledgment even if success diagnostics subsequently fail.
						// Only dispatching the JDBC commit can make an unacknowledged commit uncertain.
						committed = transaction.didPhysicalCommitSucceed();
						commitFailed = !committed && transaction.didAttemptPhysicalCommit();
						throw e;
					}
					committed = true;
				}

				transaction.markCompleted();
			} finally {
				transaction.getConnectionLock().unlock();
			}

		} catch (RuntimeException e) {
			thrown = e;
			if (committed) {
				markTransactionCompleted(transaction);
			} else if (rollbackAttempted) {
				rollbackFailed = true;
				markTransactionCompleted(transaction);
			} else {
				rollbackFailed = rollbackTransactionAfterFailure(transaction, e);
			}

		} catch (Error e) {
			thrown = e;
			if (committed) {
				markTransactionCompleted(transaction);
			} else if (rollbackAttempted) {
				rollbackFailed = true;
				markTransactionCompleted(transaction);
			} else {
				rollbackFailed = rollbackTransactionAfterFailure(transaction, e);
			}

		} catch (Throwable t) {
			RuntimeException wrapped = new RuntimeException(t);
			thrown = wrapped;
			if (committed) {
				markTransactionCompleted(transaction);
			} else if (rollbackAttempted) {
				rollbackFailed = true;
				markTransactionCompleted(transaction);
			} else {
				rollbackFailed = rollbackTransactionAfterFailure(transaction, wrapped);
			}

		} finally {
			transactionStack.pop();

			// Ensure txn stack is fully cleaned up
			if (transactionStack.isEmpty())
				TRANSACTION_STACK_HOLDER.remove();

			Throwable cleanupFailure = null;
			boolean hadPhysicalTransaction = false;
			boolean physicalTransactionBeganSuccessfully = false;
			boolean completionFailed = commitFailed || rollbackFailed;
			boolean physicalRollbackKnown = !rollbackFailed || transaction.didPhysicalRollbackSucceed();
			boolean commitNotAppliedRolledBack = commitFailed && physicalRollbackKnown
					&& transaction.didCommitFailWithoutApplying();
			boolean transactionOutcomeIndeterminate = transaction.sqliteOutcomeUncertain()
							|| (commitFailed && !commitNotAppliedRolledBack)
							|| (!physicalRollbackKnown && transaction.couldApplicationWorkHaveExecuted());
			boolean discardConnection = completionFailed || transaction.didPhysicalTransactionBeginFail();
			TransactionResult result = transactionResult(committed, transactionOutcomeIndeterminate);

			try {
				transaction.getConnectionLock().lock();

				try {
					hadPhysicalTransaction = transaction.hasConnection();
					physicalTransactionBeganSuccessfully = transaction.didPhysicalTransactionBeginSuccessfully();

					if (!transaction.isCompleted())
						transaction.markCompleted();

					cleanupFailure = cleanupCompletedTransactionConnection(transaction, cleanupFailure, discardConnection);
				} finally {
					transaction.getConnectionLock().unlock();
				}
			} finally {
				if (transactionOutcomeIndeterminate && thrown instanceof DatabaseException)
					((DatabaseException) thrown).markTransactionOutcomeIndeterminate();

				// Execute any user-supplied post-execution hooks
				for (Consumer<TransactionResult> postTransactionOperation : transaction.getPostTransactionOperations()) {
					long postTransactionStartTime = nanoTime();
					Throwable postTransactionThrowable = null;
					TransactionResult transactionResult = result;
					try {
						postTransactionOperation.accept(transactionResult);
					} catch (Throwable cleanupException) {
						postTransactionThrowable = cleanupException;
						PostTransactionOperationException postTransactionOperationException =
								new PostTransactionOperationException(transactionResult, cleanupException);

						if (cleanupFailure == null)
							cleanupFailure = postTransactionOperationException;
						else
							cleanupFailure.addSuppressed(postTransactionOperationException);
					} finally {
						this.metrics.didRunPostTransactionOperation(transaction, transactionResult, transaction.getDatabaseType(),
								Duration.ofNanos(nanoTime() - postTransactionStartTime), postTransactionThrowable);
					}
				}
			}

			Throwable exitThrown = thrown;

			if (cleanupFailure != null) {
				if (thrown != null) {
					appendSuppressed(thrown, cleanupFailure);
				} else {
					exitThrown = cleanupFailure instanceof RuntimeException || cleanupFailure instanceof Error
							? cleanupFailure : new RuntimeException(cleanupFailure);
					if (committed && exitThrown instanceof DatabaseException databaseException)
						databaseException.markTransactionOutcomeCommitted();
				}
			}

			int unsafeOutcomes = TransactionRetrySafety.outcomesOf(exitThrown);
			if (transactionOutcomeIndeterminate) unsafeOutcomes |= TransactionRetrySafety.IN_DOUBT;
			if (committed && exitThrown != null) unsafeOutcomes |= TransactionRetrySafety.COMMITTED;
			transaction.retrySafety().record(unsafeOutcomes);
			if (exitThrown instanceof DatabaseException databaseException)
				TransactionRetrySafety.applyTo(databaseException, transaction.retrySafety().outcomes());

			this.metrics.didExitTransactionClosure(transaction,
					transactionClosureOutcome(committed, hadPhysicalTransaction, physicalTransactionBeganSuccessfully,
							transactionOutcomeIndeterminate),
					transaction.getDatabaseType(), Duration.ofNanos(nanoTime() - transactionStartTime), exitThrown);

			completion = new TransactionCompletion(transaction.id(), enclosingTransactionId, result, exitThrown);
			Consumer<TransactionCompletion> observer = transactionOptions.getCompletionObserver().orElse(null);
			if (observer != null)
				observeCompletion(observer, completion);

			// A caller can handle an ordinary thrown or returned failure while an enclosing transaction remains
			// usable. Publish its cancellation only after cleanup/hooks, outside that transaction. A final Error
			// still follows its propagating-error contract; an already-pending flag is never cleared here.
			if (exitThrown != null && (!hasAmbientTransaction() || exitThrown instanceof Error))
				Database.restoreInterruptIfNeeded(exitThrown);
			if (captureFailure && interruptedOnEntry)
				Thread.currentThread().interrupt();
		}
		return new Execution<>(attemptedValue, requireNonNull(completion));
	}

	private void observeCompletion(Consumer<TransactionCompletion> observer, TransactionCompletion completion) {
		try (var ignored = TransactionRetrySafety.isolate()) {
			observer.accept(completion);
		} catch (Throwable ignored) {
			try (var ignoredScope = TransactionRetrySafety.isolate()) {
				// Avoid arbitrary throwable messages, stack traces, or user-defined toString() in diagnostics.
				this.logger.log(Level.FINE, "Transaction completion observer failure ignored");
			} catch (Throwable loggingFailure) {
				// Broken application logging handlers must not affect completion or retry decisions.
			}
		}
	}

	private boolean rollbackTransactionAfterFailure(@NonNull Transaction transaction,
																								 @NonNull Throwable primary) {
		requireNonNull(transaction);
		requireNonNull(primary);

		boolean rollbackFailed = false;
		transaction.getConnectionLock().lock();

		try {
			try {
				if (transaction.isPhysicalRollbackPermitted()) {
					try {
						transaction.rollback();
					} catch (Throwable rollbackException) {
						rollbackFailed = true;
						Database.appendCleanupFailure(primary, rollbackException);
					}
				}
			} finally {
				transaction.markCompleted();
			}
		} finally {
			transaction.getConnectionLock().unlock();
		}

		return rollbackFailed;
	}

	private void markTransactionCompleted(@NonNull Transaction transaction) {
		requireNonNull(transaction);
		transaction.getConnectionLock().lock();

		try {
			transaction.markCompleted();
		} finally {
			transaction.getConnectionLock().unlock();
		}
	}

	@Nullable
	private Throwable cleanupCompletedTransactionConnection(@NonNull Transaction transaction,
																		 @Nullable Throwable cleanupFailure,
																		 boolean discardConnection) {
		requireNonNull(transaction);
		boolean abortRequired = discardConnection || transaction.requiresDiscardAfterSqliteRollback();
		boolean sqlite = this.databaseType == DatabaseType.SQLITE;
		boolean sqliteResettable = sqlite;
		try {
			transaction.detachSqliteRollbackMonitor();
		} catch (Throwable failure) {
			cleanupFailure = appendSuppressed(cleanupFailure, failure);
			abortRequired = true;
			// The listener may still be registered on the connection.
			sqliteResettable = false;
		}

		// Xerial's abort() does nothing, so a SQLite connection is reset instead when it can be. The reset rolls back whatever
		// is still open before autocommit is restored.
		boolean sqliteReset = false;
		if (abortRequired && sqliteResettable) {
			try {
				transaction.resetSqliteTransactionState();
				abortRequired = false;
				sqliteReset = true;
			} catch (Throwable cleanupException) {
				cleanupFailure = appendSuppressed(cleanupFailure, cleanupException);
			}
		}

		// A begin, commit, or rollback failure makes the connection unsafe to restore and reuse, even when the logical outcome
		// is known. When the outcome is unknown, restoring auto-commit to true is especially dangerous because it can commit
		// work that Pyranid meant to roll back. A SQLite reset has already rolled back whatever was open.
		if (!abortRequired) {
			try {
				transaction.restoreTransactionIsolationIfNeeded();
			} catch (Throwable cleanupException) {
				cleanupFailure = appendSuppressed(cleanupFailure, cleanupException);
				abortRequired = true;
			}

			if (!abortRequired) {
				try {
					transaction.restoreReadOnlyIfNeeded();
				} catch (Throwable cleanupException) {
					cleanupFailure = appendSuppressed(cleanupFailure, cleanupException);
					abortRequired = true;
				}
			}

			Boolean initialAutoCommit = transaction.getInitialAutoCommit().orElse(null);
			// Autocommit was true initially, so it is restored now that the transaction has completed. After a SQLite reset of a
			// connection acquired with autocommit disabled, it is set to false again through the data source's connection. If the
			// setting is still false, the reset has begun an empty transaction and the driver ignores the call, but a pool that
			// tracks changes, as HikariCP does, then restores its own default: a connection whose setting other code left false
			// may come from a pool whose default is autocommit, and must not keep that transaction open for later statements. If
			// an unguarded handle turned autocommit on, the call begins a transaction again, as any change to false does.
			boolean autoCommitToSet = Boolean.TRUE.equals(initialAutoCommit) || (sqliteReset && Boolean.FALSE.equals(initialAutoCommit));
			if (!abortRequired && autoCommitToSet) {
				try {
					transaction.setAutoCommit(initialAutoCommit);
				} catch (Throwable cleanupException) {
					cleanupFailure = appendSuppressed(cleanupFailure, cleanupException);
					abortRequired = true;
				}
			}
		}

		Connection connection = transaction.getExistingConnection().orElse(null);

		if (connection != null) {
			Duration heldDuration = transaction.getConnectionAcquiredAtNanos()
					.map(acquiredAtNanos -> Duration.ofNanos(nanoTime() - acquiredAtNanos))
					.orElse(Duration.ZERO);

			if (abortRequired) {
				try {
					abortConnection(connection);
				} catch (Throwable cleanupException) {
					cleanupFailure = appendSuppressed(cleanupFailure, cleanupException);
				}

				if (sqlite) {
					try {
						closeSqliteNativeConnection(connection);
					} catch (Throwable cleanupException) {
						cleanupFailure = appendSuppressed(cleanupFailure, cleanupException);
					}
				}
			}

			try {
				Database.closeConnection(connection, this.databaseType.dialect());
				this.metrics.didReleaseTransactionConnection(transaction, transaction.getDatabaseType(), heldDuration);
			} catch (Throwable cleanupException) {
				this.metrics.didFailToReleaseTransactionConnection(transaction, transaction.getDatabaseType(), heldDuration, cleanupException);
				cleanupFailure = appendSuppressed(cleanupFailure, cleanupException);
			} finally {
				// A completed Transaction must never retain a discarded or closed connection handle, including when close fails.
				transaction.clearConnection();
			}
		}

		return cleanupFailure;
	}

	@NonNull
	private static Throwable appendSuppressed(@Nullable Throwable existing,
																						@NonNull Throwable additional) {
		requireNonNull(additional);

		if (existing == null)
			return additional;

		if (existing != additional)
			existing.addSuppressed(additional);

		return existing;
	}

	private void abortConnection(@NonNull Connection connection) {
		requireNonNull(connection);

		try {
			connection.abort(Runnable::run);
		} catch (SQLException e) {
			throw DatabaseException.wrapSafely("Unable to abort database connection", e,
					this.databaseType.dialect());
		}
	}

	/**
	 * Closes the Xerial connection beneath any pool wrapper, as {@code abort} would on another driver. A pool can still hand
	 * the closed connection out until its validation notices, and every use of it fails.
	 */
	private void closeSqliteNativeConnection(@NonNull Connection connection) {
		requireNonNull(connection);

		try {
			SqliteDialect.NativeConnection handle = SqliteDialect.nativeConnection(connection);
			if (handle != null) ((Connection) handle.connection()).close();
		} catch (SQLException e) {
			throw DatabaseException.wrapSafely("Unable to close native SQLite connection", e, this.databaseType.dialect());
		}
	}

	@NonNull
	private static TransactionResult transactionResult(@NonNull Boolean committed,
																				 @NonNull Boolean transactionOutcomeIndeterminate) {
		requireNonNull(committed);
		requireNonNull(transactionOutcomeIndeterminate);

		if (committed)
			return TransactionResult.COMMITTED;

		return transactionOutcomeIndeterminate ? TransactionResult.IN_DOUBT : TransactionResult.ROLLED_BACK;
	}

	private static MetricsCollector.TransactionClosureOutcome transactionClosureOutcome(@NonNull Boolean committed,
																							 @NonNull Boolean hadPhysicalTransaction,
																							 @NonNull Boolean physicalTransactionBeganSuccessfully,
																							 @NonNull Boolean transactionOutcomeIndeterminate) {
		requireNonNull(committed);
		requireNonNull(hadPhysicalTransaction);
		requireNonNull(physicalTransactionBeganSuccessfully);
		requireNonNull(transactionOutcomeIndeterminate);

		if (!hadPhysicalTransaction)
			return MetricsCollector.TransactionClosureOutcome.NO_PHYSICAL_TX;

		if (!physicalTransactionBeganSuccessfully)
			return MetricsCollector.TransactionClosureOutcome.FAILED;

		if (committed)
			return MetricsCollector.TransactionClosureOutcome.COMMITTED;

		return transactionOutcomeIndeterminate
				? MetricsCollector.TransactionClosureOutcome.FAILED
				: MetricsCollector.TransactionClosureOutcome.ROLLED_BACK;
	}

	@NonNull
	<T> Optional<T> participate(@NonNull Transaction transaction,
																		 @NonNull ReturningTransactionalOperation<? extends T> transactionalOperation) {
		requireNonNull(transaction);
		requireNonNull(transactionalOperation);

		if (!isTransactionOwnedByThisDatabase(transaction))
			throw wrongDatabaseTransactionException(transaction);

		transaction.assertCanParticipate();

		try (var ignored = transaction.retrySafety().activate()) {
			return participateInContext(transaction, transactionalOperation);
		}
	}

	private <T> Optional<T> participateInContext(Transaction transaction,
			ReturningTransactionalOperation<? extends T> transactionalOperation) {
		Deque<Transaction> transactionStack = transactionStackForPush();
		transactionStack.push(transaction);
		Throwable thrown = null;

		try {
			return callbackResult(transactionalOperation.perform());
		} catch (RuntimeException e) {
			thrown = e;
			setRollbackOnlyAfterParticipationFailure(transaction, e);
			throw e;
		} catch (Error e) {
			thrown = e;
			setRollbackOnlyAfterParticipationFailure(transaction, e);
			throw e;
		} catch (Throwable t) {
			RuntimeException wrapped = new RuntimeException(t);
			thrown = wrapped;
			setRollbackOnlyAfterParticipationFailure(transaction, wrapped);
			throw wrapped;
		} finally {
			try {
				transactionStack.pop();
			} finally {
				if (transactionStack.isEmpty())
					TRANSACTION_STACK_HOLDER.remove();
				if (thrown != null && !hasAmbientTransaction())
					Database.restoreInterruptIfNeeded(thrown);
			}
		}
	}

	private void setRollbackOnlyAfterParticipationFailure(@NonNull Transaction transaction,
																												@NonNull Throwable primary) {
		requireNonNull(transaction);
		requireNonNull(primary);

		transaction.retrySafety().record(TransactionRetrySafety.outcomesOf(primary));

		try {
			transaction.setRollbackOnly(true);
		} catch (IllegalStateException e) {
			primary.addSuppressed(e);
		}
	}

}
