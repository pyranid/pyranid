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
import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Savepoint;
import java.time.Duration;
import java.util.Collections;
import java.util.Deque;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;
import java.util.logging.Logger;

import static java.lang.String.format;
import static java.lang.System.nanoTime;
import static java.util.Objects.requireNonNull;

/**
 * Represents a database transaction.
 * <p>
 * Note that commit and rollback operations are controlled internally by {@link Database}.
 * <p>
 * SQLite transactions using the Xerial driver observe implicit full rollbacks. Further Pyranid JDBC operations
 * and commit are refused after such a rollback. The same listener observes a commit before Pyranid's own, sent as SQL text
 * or through an unguarded handle. That commit ended the transaction and made its work so far durable, so Pyranid refuses
 * further JDBC operations and its own commit, rolls back whatever transaction is still open at completion, and reports
 * {@link TransactionResult#IN_DOUBT}. Because another listener can interrupt delivery, Pyranid also checks
 * engine transaction state after a failed operation or exposure to unguarded JDBC. Loss of the transaction without a
 * rollback notification results in {@link TransactionResult#IN_DOUBT}. Lock contention or a pending interrupt can delay the
 * check. Pyranid then refuses each step that needs it, with the driver's failure as the cause, until the check can run
 * or, outside an unguarded JDBC callback, a rollback to an existing savepoint succeeds.
 * A refusal undoes nothing: changes from a statement that already ran stay in the transaction. A successful rollback, at
 * completion or to an existing savepoint, settles the check, so Pyranid does not check before rolling back. Inside an
 * unguarded JDBC callback, managed steps after a savepoint rollback still check first. A successful completion rollback
 * also settles a check that failed in an unknown way, provided the driver's listener is installed, the transaction used
 * no unguarded JDBC handle, and no guarded {@code Statement.executeUpdate} or {@code executeLargeUpdate} of SQL text failed
 * with anything but a {@code SQLException}. A commit listener that throws an unchecked exception before Pyranid's hides the
 * commit, which SQLite can follow with a new transaction in the same call. Unless a later statement in that text fails and
 * SQLite's {@code SQLException} replaces it, it causes such a failure, so it also leaves a successful rollback
 * {@link TransactionResult#IN_DOUBT}. Pyranid checks after a rollback only to explain a failure that
 * can mean SQLite had already ended the transaction. If a wrapper hides the driver's listener, an observed
 * JDBC failure likewise blocks further work until a successful rollback to an existing savepoint or the end of
 * the transaction. A proven full rollback reports {@link TransactionResult#ROLLED_BACK}. JDBC callbacks must stop
 * using their borrowed handles when the underlying transaction ends. An unguarded handle can autocommit a subsequent
 * write, leaving the managed transaction outcome {@link TransactionResult#IN_DOUBT}. Without the driver's listener, an
 * unguarded handle can also commit and begin again unseen, so a transaction whose callback received one reports
 * {@link TransactionResult#IN_DOUBT} even after a successful completion rollback.
 *
 * @author <a href="https://www.revetkn.com">Mark Allen</a>
 * @since 1.0.0
 */
@ThreadSafe
public final class Transaction {
	@NonNull
	private static final AtomicLong ID_GENERATOR;
	@NonNull
	private static final Logger LOGGER;

	static {
		ID_GENERATOR = new AtomicLong(0);
		LOGGER = Logger.getLogger(Transaction.class.getName());
	}

	@NonNull
	private final Long id;
	@NonNull
	private final DataSource dataSource;
	@NonNull
	private final TransactionOptions transactionOptions;
	@NonNull
	private final TransactionIsolation transactionIsolation;
	@NonNull
	private final MetricsCollectorDispatcher metricsCollectorDispatcher;
	@NonNull
	private final DatabaseType databaseType;
	@NonNull
	private final List<@NonNull Consumer<? super TransactionResult>> postTransactionOperations;
	@NonNull
	private final ReentrantLock connectionLock;
	private final TransactionRetrySafety retrySafety;
	// Guarded by connectionLock. JDBC savepoints affect the whole connection, so a scoped savepoint must exclude
	// JDBC work from other participants without holding the lock while application callbacks run.
	@Nullable
	private Thread savepointScopeOwner;
	private int savepointScopeDepth;
	@NonNull
	private final AtomicBoolean rollbackOnly;
	// Lifecycle coordination never holds this lock across JDBC or application callbacks.
	private final ReentrantLock lifecycleLock;
	private volatile CompletionPhase completionPhase;
	// Set when the commit failed and its failure or SQLite shows that it did not apply.
	@NonNull
	private final AtomicBoolean commitNotApplied;
	// Set at the actual JDBC dispatch and acknowledgment boundaries, independently of completion diagnostics.
	private volatile boolean physicalCommitAttempted;
	private volatile boolean physicalCommitSucceeded;
	private volatile boolean physicalRollbackSucceeded;
	// Guarded by connectionLock. These describe the existing physical connection, never ambient work.
	@Nullable
	private Throwable firstSuspectFailure;
	@Nullable
	private SqliteRollbackMonitor sqliteRollbackMonitor;
	@Nullable
	private volatile Throwable sqliteJdbcFailure;
	// Guarded by connectionLock. Every refusal that reports a commit before completion is this one instance.
	@Nullable
	private DatabaseException sqliteCommitRefusal;
	private boolean opaqueSqliteSavepointRequired;
	// Guarded by connectionLock. SQLite's outcome is known, but Xerial left its JDBC autocommit setting false with no
	// transaction open, so cleanup must reset the connection.
	private boolean sqliteResetRequired;
	// Guarded by connectionLock. Under Xerial's explicit_readonly, a statement in a read-only transaction sets PRAGMA
	// query_only, which Xerial clears only when it upgrades a DEFERRED transaction. Track it before changing the JDBC
	// read-only setting so cleanup also handles a partially successful setter.
	private boolean sqliteQueryOnlyMayBeSet;
	// The pool already had query_only enabled. Restore it after Xerial's completion and JDBC read-only restoration.
	private boolean restoreSqliteQueryOnly;
	@Nullable
	private Throwable metadataProtectionFailure;
	private boolean completionValidationRequired;
	@NonNull
	private volatile PhysicalTransactionBeginState physicalTransactionBeginState;
	@Nullable
	private volatile Throwable physicalTransactionBeginFailure;
	private volatile boolean physicalRollbackPermitted;
	@Nullable
	private volatile Connection connection;
	@Nullable
	private volatile Boolean initialAutoCommit;
	@Nullable
	private volatile Boolean initialReadOnly;
	@Nullable
	private volatile Integer initialTransactionIsolationJdbcLevel;
	@Nullable
	private volatile Long connectionAcquiredAtNanos;
	@NonNull
	private final AtomicBoolean transactionIsolationWasChanged;
	@NonNull
	private final AtomicBoolean readOnlyWasChanged;

	Transaction(@NonNull DataSource dataSource,
								@NonNull TransactionOptions transactionOptions,
								@NonNull MetricsCollectorDispatcher metricsCollectorDispatcher,
								@NonNull DatabaseType databaseType) {
		requireNonNull(dataSource);
		requireNonNull(transactionOptions);
		requireNonNull(metricsCollectorDispatcher);
		requireNonNull(databaseType);

		this.id = generateId();
		this.dataSource = dataSource;
		this.transactionOptions = transactionOptions;
		this.transactionIsolation = transactionOptions.getIsolation();
		this.metricsCollectorDispatcher = metricsCollectorDispatcher;
		this.databaseType = databaseType;
		this.connection = null;
		this.rollbackOnly = new AtomicBoolean(false);
		this.lifecycleLock = new ReentrantLock();
		this.completionPhase = CompletionPhase.ACTIVE;
		this.commitNotApplied = new AtomicBoolean(false);
		this.physicalTransactionBeginState = PhysicalTransactionBeginState.NOT_STARTED;
		this.physicalTransactionBeginFailure = null;
		this.physicalRollbackPermitted = false;
		this.initialAutoCommit = null;
		this.initialReadOnly = null;
		this.connectionAcquiredAtNanos = null;
		this.transactionIsolationWasChanged = new AtomicBoolean(false);
		this.readOnlyWasChanged = new AtomicBoolean(false);
		this.postTransactionOperations = new CopyOnWriteArrayList();
		this.connectionLock = new ReentrantLock();
		this.retrySafety = TransactionRetrySafety.currentOrNew();
	}

	@Override
	@NonNull
	public String toString() {
		return format("%s{id=%s, transactionIsolation=%s, hasConnection=%s, isRollbackOnly=%s}",
				getClass().getSimpleName(), id(), getTransactionIsolation(), hasConnection(), isRollbackOnly());
	}

	/**
	 * Creates a transaction savepoint that can be rolled back to via {@link #rollback(Savepoint)}.
	 * <p>
	 * For most application code, prefer {@link #withSavepoint(TransactionalOperation)} or
	 * {@link #withSavepoint(ReturningTransactionalOperation)} so rollback and release cleanup are handled automatically.
	 *
	 * @return a transaction savepoint
	 * @throws IllegalStateException if this transaction has already completed or another thread owns an active savepoint scope
	 */
	@NonNull
	public Savepoint createSavepoint() {
		return new ManagedSavepoint(id(), createJdbcSavepoint());
	}

	private Savepoint createJdbcSavepoint() {
		lockConnectionInterruptibly("create a savepoint");
		boolean acquired = false;

		try {
			assertNotCompleted("create a savepoint");
			Connection connection = getConnection();
			acquired = true;
			Savepoint savepoint = connection.setSavepoint();
			getMetricsCollectorDispatcher().didCreateSavepoint(this, getDatabaseType());
			return savepoint;
		} catch (SavepointScopeConflictException e) {
			throw e;
		} catch (SQLException e) {
			DatabaseException wrapped = databaseException("Unable to create savepoint", e);
			if (acquired) recordSuspectFailure(wrapped);
			throw wrapped;
		} catch (RuntimeException | Error e) {
			if (acquired) recordSuspectFailure(e);
			throw e;
		} finally {
			getConnectionLock().unlock();
		}
	}

	/**
	 * Rolls back to the provided transaction savepoint.
	 * <p>
	 * If the rollback fails, this transaction is marked rollback-only. A later successful rollback to the same savepoint
	 * does not clear that mark. If another Pyranid transaction created the savepoint or another thread owns an active
	 * savepoint scope, this method rejects the call before rollback and leaves the rollback-only flag unchanged.
	 *
	 * @param savepoint the savepoint to roll back to
	 * @throws IllegalArgumentException if a different Pyranid transaction created the savepoint
	 * @throws IllegalStateException if this transaction has already completed or another thread owns an active savepoint scope
	 */
	public void rollback(@NonNull Savepoint savepoint) {
		requireNonNull(savepoint);
		assertNotCompleted("roll back to a savepoint");
		Savepoint jdbcSavepoint = ManagedSavepoint.unwrapFor(savepoint, id());
		boolean connectionLockAcquired = false;
		boolean acquired = false;

		try {
			lockConnectionInterruptibly("roll back to a savepoint");
			connectionLockAcquired = true;
			assertNotCompleted("roll back to a savepoint");
			Connection connection = getConnection(true);
			acquired = true;
			connection.rollback(jdbcSavepoint);
			clearSuspectFailure();
			getMetricsCollectorDispatcher().didRollbackToSavepoint(this, getDatabaseType());
		} catch (SavepointScopeConflictException e) {
			// No JDBC rollback was attempted. A caller may handle this ownership conflict and retry after the scope ends.
			throw e;
		} catch (SQLException e) {
			markRollbackOnlyIfActive();
			DatabaseException wrapped = databaseException("Unable to roll back to savepoint", e);
			DatabaseException ended = acquired ? sqliteTransactionEndedBeforeRollback(wrapped, e) : null;
			if (acquired) recordSuspectFailure(wrapped);
			throw ended == null ? wrapped : ended;
		} catch (RuntimeException | Error e) {
			markRollbackOnlyIfActive();
			if (acquired) recordSuspectFailure(e);
			throw e;
		} finally {
			if (connectionLockAcquired)
				getConnectionLock().unlock();
		}
	}

	/**
	 * Releases the provided transaction savepoint.
	 * <p>
	 * For most application code, prefer {@link #withSavepoint(TransactionalOperation)} or
	 * {@link #withSavepoint(ReturningTransactionalOperation)} so rollback and release cleanup are handled automatically.
	 *
	 * @param savepoint the savepoint to release
	 * @throws IllegalArgumentException if a different Pyranid transaction created the savepoint
	 * @throws IllegalStateException if this transaction has already completed or another thread owns an active savepoint scope
	 * @since 4.1.0
	 */
	public void releaseSavepoint(@NonNull Savepoint savepoint) {
		requireNonNull(savepoint);
		assertNotCompleted("release a savepoint");
		releaseSavepointJdbc(ManagedSavepoint.unwrapFor(savepoint, id()));
	}

	/**
	 * Performs an operation inside a transaction savepoint.
	 * <p>
	 * If {@code transactionalOperation} completes successfully, the savepoint is released when the driver supports release.
	 * If an exception bubbles out, Pyranid rolls back to the savepoint, attempts to release it, and preserves cleanup failures
	 * as suppressed exceptions on the thrown exception.
	 * If rollback cleanup fails or release cleanup reports a terminal failure, the surrounding transaction is marked
	 * rollback-only even when the caller handles the body failure.
	 * <p>
	 * Nested savepoint usage should be stack-like: finish inner savepoints before manually releasing or rolling back outer
	 * savepoints.
	 * <p>
	 * While this scope is active, only the thread running its callback may use this transaction's JDBC connection.
	 * JDBC access from other participating threads is rejected instead of waiting for the callback to finish, so it cannot
	 * be silently rolled back with this scope. Nested scopes on the same thread are supported. Other participants may
	 * resume JDBC work after this method returns or throws.
	 *
	 * @param transactionalOperation the operation to perform inside a savepoint
	 * @throws IllegalStateException if this transaction has already completed or another thread owns an active savepoint scope
	 * @since 4.1.0
	 */
	public void withSavepoint(@NonNull TransactionalOperation transactionalOperation) {
		requireNonNull(transactionalOperation);

		withSavepoint(() -> {
			transactionalOperation.perform();
			return Optional.empty();
		});
	}

	/**
	 * Performs an operation inside a transaction savepoint and optionally returns a value.
	 * <p>
	 * If {@code transactionalOperation} completes successfully, the savepoint is released when the driver supports release.
	 * If an exception bubbles out, Pyranid rolls back to the savepoint, attempts to release it, and preserves cleanup failures
	 * as suppressed exceptions on the thrown exception.
	 * If rollback cleanup fails or release cleanup reports a terminal failure, the surrounding transaction is marked
	 * rollback-only even when the caller handles the body failure.
	 * <p>
	 * Nested savepoint usage should be stack-like: finish inner savepoints before manually releasing or rolling back outer
	 * savepoints.
	 * <p>
	 * While this scope is active, only the thread running its callback may use this transaction's JDBC connection.
	 * JDBC access from other participating threads is rejected instead of waiting for the callback to finish, so it cannot
	 * be silently rolled back with this scope. Nested scopes on the same thread are supported. Other participants may
	 * resume JDBC work after this method returns or throws.
	 *
	 * @param transactionalOperation the operation to perform inside a savepoint
	 * @param <T>                    the type to be returned
	 * @return the result of the operation
	 * @throws IllegalStateException if this transaction has already completed or another thread owns an active savepoint scope
	 * @since 4.1.0
	 */
	@NonNull
	public <T> Optional<T> withSavepoint(@NonNull ReturningTransactionalOperation<? extends T> transactionalOperation) {
		requireNonNull(transactionalOperation);
		enterSavepointScope();

		try {
			Savepoint savepoint = createJdbcSavepoint();

			try {
				Optional<T> returnValue = TransactionCoordinator.callbackResult(transactionalOperation.perform());

				releaseSavepointAfterSuccess(savepoint);
				return returnValue;
			} catch (RuntimeException e) {
				cleanupSavepointAfterFailure(savepoint, e);
				throw e;
			} catch (Error e) {
				cleanupSavepointAfterFailure(savepoint, e);
				throw e;
			} catch (Throwable t) {
				RuntimeException wrapped = new RuntimeException(t);
				cleanupSavepointAfterFailure(savepoint, wrapped);
				throw wrapped;
			}
		} finally {
			exitSavepointScope();
		}
	}

	/**
	 * Should this transaction be rolled back upon completion?
	 * <p>
	 * Default value is {@code false}.
	 *
	 * @return {@code true} if this transaction should be rolled back, {@code false} otherwise
	 */
	@NonNull
	public Boolean isRollbackOnly() {
		return this.rollbackOnly.get();
	}

	/**
	 * Sets whether this transaction should be rolled back upon completion.
	 *
	 * @param rollbackOnly whether to set this transaction to be rollback-only
	 */
	public void setRollbackOnly(@NonNull Boolean rollbackOnly) {
		requireNonNull(rollbackOnly);
		this.lifecycleLock.lock();
		try {
			assertNotCompleted("set rollback-only state");
			this.rollbackOnly.set(rollbackOnly);
		} finally {
			this.lifecycleLock.unlock();
		}
	}

	/**
	 * Adds an operation to the list of operations to be executed when the transaction completes.
	 * <p>
	 * The supplied operation receives {@link TransactionResult#COMMITTED} if commit completed successfully,
	 * {@link TransactionResult#ROLLED_BACK} if Pyranid can prove that no application transaction work committed (including when
	 * a failed physical-transaction begin is discarded before application transaction work could execute), or
	 * {@link TransactionResult#IN_DOUBT} if Pyranid cannot prove the final database outcome after application transaction work
	 * could have executed. A {@code ROLLED_BACK} result therefore does not necessarily mean that Pyranid invoked the JDBC
	 * {@code rollback()} method.
	 * <p>
	 * If the operation throws, Pyranid wraps the thrown value in a {@link PostTransactionOperationException}. If another
	 * transaction or cleanup failure is already primary, the wrapper is suppressed onto that primary failure; otherwise,
	 * {@link Database#transaction(TransactionalOperation)} throws the wrapper as the primary failure.
	 *
	 * @param postTransactionOperation the post-transaction operation to add
	 */
	public void addPostTransactionOperation(@NonNull Consumer<? super TransactionResult> postTransactionOperation) {
		requireNonNull(postTransactionOperation);
		this.lifecycleLock.lock();
		try {
			assertNotCompleted("add a post-transaction operation");
			this.postTransactionOperations.add(postTransactionOperation);
		} finally {
			this.lifecycleLock.unlock();
		}
	}

	/**
	 * Removes an operation from the list of operations to be executed when the transaction completes.
	 * <p>
	 * Equality is evaluated against a snapshot of the registered operations. New operation instances added while
	 * equality is evaluated are left for a later removal call.
	 *
	 * @param postTransactionOperation the post-transaction operation to remove
	 * @return {@code true} if the post-transaction operation was removed, {@code false} otherwise
	 */
	@NonNull
	public Boolean removePostTransactionOperation(@NonNull Consumer<? super TransactionResult> postTransactionOperation) {
		requireNonNull(postTransactionOperation);
		assertNotCompleted("remove a post-transaction operation");
		Object[] snapshot = this.postTransactionOperations.toArray();
		// Consumer.equals() is application code. Match one stable snapshot outside the lifecycle lock; chasing
		// newly added operations could run forever when equals() itself registers an unrelated operation.
		for (Object candidate : snapshot) {
			if (!postTransactionOperation.equals(candidate)) continue;
			this.lifecycleLock.lock();
			try {
				assertNotCompleted("remove a post-transaction operation");
				// Another removal may have shifted or removed this occurrence. Identity lookup avoids calling
				// equals() again while locked, and preserves the order of equal or duplicate registrations.
				for (int index = 0; index < this.postTransactionOperations.size(); ++index) {
					if (this.postTransactionOperations.get(index) == candidate) {
						this.postTransactionOperations.remove(index);
						return true;
					}
				}
			} finally {
				this.lifecycleLock.unlock();
			}
		}
		this.lifecycleLock.lock();
		try {
			assertNotCompleted("remove a post-transaction operation");
			return false;
		} finally {
			this.lifecycleLock.unlock();
		}
	}

	/**
	 * Gets an unmodifiable list of post-transaction operations.
	 * <p>
	 * To manipulate the list, use {@link #addPostTransactionOperation(Consumer)} and
	 * {@link #removePostTransactionOperation(Consumer)}.
	 *
	 * @return the list of post-transaction operations
	 */
	@NonNull
	@SuppressWarnings("unchecked") // Each element accepts every TransactionResult, and the returned list cannot be modified.
	public List<@NonNull Consumer<TransactionResult>> getPostTransactionOperations() {
		return (List<@NonNull Consumer<TransactionResult>>) (List<?>) Collections.unmodifiableList(this.postTransactionOperations);
	}

	/**
	 * Get the isolation level for this transaction.
	 *
	 * @return the isolation level
	 */
	@NonNull
	public TransactionIsolation getTransactionIsolation() {
		return this.transactionIsolation;
	}

	/**
	 * Gets the options used to create this transaction.
	 *
	 * @return transaction options
	 * @since 4.2.0
	 */
	@NonNull
	public TransactionOptions getTransactionOptions() {
		return this.transactionOptions;
	}

	@NonNull
	Long id() {
		return this.id;
	}

	@NonNull
	Boolean hasConnection() {
		getConnectionLock().lock();

		try {
			return this.connection != null;
		} finally {
			getConnectionLock().unlock();
		}
	}

	@NonNull
	Boolean isOwnedBy(@NonNull DataSource dataSource) {
		requireNonNull(dataSource);
		return this.dataSource == dataSource;
	}

	void commit() {
		getConnectionLock().lock();

		try {
			throwPhysicalTransactionBeginFailureIfPresent();

			if (!hasConnection()) {
				LOGGER.finer("Transaction has no connection, so nothing to commit");
				return;
			}

			// The public connection accessor rejects COMPLETING. Internal completion owns the existing handle, so it applies
			// the savepoint-scope guard itself. Guards, validation and pre-dispatch diagnostics cannot make the commit
			// outcome uncertain because none has issued the physical commit yet.
			assertSavepointScopeAccess();
			throwMetadataProtectionFailureIfPresent();
			checkSqliteTransaction(false);
			TransactionCompletionValidation.validate(requireNonNull(this.connection), this.databaseType,
					this.firstSuspectFailure, this.completionValidationRequired);

			clearSqliteQueryOnlyIfSet();

			LOGGER.finer("Committing transaction...");

			long startTime = nanoTime();
			SqliteRollbackMonitor monitor = this.sqliteRollbackMonitor;
			SqliteRollbackMonitor.Notifications before = monitor == null ? null : monitor.notifications();

			try {
				this.physicalCommitAttempted = true;
				requireNonNull(this.connection).commit();
				this.physicalCommitSucceeded = true;
			} catch (SQLException e) {
				// Classify only the driver's original failure, before wrapping, metrics, rollback or cleanup alter it.
				SqliteRollbackMonitor.CommitFailure sqliteFailure = monitor == null
						? SqliteRollbackMonitor.CommitFailure.UNKNOWN
						: monitor.classifyCommitFailure(requireNonNull(before), e);
				if (sqliteFailure != SqliteRollbackMonitor.CommitFailure.APPLIED) {
					this.commitNotApplied.set(sqliteFailure == SqliteRollbackMonitor.CommitFailure.NOT_APPLIED
							|| TransactionCommitEvidence.provesSerializationAbort(e, this.databaseType.dialect()));
					DatabaseException wrapped = databaseException("Unable to commit transaction", e);
					getMetricsCollectorDispatcher().didFailToCommitPhysicalTransaction(this, getDatabaseType(), Duration.ofNanos(nanoTime() - startTime), wrapped);
					throw wrapped;
				}
				// SQLite committed, and Xerial's commit() then failed to begin the next transaction. Cleanup resets the connection.
				this.physicalCommitSucceeded = true;
				this.sqliteResetRequired = true;
				LOGGER.fine(() -> format("SQLite committed the transaction, and the driver then failed to begin the next one (SQLite result code %d)",
						e.getErrorCode()));
			} catch (RuntimeException | Error e) {
				getMetricsCollectorDispatcher().didFailToCommitPhysicalTransaction(this, getDatabaseType(), Duration.ofNanos(nanoTime() - startTime), e);
				throw e;
			}
			// Physical success is already durable evidence even if success instrumentation throws.
			getMetricsCollectorDispatcher().didCommitPhysicalTransaction(this, getDatabaseType(), Duration.ofNanos(nanoTime() - startTime));
			LOGGER.finer("Transaction committed.");
		} finally {
			getConnectionLock().unlock();
		}
	}

	/**
	 * Whether the commit failed without applying, so that a successful rollback leaves nothing committed: a serialization
	 * abort that the database reports only after rolling back, or on SQLite a {@code COMMIT} that left the transaction open
	 * without the commit hook firing, when the listener could not have missed an earlier commit.
	 */
	boolean didCommitFailWithoutApplying() {
		return this.commitNotApplied.get();
	}

	boolean didPhysicalCommitSucceed() {
		return this.physicalCommitSucceeded;
	}

	boolean didAttemptPhysicalCommit() {
		return this.physicalCommitAttempted;
	}

	boolean didPhysicalRollbackSucceed() {
		return this.physicalRollbackSucceeded;
	}

	void recordSuspectFailure(@NonNull Throwable failure) {
		requireNonNull(failure);
		assertConnectionLockHeld();
		if (this.connection == null || this.physicalTransactionBeginState != PhysicalTransactionBeginState.READY
				|| this.completionPhase == CompletionPhase.COMPLETED) return;
		if (this.firstSuspectFailure == null) this.firstSuspectFailure = failure;
		if (this.databaseType == DatabaseType.SQLITE) recordSqliteJdbcFailure(failure);
	}

	boolean beforeSqliteFailureDiagnostics() {
		if (this.sqliteRollbackMonitor == null) return false;
		this.sqliteRollbackMonitor.requireCheck();
		return this.sqliteJdbcFailure == null && this.sqliteRollbackMonitor.continuity() == SqliteRollbackMonitor.Continuity.USABLE;
	}

	void recordSqliteReportedFailure(Throwable failure) {
		// A diagnostic accessor on the original exception may have reentered Pyranid, performed the
		// check, and closed admission before the outer statement finished constructing this exception.
		if (this.sqliteRollbackMonitor != null && this.sqliteJdbcFailure == null
				&& this.sqliteRollbackMonitor.continuity() != SqliteRollbackMonitor.Continuity.USABLE)
			this.sqliteJdbcFailure = failure;
	}

	/**
	 * Records that a guarded {@code Statement.executeUpdate} or {@code executeLargeUpdate} of SQL text failed with anything but
	 * a {@code SQLException}, for example because a commit listener threw before Pyranid's and hid the commit. SQLite runs
	 * every statement in that text, so the same call can begin a new transaction that a check would accept.
	 */
	void recordSqliteDriverCallbackFailure() {
		if (this.sqliteRollbackMonitor != null) this.sqliteRollbackMonitor.driverCallbackFailed();
	}

	void recordSqliteJdbcFailure(Throwable failure) {
		if (this.sqliteRollbackMonitor == null) return;
		// A peer Xerial listener can replace the driver's SQLException with an unchecked failure.
		this.sqliteRollbackMonitor.requireCheck();
		if (this.sqliteJdbcFailure == null && this.sqliteRollbackMonitor.continuity() == SqliteRollbackMonitor.Continuity.USABLE) {
			this.sqliteJdbcFailure = failure;
			if (!this.sqliteRollbackMonitor.hasNativeListener()) {
				// Preserve opaque wrappers' savepoint requirement for JDBC failures. An application-only
				// exception still requires the engine check, since a listener can throw unchecked.
				this.opaqueSqliteSavepointRequired = true;
				boolean foundJdbcFailure = ThrowableGraph.inspect(failure, t -> t instanceof SQLException ? 1 : 0, 1) != 0;
				if (this.sqliteJdbcFailure == failure) this.opaqueSqliteSavepointRequired = foundJdbcFailure;
			}
		}
	}

	void requireCompletionValidation() {
		assertConnectionLockHeld();
		if (this.connection != null && this.physicalTransactionBeginState == PhysicalTransactionBeginState.READY
				&& this.completionPhase != CompletionPhase.COMPLETED)
			this.completionValidationRequired = true;
	}

	/** Uncertain internal control failures must not look like an intentional rollback-only completion. */
	void throwMetadataProtectionFailureIfPresent() {
		assertConnectionLockHeld();
		Throwable failure = this.metadataProtectionFailure;
		if (failure instanceof Error error) throw error;
		if (failure != null)
			throw TransactionCompletionValidation.metadataProtectionRefusal(failure, this.databaseType);
	}

	private void clearSuspectFailure() {
		assertConnectionLockHeld();
		this.firstSuspectFailure = null;
		this.sqliteJdbcFailure = null;
		this.opaqueSqliteSavepointRequired = false;
		if (this.sqliteRollbackMonitor != null) this.sqliteRollbackMonitor.recoveredToSavepoint();
	}

	private void assertConnectionLockHeld() {
		if (!this.connectionLock.isHeldByCurrentThread())
			throw new IllegalStateException("Transaction connection lock must be held while recording completion evidence");
	}

	void rollback() {
		getConnectionLock().lock();

		try {
			// Deliberately no savepoint-scope guard, unlike commit(): completion must always be able to discard work. A
			// rollback cannot publish another participant's partial work, and that participant's next JDBC call is rejected
			// once completion has marked this transaction completed.

			if (!hasConnection()) {
				LOGGER.finer("Transaction has no connection, so nothing to roll back");
				return;
			}

			if (!isPhysicalRollbackPermitted()) {
				LOGGER.finer("Physical transaction did not reach a state where rollback is permitted");
				return;
			}

			// SQLite accepts ROLLBACK only inside a transaction, so a successful rollback shows what a continuity check would: the
			// transaction was still open. Check only to explain a rollback that fails. Checking first could wait out a busy lock
			// again, for example on a connection that has not loaded the schema, and each failed attempt would spend its retry
			// budget twice.
			// After a commit the listener saw, the rollback below always runs. Whatever began since then is discarded, and if
			// nothing is open, the rollback's failure joins the refusal.
			boolean committedEarly = sqliteCommittedBeforeCompletion();

			if (!this.physicalCommitAttempted && !committedEarly && this.sqliteRollbackMonitor != null
					&& this.sqliteRollbackMonitor.continuity() == SqliteRollbackMonitor.Continuity.NO_TRANSACTION) {
				// An earlier check found nothing to roll back. Unless SQLite ended the transaction with nothing written, the
				// coordinator retains the unknown outcome of the original work.
				settleSqliteTransactionEndedWithNothingWritten();
				return;
			}

			if (!this.physicalCommitAttempted && !committedEarly && this.sqliteRollbackMonitor != null
					&& this.sqliteRollbackMonitor.rolledBack()) {
				// SQLite has already ended the physical transaction. Unguarded JDBC work on the same handle
				// can subsequently autocommit. A commit hook is enough to make replay unsafe, even if that
				// commit ultimately failed. A redundant JDBC rollback cannot undo such work.
				if (this.sqliteRollbackMonitor.rolledBackDuringUnguardedJdbc() || sqliteCommitMayHaveGoneUnseen())
					throw sqliteRefusal("Cannot establish that no work committed on the SQLite transaction connection");
				return;
			}

			clearSqliteQueryOnlyIfSet();

			LOGGER.finer("Rolling back transaction...");

			long startTime = nanoTime();
			SqliteRollbackMonitor monitor = this.sqliteRollbackMonitor;
			SqliteRollbackMonitor.Notifications before = monitor == null ? null : monitor.notifications();

			try {
				requireNonNull(this.connection).rollback();
				this.physicalRollbackSucceeded = true;
				if (monitor != null) monitor.settleAfterCompletionRollback();
			} catch (SQLException e) {
				if (monitor != null && monitor.rolledBackSince(requireNonNull(before))) {
					// SQLite calls the rollback hook only from a rollback, and Xerial's rollback() begins the next transaction only
					// after ROLLBACK succeeds, so the ROLLBACK applied and that begin failed. Cleanup resets the connection.
					this.physicalRollbackSucceeded = true;
					this.sqliteResetRequired = true;
					monitor.settleAfterCompletionRollback();
					LOGGER.fine(() -> format("SQLite rolled back the transaction, and the driver then failed to begin the next one (SQLite result code %d)",
							e.getErrorCode()));
				} else {
					DatabaseException wrapped = databaseException("Unable to roll back transaction", e);
					getMetricsCollectorDispatcher().didFailToRollbackPhysicalTransaction(this, getDatabaseType(), Duration.ofNanos(nanoTime() - startTime), wrapped);
					if (sqliteCommittedBeforeCompletion()) {
						// Nothing may be left to roll back, and the commit already explains the outcome.
						DatabaseException refusal = uncertainSqliteRefusal();
						refusal.addSuppressed(wrapped);
						throw refusal;
					}
					if (sqliteTransactionEndedBefore(e)) {
						// The rollback found nothing to roll back. If nothing was written either, the outcome is known.
						if (settleSqliteTransactionEndedWithNothingWritten()) return;
						DatabaseException refusal = uncertainSqliteRefusal();
						refusal.addSuppressed(wrapped);
						throw refusal;
					}
					throw wrapped;
				}
			} catch (RuntimeException | Error e) {
				getMetricsCollectorDispatcher().didFailToRollbackPhysicalTransaction(this, getDatabaseType(), Duration.ofNanos(nanoTime() - startTime), e);
				if (e instanceof RuntimeException && sqliteCommittedBeforeCompletion()) {
					// A listener or wrapper failure does not change what committed, as with a driver failure above.
					DatabaseException refusal = uncertainSqliteRefusal();
					refusal.addSuppressed(e);
					throw refusal;
				}
				throw e;
			}
			getMetricsCollectorDispatcher().didRollbackPhysicalTransaction(this, getDatabaseType(), Duration.ofNanos(nanoTime() - startTime));
			LOGGER.finer("Transaction rolled back.");

			// The rollback discarded only what was still open, so report why it cannot show that nothing committed. A check that
			// failed has already been reported by the steps it refused.
			if (sqliteCommittedBeforeCompletion() || (sqliteCommitMayHaveGoneUnseen()
					&& requireNonNull(this.sqliteRollbackMonitor).continuity() == SqliteRollbackMonitor.Continuity.USABLE))
				throw uncertainSqliteRefusal();
		} finally {
			getConnectionLock().unlock();
		}
	}

	/**
	 * The connection associated with this transaction.
	 * <p>
	 * If no connection is associated yet, we ask the {@link DataSource} for one.
	 *
	 * @return The connection associated with this transaction.
	 * @throws DatabaseException if unable to acquire a connection.
	 */
	@NonNull
	Connection getConnection() {
		return getConnection(false);
	}

	private Connection getConnection(boolean recoveringToSavepoint) {
		lockConnectionInterruptibly("get the transaction connection");

		try {
			assertNotCompleted("get the transaction connection");
			assertSavepointScopeAccess();

			if (this.physicalTransactionBeginState == PhysicalTransactionBeginState.READY) {
				checkSqliteTransaction(recoveringToSavepoint);
				return requireNonNull(this.connection);
			}

			throwPhysicalTransactionBeginFailureIfPresent();

			if (this.physicalTransactionBeginState == PhysicalTransactionBeginState.STARTING)
				throw new IllegalStateException("Physical transaction begin is already in progress");

			this.physicalTransactionBeginState = PhysicalTransactionBeginState.STARTING;

			try {
				return beginPhysicalTransaction();
			} catch (RuntimeException failure) {
				RuntimeException normalizedFailure = failure instanceof DatabaseException
						? failure
						: databaseException("Unable to begin physical transaction", failure);
				this.physicalTransactionBeginFailure = normalizedFailure;
				this.physicalTransactionBeginState = PhysicalTransactionBeginState.FAILED;
				throw normalizedFailure;
			} catch (Error failure) {
				this.physicalTransactionBeginFailure = failure;
				this.physicalTransactionBeginState = PhysicalTransactionBeginState.FAILED;
				throw failure;
			}
		} finally {
			getConnectionLock().unlock();
		}
	}

	void checkSqliteExecutionFallback(Throwable failure) {
		if (this.sqliteRollbackMonitor != null) {
			// An unsupported JDBC method may fall back after checking the engine, even on an opaque wrapper.
			if (this.sqliteRollbackMonitor.hasNativeListener())
				recordSqliteJdbcFailure(failure);
			else
				this.sqliteRollbackMonitor.requireCheck();
			checkSqliteTransaction();
		}
	}

	void checkSqliteTransaction() {
		checkSqliteTransaction(false);
	}

	private void checkSqliteTransaction(boolean recoveringToSavepoint) {
		if (this.sqliteRollbackMonitor == null) return;
		// SQLite accepts a rollback to a savepoint only inside the transaction that holds it, so a successful one shows what a
		// check would. Recovery therefore acts on what earlier checks found and checks only if the rollback fails.
		// A commit the listener saw ended the transaction and every savepoint in it, so no step, savepoint recovery included,
		// can continue it, and no check can tell more. A rollback or failed check seen since does not change what committed.
		if (sqliteCommittedBeforeCompletion()) throw uncertainSqliteRefusal();
		SqliteRollbackMonitor.Continuity continuity = recoveringToSavepoint
				? this.sqliteRollbackMonitor.continuity()
				: this.sqliteRollbackMonitor.checkContinuity();
		if (continuity == SqliteRollbackMonitor.Continuity.PENDING) {
			throw pendingSqliteRefusal();
		} else if (continuity != SqliteRollbackMonitor.Continuity.USABLE) {
			// A successful rollback to an existing savepoint can establish continuity after a failed check.
			if (!recoveringToSavepoint || continuity == SqliteRollbackMonitor.Continuity.NO_TRANSACTION)
				throw uncertainSqliteRefusal();
		} else if (this.sqliteRollbackMonitor.rolledBack()) {
			throw sqliteRefusal("SQLite rolled back the transaction before completion");
		} else if (this.opaqueSqliteSavepointRequired) {
			if (!recoveringToSavepoint)
				throw sqliteRefusal("Cannot verify SQLite transaction continuity after a JDBC failure");
		} else if (!recoveringToSavepoint) {
			// Recovery has not checked, so it keeps the failure until the rollback succeeds or a check explains why it failed.
			this.sqliteJdbcFailure = null;
		}
	}

	/**
	 * SQLite rejects {@code ROLLBACK} and {@code ROLLBACK TO} outside a transaction. After either fails in a way that can mean
	 * the transaction was gone, checks whether SQLite had already ended it, unless an earlier check already recorded a result.
	 * If SQLite had, returns the refusal that says so, with the rollback failure suppressed. Like any check, this one can wait
	 * out a busy lock if SQLite must first load the schema.
	 */
	@Nullable
	private DatabaseException sqliteTransactionEndedBeforeRollback(@NonNull DatabaseException rollbackFailure,
																																 @NonNull SQLException failure) {
		if (!sqliteTransactionEndedBefore(failure)) return null;
		DatabaseException refusal = uncertainSqliteRefusal();
		refusal.addSuppressed(rollbackFailure);
		return refusal;
	}

	/** Whether a check after a failed {@code ROLLBACK} or {@code ROLLBACK TO} finds that SQLite had already ended the transaction. */
	private boolean sqliteTransactionEndedBefore(@NonNull SQLException failure) {
		SqliteRollbackMonitor monitor = this.sqliteRollbackMonitor;
		// After a commit attempt, a missing transaction can mean the commit went through.
		if (monitor == null || this.physicalCommitAttempted) return false;
		monitor.requireCheck();
		// Xerial's rollback() begins the next transaction after ROLLBACK succeeds. A lock or interrupt that fails that BEGIN
		// leaves no transaction, and a check would then blame SQLite for ending the one the rollback itself ended.
		if (!SqliteRollbackMonitor.mayReportMissingTransaction(failure)) return false;
		return monitor.checkContinuity() == SqliteRollbackMonitor.Continuity.NO_TRANSACTION;
	}

	/**
	 * Under Xerial's {@code explicit_readonly}, a read-only connection makes Xerial turn on SQLite's {@code query_only} at
	 * the transaction's first statement, and it stays on: see {@link SqliteTransactionReset#setQueryOnly(Connection, boolean)}.
	 * Xerial's {@code commit()} and {@code rollback()} then fail to begin the next transaction under an {@code IMMEDIATE} or
	 * {@code EXCLUSIVE} {@code transaction_mode}, after completing this one, so turn it off first. It is turned off before
	 * the completion, not after, because nothing then runs before the completion's own statement. If this fails, the
	 * completion still runs, and cleanup tries again before it restores the read-only setting.
	 */
	private void clearSqliteQueryOnlyIfSet() {
		if (!this.sqliteQueryOnlyMayBeSet) return;
		try {
			SqliteTransactionReset.setQueryOnly(requireNonNull(this.connection), false);
			this.sqliteQueryOnlyMayBeSet = false;
		} catch (SQLException | RuntimeException e) {
			LOGGER.fine("Unable to turn off SQLite's query_only setting before completion; cleanup tries again");
		}
	}

	/**
	 * At completion, after a check found that SQLite had ended the transaction, settles the outcome as rolled back if the
	 * listener shows that nothing was written: see {@link SqliteRollbackMonitor#endedWithNothingWritten()}. Under
	 * {@code explicit_readonly}, Xerial ends a {@code DEFERRED} transaction at its first read-write statement and begins
	 * again with {@code BEGIN IMMEDIATE}, which can fail on another connection's lock. Xerial's JDBC autocommit setting is
	 * then still false, so cleanup resets the connection.
	 */
	private boolean settleSqliteTransactionEndedWithNothingWritten() {
		SqliteRollbackMonitor monitor = this.sqliteRollbackMonitor;
		if (monitor == null || this.physicalCommitAttempted || !monitor.endedWithNothingWritten()) return false;
		monitor.settleEndedWithNothingWritten();
		this.sqliteResetRequired = true;
		LOGGER.fine("SQLite ended the transaction with nothing written, so nothing committed");
		return true;
	}

	boolean sqliteOutcomeUncertain() {
		return this.sqliteRollbackMonitor != null && (this.sqliteRollbackMonitor.continuity() != SqliteRollbackMonitor.Continuity.USABLE
				|| sqliteCommittedBeforeCompletion() || sqliteCommitMayHaveGoneUnseen());
	}

	/**
	 * Whether the listener saw a commit before Pyranid sent its own. That commit ended the managed transaction, so its work up
	 * to then has committed, whatever the completion does.
	 */
	private boolean sqliteCommittedBeforeCompletion() {
		return this.sqliteRollbackMonitor != null && !this.physicalCommitAttempted && this.sqliteRollbackMonitor.commitObserved();
	}

	/**
	 * Whether a commit could have escaped the listener, so a rollback cannot show that nothing committed. A commit Pyranid
	 * sends itself settles the outcome either way.
	 */
	private boolean sqliteCommitMayHaveGoneUnseen() {
		return this.sqliteRollbackMonitor != null && !this.physicalCommitAttempted && this.sqliteRollbackMonitor.commitMayHaveGoneUnseen();
	}

	DatabaseException uncertainSqliteRefusal() {
		SqliteRollbackMonitor monitor = requireNonNull(this.sqliteRollbackMonitor);
		boolean committed = sqliteCommittedBeforeCompletion();
		// Each refused step, the refused commit and the completion rollback report the same commit, so they throw one
		// refusal. The completion then neither suppresses it onto itself nor loses it under an unrelated failure.
		if (committed && this.sqliteCommitRefusal != null) return this.sqliteCommitRefusal;
		String message;
		if (committed) message = "SQLite committed the transaction before completion";
		else if (monitor.continuity() == SqliteRollbackMonitor.Continuity.NO_TRANSACTION) message = "SQLite ended the transaction before completion";
		else if (monitor.continuity() == SqliteRollbackMonitor.Continuity.INCONCLUSIVE) message = "Cannot verify SQLite transaction continuity";
		else message = "Cannot establish that no work committed on the SQLite transaction connection";
		DatabaseException refusal = sqliteRefusal(message);
		Throwable checkFailure = monitor.checkFailure();
		if (checkFailure != null && checkFailure != this.sqliteJdbcFailure) refusal.addSuppressed(checkFailure);
		if (committed) this.sqliteCommitRefusal = refusal;
		return refusal;
	}

	private DatabaseException pendingSqliteRefusal() {
		// Classify the refusal by the condition that blocked the check, so a lock still reports as transient. The refusal
		// can arrive after the current statement ran, for example before its next row. It undoes nothing.
		SQLException blocked = requireNonNull(requireNonNull(this.sqliteRollbackMonitor).pendingFailure());
		DatabaseException refusal = DatabaseException.wrapSafely(
				"Cannot verify SQLite transaction continuity until the lock or interrupt clears", blocked,
				this.databaseType.dialect(), null);
		Throwable original = this.sqliteJdbcFailure;
		if (original != null) refusal.addSuppressed(original);
		return refusal;
	}

	private DatabaseException sqliteRefusal(String message) {
		Throwable cause = this.sqliteJdbcFailure;
		return cause == null ? new DatabaseException(message)
				: DatabaseException.wrapSafely(message, cause, this.databaseType.dialect(), null);
	}

	void beginUnguardedJdbc() {
		if (this.sqliteRollbackMonitor != null) this.sqliteRollbackMonitor.beginUnguardedJdbc();
	}

	void finishedUnguardedJdbc() {
		if (this.sqliteRollbackMonitor != null) this.sqliteRollbackMonitor.finishedUnguardedJdbc();
	}

	boolean requiresDiscardAfterSqliteRollback() {
		// Xerial's JDBC autocommit setting can still be false after SQLite ended the transaction.
		return sqliteOutcomeUncertain() || this.sqliteResetRequired || (this.sqliteRollbackMonitor != null
				&& this.sqliteRollbackMonitor.rolledBack() && !this.physicalRollbackSucceeded);
	}

	/**
	 * Xerial keeps a transaction open whenever its JDBC autocommit setting is false, so a connection acquired with the setting
	 * already false should hold one. If SQLite has none, the transaction would never begin, and each statement would commit
	 * on its own. Whoever returned the connection left it so, and this transaction refuses it rather than repair it unseen.
	 * Cleanup then resets the connection, as for any failed begin.
	 */
	private void checkSqliteTransactionAtBegin() {
		SqliteRollbackMonitor.Probe probe = requireNonNull(this.sqliteRollbackMonitor).probeEngine();
		if (probe.continuity() == SqliteRollbackMonitor.Continuity.USABLE) return;
		if (probe.continuity() == SqliteRollbackMonitor.Continuity.NO_TRANSACTION)
			throw new DatabaseException("SQLite has no transaction open on a connection acquired with autocommit disabled");
		Throwable failure = probe.failure();
		String message = "Cannot verify that SQLite has a transaction open on a connection acquired with autocommit disabled";
		throw failure == null ? new DatabaseException(message)
				: DatabaseException.wrapSafely(message, failure, this.databaseType.dialect(), null);
	}

	/**
	 * Resets a SQLite connection that cleanup would otherwise discard, or throws. Xerial's {@code abort} does nothing, so a
	 * discarded connection goes back to its pool as it is. After SQLite ends a transaction on its own, or Xerial fails to
	 * begin the next one after a commit, a rollback or {@code setAutoCommit(false)}, Xerial's JDBC autocommit setting is false
	 * but SQLite has no transaction open. A pool that sends a rollback, as HikariCP does after a statement such as a query,
	 * then gets SQLite's refusal and returns the connection as it is, so the next transaction on it would never begin and
	 * each of its statements would commit on its own.
	 * <p>
	 * This rolls back whatever is still open, as closing the connection would, and while the setting is false begins an
	 * empty {@code DEFERRED} transaction, as Xerial keeps one open whenever it is. Restoring autocommit commits that
	 * transaction. On a connection acquired with autocommit disabled, cleanup sets it to false again instead, so a pool that
	 * tracks the setting restores its own. See {@link SqliteTransactionReset}.
	 */
	void resetSqliteTransactionState() {
		getConnectionLock().lock();

		try {
			Connection connection = this.connection;
			if (connection == null) return;
			try {
				SqliteTransactionReset.reset(connection);
			} catch (SQLException e) {
				throw databaseException("Unable to reset the SQLite connection's transaction state", e);
			}
		} finally {
			getConnectionLock().unlock();
		}
	}

	void detachSqliteRollbackMonitor() throws SQLException {
		if (this.sqliteRollbackMonitor != null) {
			SqliteRollbackMonitor monitor = this.sqliteRollbackMonitor;
			this.sqliteRollbackMonitor = null;
			monitor.detach();
		}
	}

	@NonNull
	private Connection beginPhysicalTransaction() {
		long startTime = nanoTime();
		getMetricsCollectorDispatcher().willAcquireTransactionConnection(this, getDatabaseType());
		MetricsCollector.PhysicalTransactionBeginFailurePhase phase = MetricsCollector.PhysicalTransactionBeginFailurePhase.ACQUIRE_CONNECTION;
		try {

			try {
				Connection candidate = getDataSource().getConnection();
				TransactionCoordinator.assertIndependentConnection(this, candidate);
				this.connection = candidate;
			} catch (SQLException e) {
				DatabaseException wrapped = databaseException("Unable to acquire database connection", e);
				throw wrapped;
			}

			this.connectionAcquiredAtNanos = nanoTime();
			getMetricsCollectorDispatcher().didAcquireTransactionConnection(this, getDatabaseType(), Duration.ofNanos(this.connectionAcquiredAtNanos - startTime));

			if (this.databaseType == DatabaseType.SQLITE) {
				phase = MetricsCollector.PhysicalTransactionBeginFailurePhase.INSTALL_SQLITE_ROLLBACK_LISTENER;
				try {
					this.sqliteRollbackMonitor = SqliteRollbackMonitor.prepare(this.connection);
					this.sqliteRollbackMonitor.install();
				} catch (SQLException failure) {
					throw databaseException("Unable to observe SQLite transaction rollbacks", failure);
				}
			}

			// Keep track of the initial setting for autocommit since it might need to get changed from "true" to "false" for
			// the duration of the transaction and then back to "true" post-transaction.
			phase = MetricsCollector.PhysicalTransactionBeginFailurePhase.READ_INITIAL_AUTOCOMMIT;
			try {
				this.initialAutoCommit = this.connection.getAutoCommit();
			} catch (SQLException e) {
				DatabaseException wrapped = databaseException("Unable to determine database connection autocommit setting", e);
				throw wrapped;
			}

			if (!this.initialAutoCommit && this.sqliteRollbackMonitor != null) {
				phase = MetricsCollector.PhysicalTransactionBeginFailurePhase.CHECK_SQLITE_TRANSACTION;
				checkSqliteTransactionAtBegin();
			} else if (this.sqliteRollbackMonitor != null) {
				// No transaction is open, so Xerial's record that a statement ran in one is left from a statement in autocommit
				// mode, such as a pool's validation query. Under explicit_readonly it would refuse the read-only setting and the
				// upgrade of a DEFERRED transaction at its first read-write statement.
				try {
					SqliteTransactionReset.clearStatementRecord(this.connection);
				} catch (SQLException e) {
					throw databaseException("Unable to clear the SQLite driver's statement record", e);
				}
			}

			this.physicalRollbackPermitted = !this.initialAutoCommit;

			// Track initial isolation
			phase = MetricsCollector.PhysicalTransactionBeginFailurePhase.READ_INITIAL_ISOLATION;
			try {
				this.initialTransactionIsolationJdbcLevel = this.connection.getTransactionIsolation();
			} catch (SQLException e) {
				DatabaseException wrapped = databaseException("Unable to determine database connection transaction isolation", e);
				throw wrapped;
			}

			phase = MetricsCollector.PhysicalTransactionBeginFailurePhase.READ_INITIAL_READ_ONLY;
			try {
				this.initialReadOnly = this.connection.isReadOnly();
			} catch (SQLException e) {
				DatabaseException wrapped = databaseException("Unable to determine database connection read-only setting", e);
				throw wrapped;
			}

			Boolean desiredReadOnly = getTransactionOptions().getReadOnly().orElse(null);

			// Snapshot the engine flag before even setReadOnly: a wrapper may apply the setting immediately. Xerial
			// instead sets query_only at the first JDBC statement in a read-only transaction under explicit_readonly.
			if (this.sqliteRollbackMonitor != null
					&& Boolean.TRUE.equals(desiredReadOnly != null ? desiredReadOnly : this.initialReadOnly)) {
				try {
					this.restoreSqliteQueryOnly = SqliteTransactionReset.readQueryOnly(this.connection, this.initialAutoCommit);
					this.sqliteQueryOnlyMayBeSet = true;
				} catch (SQLException e) {
					throw databaseException("Unable to determine SQLite's initial query_only setting", e);
				}
			}

			if (desiredReadOnly != null && !desiredReadOnly.equals(this.initialReadOnly)) {
				phase = MetricsCollector.PhysicalTransactionBeginFailurePhase.SET_READ_ONLY;
				try {
					// A SQLite wrapper can apply both read-only settings before reporting a failure.
					if (this.sqliteQueryOnlyMayBeSet) this.readOnlyWasChanged.set(true);
					this.connection.setReadOnly(desiredReadOnly);
					this.readOnlyWasChanged.set(true);
				} catch (SQLException e) {
					DatabaseException wrapped = databaseException(format("Unable to set database connection read-only value to '%s'", desiredReadOnly), e);
					throw wrapped;
				}
			}

			// Immediately flip autocommit to false if needed...if initially true, it will get set back to true by Database at
			// the end of the transaction
			if (this.initialAutoCommit) {
				phase = MetricsCollector.PhysicalTransactionBeginFailurePhase.SET_AUTOCOMMIT_FALSE;
				setAutoCommit(false);
				this.physicalRollbackPermitted = true;
			}

			// Apply requested isolation if not DEFAULT and different from current
			TransactionIsolation desiredTransactionIsolation = getTransactionIsolation();

			if (desiredTransactionIsolation != TransactionIsolation.DEFAULT) {
				// Safe; only DEFAULT has a null value
				int desiredJdbcLevel = desiredTransactionIsolation.getJdbcLevel().get();
				// Apply only if different from current (or current unknown)
				if (this.initialTransactionIsolationJdbcLevel == null || this.initialTransactionIsolationJdbcLevel.intValue() != desiredJdbcLevel) {
					phase = MetricsCollector.PhysicalTransactionBeginFailurePhase.SET_ISOLATION;
					try {
						// In the future, we might check supportsTransactionIsolationLevel via DatabaseMetaData first.
						// Probably want to calculate that at Database init time and cache it off
						this.connection.setTransactionIsolation(desiredJdbcLevel);
						this.transactionIsolationWasChanged.set(true);
					} catch (SQLException e) {
						DatabaseException wrapped = databaseException(format("Unable to set transaction isolation to %s", desiredTransactionIsolation.name()), e);
						throw wrapped;
					}
				}
			}

			this.physicalTransactionBeginState = PhysicalTransactionBeginState.READY;
			getMetricsCollectorDispatcher().didBeginPhysicalTransaction(this, getTransactionIsolation(), getDatabaseType());
			return requireNonNull(this.connection);
		} catch (RuntimeException | Error failure) {
			if (phase == MetricsCollector.PhysicalTransactionBeginFailurePhase.ACQUIRE_CONNECTION)
				getMetricsCollectorDispatcher().didFailToAcquireTransactionConnection(this, getDatabaseType(),
						Duration.ofNanos(nanoTime() - startTime), failure);
			getMetricsCollectorDispatcher().didFailToBeginPhysicalTransaction(this, getTransactionIsolation(),
					phase, getDatabaseType(), failure);
			throw failure;
		}
	}

	boolean didPhysicalTransactionBeginFail() {
		return this.physicalTransactionBeginState == PhysicalTransactionBeginState.FAILED;
	}

	boolean couldApplicationWorkHaveExecuted() {
		return didPhysicalTransactionBeginSuccessfully();
	}

	boolean didPhysicalTransactionBeginSuccessfully() {
		return this.physicalTransactionBeginState == PhysicalTransactionBeginState.READY;
	}

	boolean isPhysicalRollbackPermitted() {
		return this.physicalRollbackPermitted;
	}

	void throwPhysicalTransactionBeginFailureIfPresent() {
		if (!didPhysicalTransactionBeginFail())
			return;

		Throwable failure = requireNonNull(this.physicalTransactionBeginFailure);

		if (failure instanceof RuntimeException runtimeException)
			throw runtimeException;

		if (failure instanceof Error error)
			throw error;

		throw new AssertionError("Unexpected checked physical transaction begin failure", failure);
	}

	void setAutoCommit(@NonNull Boolean autoCommit) {
		requireNonNull(autoCommit);

		getConnectionLock().lock();

		try {
			Connection connection = this.connection;

			if (connection == null)
				throw databaseException("Transaction has no connection", null);

			try {
				connection.setAutoCommit(autoCommit);
			} catch (SQLException e) {
				throw databaseException(format("Unable to set database connection autocommit value to '%s'", autoCommit), e);
			}
		} finally {
			getConnectionLock().unlock();
		}
	}

	void restoreTransactionIsolationIfNeeded() {
		getConnectionLock().lock();

		try {
			if (this.connection == null)
				return;

			Integer initialTransactionIsolationJdbcLevel = getInitialTransactionIsolationJdbcLevel().orElse(null);

			if (getTransactionIsolationWasChanged() && initialTransactionIsolationJdbcLevel != null) {
				try {
					this.connection.setTransactionIsolation(initialTransactionIsolationJdbcLevel.intValue());
				} catch (SQLException e) {
					throw databaseException("Unable to restore original transaction isolation", e);
				} finally {
					this.transactionIsolationWasChanged.set(false);
				}
			}
		} finally {
			getConnectionLock().unlock();
		}
	}

	void restoreReadOnlyIfNeeded() {
		getConnectionLock().lock();

		try {
			if (this.connection == null)
				return;

			Boolean initialReadOnly = getInitialReadOnly().orElse(null);
			boolean restore = getReadOnlyWasChanged() && initialReadOnly != null;

			// The completion turns off SQLite's query_only first, but returns early when SQLite already ended the
			// transaction, and a failure there is only logged. Xerial refuses the read-only setting while it is on.
			if (this.sqliteQueryOnlyMayBeSet) {
				try {
					SqliteTransactionReset.setQueryOnly(this.connection, false);
					this.sqliteQueryOnlyMayBeSet = false;
				} catch (SQLException e) {
					if (restore) this.readOnlyWasChanged.set(false);
					throw databaseException(restore ? "Unable to restore original read-only setting"
							: "Unable to turn off SQLite's query_only setting", e);
				}
			}

			if (restore) {
				try {
					this.connection.setReadOnly(initialReadOnly);
				} catch (SQLException e) {
					throw databaseException("Unable to restore original read-only setting", e);
				} finally {
					this.readOnlyWasChanged.set(false);
				}
			}
			if (this.restoreSqliteQueryOnly) {
				try {
					SqliteTransactionReset.setQueryOnly(this.connection, true);
					this.restoreSqliteQueryOnly = false;
				} catch (SQLException e) {
					throw databaseException("Unable to restore SQLite's original query_only setting", e);
				}
			}
		} finally {
			getConnectionLock().unlock();
		}
	}

	@NonNull
	Long generateId() {
		return ID_GENERATOR.incrementAndGet();
	}

	@NonNull
	Optional<Boolean> getInitialAutoCommit() {
		return Optional.ofNullable(this.initialAutoCommit);
	}

	@NonNull
	Optional<Boolean> getInitialReadOnly() {
		return Optional.ofNullable(this.initialReadOnly);
	}

	@NonNull
	DataSource getDataSource() {
		return this.dataSource;
	}

	@NonNull
	private Optional<Integer> getInitialTransactionIsolationJdbcLevel() {
		return Optional.ofNullable(this.initialTransactionIsolationJdbcLevel);
	}

	@NonNull
	private Boolean getTransactionIsolationWasChanged() {
		return this.transactionIsolationWasChanged.get();
	}

	@NonNull
	private Boolean getReadOnlyWasChanged() {
		return this.readOnlyWasChanged.get();
	}

	TransactionRetrySafety retrySafety() {
		return this.retrySafety;
	}

	@NonNull
	ReentrantLock getConnectionLock() {
		return this.connectionLock;
	}

	@NonNull
	Optional<Connection> getExistingConnection() {
		getConnectionLock().lock();

		try {
			return Optional.ofNullable(this.connection);
		} finally {
			getConnectionLock().unlock();
		}
	}

	/** A volatile identity snapshot avoids acquiring an enclosing transaction's JDBC lock during begin. */
	boolean hasExistingConnectionIdentity(Connection candidate) {
		return candidate != null && this.connection == candidate;
	}

	void clearConnection() {
		getConnectionLock().lock();

		try {
			this.connection = null;
		} finally {
			getConnectionLock().unlock();
		}
	}

	void beginCompletion() {
		this.lifecycleLock.lock();
		try {
			if (this.completionPhase == CompletionPhase.ACTIVE)
				this.completionPhase = CompletionPhase.COMPLETING;
		} finally {
			this.lifecycleLock.unlock();
		}
	}

	void markCompleted() {
		this.connectionLock.lock();
		try {
			this.lifecycleLock.lock();
			try {
				this.completionPhase = CompletionPhase.COMPLETED;
				this.firstSuspectFailure = null;
				this.sqliteJdbcFailure = null;
				this.metadataProtectionFailure = null;
				this.completionValidationRequired = false;
			} finally {
				this.lifecycleLock.unlock();
			}
		} finally {
			this.connectionLock.unlock();
		}
	}

	void assertCanParticipate() {
		this.lifecycleLock.lock();
		try {
			assertNotCompleted("participate");
		} finally {
			this.lifecycleLock.unlock();
		}
	}

	@NonNull
	Boolean isCompleted() {
		return this.completionPhase == CompletionPhase.COMPLETED;
	}

	private void markRollbackOnlyIfActive() {
		this.lifecycleLock.lock();
		try {
			if (this.completionPhase == CompletionPhase.ACTIVE)
				this.rollbackOnly.set(true);
		} finally {
			this.lifecycleLock.unlock();
		}
	}

	/** An uncertain internal control operation fences only its physical owner, with a visible failure. */
	static void recordMetadataProtectionFailure(Connection failedConnection, Throwable failure) {
		recordMetadataProtectionFailure(failedConnection, failure, true);
	}

	/** A provably rejected control operation retains ordinary, recoverable statement-failure evidence. */
	static void recordMetadataProtectionRejection(Connection failedConnection, Throwable failure) {
		recordMetadataProtectionFailure(failedConnection, failure, false);
	}

	private static void recordMetadataProtectionFailure(Connection failedConnection, Throwable failure, boolean uncertain) {
		requireNonNull(failedConnection);
		requireNonNull(failure);
		Deque<Transaction> stack = TransactionCoordinator.TRANSACTION_STACK_HOLDER.get();
		if (stack == null) return;
		Set<Transaction> visited = Collections.newSetFromMap(new IdentityHashMap<>());
		for (Transaction transaction : stack) {
			if (visited.add(transaction) && transaction.connection == failedConnection
					&& transaction.connectionLock.isHeldByCurrentThread()) {
				transaction.recordSuspectFailure(failure);
				transaction.requireCompletionValidation();
				if (uncertain && transaction.physicalTransactionBeginState == PhysicalTransactionBeginState.READY
						&& transaction.completionPhase != CompletionPhase.COMPLETED && transaction.metadataProtectionFailure == null)
					transaction.metadataProtectionFailure = failure;
			}
		}
	}


	/** An admitted savepoint cleanup can fail while completion waits for its connection lease. */
	private void markRollbackOnlyForCleanupFailure() {
		this.lifecycleLock.lock();
		try {
			if (this.completionPhase != CompletionPhase.COMPLETED)
				this.rollbackOnly.set(true);
		} finally {
			this.lifecycleLock.unlock();
		}
	}

	private void enterSavepointScope() {
		lockConnectionInterruptibly("run a savepoint operation");

		try {
			assertNotCompleted("run a savepoint operation");
			assertSavepointScopeAccess();
			this.savepointScopeOwner = Thread.currentThread();
			++this.savepointScopeDepth;
		} finally {
			getConnectionLock().unlock();
		}
	}

	private void exitSavepointScope() {
		// Cleanup must release ownership even when the callback left the current thread interrupted.
		getConnectionLock().lock();

		try {
			if (--this.savepointScopeDepth == 0)
				this.savepointScopeOwner = null;
		} finally {
			getConnectionLock().unlock();
		}
	}

	private void assertSavepointScopeAccess() {
		if (this.savepointScopeOwner != null && this.savepointScopeOwner != Thread.currentThread())
			throw new SavepointScopeConflictException(format(
					"Transaction %s has an active savepoint scope on another thread; JDBC work must wait until that scope finishes", id()));
	}

	private void releaseSavepointAfterSuccess(@NonNull Savepoint savepoint) {
		requireNonNull(savepoint);
		lockConnectionInterruptibly("release a savepoint");
		boolean acquired = false;

		try {
			Connection connection = getConnection();
			acquired = true;
			connection.releaseSavepoint(savepoint);
			getMetricsCollectorDispatcher().didReleaseSavepoint(this, getDatabaseType());
		} catch (SQLFeatureNotSupportedException e) {
			if (JdbcFallbacks.isTerminal(e)) {
				DatabaseException wrapped = databaseException("Unable to release savepoint", e);
				if (acquired) recordSuspectFailure(wrapped);
				throw wrapped;
			}
			// Some drivers support rollback-to-savepoint but not release; successful closures should still succeed.
		} catch (SQLException e) {
			DatabaseException wrapped = databaseException("Unable to release savepoint", e);
			if (acquired) recordSuspectFailure(wrapped);
			throw wrapped;
		} catch (RuntimeException | Error failure) {
			if (acquired) recordSuspectFailure(failure);
			throw failure;
		} finally {
			getConnectionLock().unlock();
		}
	}

	private void cleanupSavepointAfterFailure(@NonNull Savepoint savepoint,
																						@NonNull Throwable primary) {
		requireNonNull(savepoint);
		requireNonNull(primary);

		boolean rollbackConnectionLockAcquired = false;
		boolean rollbackConnectionAcquired = false;

		try {
			lockConnectionInterruptibly("roll back to a savepoint");
			rollbackConnectionLockAcquired = true;
			Connection connection = getConnection(true);
			rollbackConnectionAcquired = true;
			connection.rollback(savepoint);
			clearSuspectFailure();
			getMetricsCollectorDispatcher().didRollbackToSavepoint(this, getDatabaseType());
		} catch (Throwable rollbackException) {
			markRollbackOnlyForCleanupFailure();
			DatabaseException wrapped = databaseException("Unable to roll back to savepoint", rollbackException);
			DatabaseException ended = rollbackConnectionAcquired && rollbackException instanceof SQLException failure
					? sqliteTransactionEndedBeforeRollback(wrapped, failure) : null;
			if (rollbackConnectionAcquired) recordSuspectFailure(wrapped);
			if (primary != rollbackException)
				Database.appendCleanupFailure(primary, ended == null ? wrapped : ended);
		} finally {
			if (rollbackConnectionLockAcquired)
				getConnectionLock().unlock();
		}

		boolean releaseConnectionLockAcquired = false;
		boolean releaseConnectionAcquired = false;

		try {
			lockConnectionInterruptibly("release a savepoint");
			releaseConnectionLockAcquired = true;
			Connection connection = getConnection();
			releaseConnectionAcquired = true;
			connection.releaseSavepoint(savepoint);
			getMetricsCollectorDispatcher().didReleaseSavepoint(this, getDatabaseType());
		} catch (SQLFeatureNotSupportedException e) {
			if (JdbcFallbacks.isTerminal(e)) {
				// A caller may handle the body failure. Terminal release evidence must still prevent
				// committing later work after a rollback or loss of the surrounding transaction.
				markRollbackOnlyForCleanupFailure();
				DatabaseException wrapped = databaseException("Unable to release savepoint", e);
				if (releaseConnectionAcquired) recordSuspectFailure(wrapped);
				if (primary != e)
					Database.appendCleanupFailure(primary, wrapped);
			}
			// Some drivers support rollback-to-savepoint but not release.
		} catch (Throwable releaseException) {
			if (JdbcFallbacks.isTerminal(releaseException))
				markRollbackOnlyForCleanupFailure();
			DatabaseException wrapped = databaseException("Unable to release savepoint", releaseException);
			if (releaseConnectionAcquired) recordSuspectFailure(wrapped);
			if (primary != releaseException)
				Database.appendCleanupFailure(primary, wrapped);
		} finally {
			if (releaseConnectionLockAcquired)
				getConnectionLock().unlock();
		}
	}

	private void releaseSavepointJdbc(@NonNull Savepoint savepoint) {
		requireNonNull(savepoint);
		lockConnectionInterruptibly("release a savepoint");
		boolean acquired = false;

		try {
			Connection connection = getConnection();
			acquired = true;
			connection.releaseSavepoint(savepoint);
			getMetricsCollectorDispatcher().didReleaseSavepoint(this, getDatabaseType());
		} catch (SQLException e) {
			DatabaseException wrapped = databaseException("Unable to release savepoint", e);
			if (acquired) recordSuspectFailure(wrapped);
			throw wrapped;
		} catch (RuntimeException | Error failure) {
			if (acquired) recordSuspectFailure(failure);
			throw failure;
		} finally {
			getConnectionLock().unlock();
		}
	}

	private void lockConnectionInterruptibly(@NonNull String operation) {
		requireNonNull(operation);
		assertNotCompleted(operation);
		ReentrantLock connectionLock = getConnectionLock();

		// Interruptibility is for a participant waiting on another thread. Reentrant acquisition never waits, and using
		// lockInterruptibly() here would instead make a pending interrupt abort commit/rollback before JDBC cleanup runs.
		if (connectionLock.isHeldByCurrentThread()) {
			connectionLock.lock();
			return;
		}

		try {
			connectionLock.lockInterruptibly();
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			throw databaseException(format("Interrupted while waiting to %s", operation), e);
		}
	}

	@NonNull
	private DatabaseException databaseException(@NonNull String message,
																		@Nullable Throwable cause) {
		requireNonNull(message);

		DatabaseDialect databaseDialect = getDatabaseType().dialect();
		// Driver metadata is diagnostic: a broken accessor must not replace interruption or stop cleanup.
		return cause == null ? new DatabaseException(message, null, databaseDialect)
				: DatabaseException.wrapSafely(message, cause, databaseDialect);
	}

	@NonNull
	MetricsCollectorDispatcher getMetricsCollectorDispatcher() {
		return this.metricsCollectorDispatcher;
	}

	@NonNull
	DatabaseType getDatabaseType() {
		return this.databaseType;
	}

	@NonNull
	Optional<Long> getConnectionAcquiredAtNanos() {
		return Optional.ofNullable(this.connectionAcquiredAtNanos);
	}

	private void assertNotCompleted(@NonNull String operation) {
		requireNonNull(operation);

		if (this.completionPhase != CompletionPhase.ACTIVE)
			throw new IllegalStateException(format("Transaction %s has already completed its closure and cannot %s", id(), operation));
	}

	/** Expose JDBC savepoint identifiers without giving application code the driver's implementation. */
	private static final class ManagedSavepoint implements Savepoint {
		private final long transactionId;
		private final Savepoint delegate;

		private ManagedSavepoint(long transactionId, Savepoint delegate) {
			this.transactionId = transactionId;
			this.delegate = requireNonNull(delegate);
		}

		private static Savepoint unwrapFor(Savepoint savepoint, long transactionId) {
			if (!(savepoint instanceof ManagedSavepoint managed))
				return savepoint;

			if (managed.transactionId != transactionId)
				throw new IllegalArgumentException("Savepoint belongs to a different transaction");

			return managed.delegate;
		}

		@Override
		public int getSavepointId() throws SQLException { return this.delegate.getSavepointId(); }

		@Override
		public String getSavepointName() throws SQLException { return this.delegate.getSavepointName(); }
	}

	private enum CompletionPhase {
		ACTIVE,
		COMPLETING,
		COMPLETED
	}

	private enum PhysicalTransactionBeginState {
		NOT_STARTED,
		STARTING,
		READY,
		FAILED
	}

	private static final class SavepointScopeConflictException extends IllegalStateException {
		private SavepointScopeConflictException(@NonNull String message) {
			super(message);
		}
	}
}
