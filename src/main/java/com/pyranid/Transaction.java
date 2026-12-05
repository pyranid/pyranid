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
 * and commit are refused after such a rollback. Because another listener can interrupt delivery, Pyranid also checks
 * engine transaction state after a failed operation or exposure to unguarded JDBC. Loss of the transaction without a
 * rollback notification results in {@link TransactionResult#IN_DOUBT}. Lock contention or a pending interrupt can delay the
 * check. Pyranid then refuses each step that needs it, with the driver's failure as the cause, until the check can run
 * or, outside an unguarded JDBC callback, a rollback to an existing savepoint succeeds.
 * A refusal undoes nothing: changes from a statement that already ran stay in the transaction. A successful physical
 * rollback at completion settles the check. If a wrapper hides the driver's listener, an observed
 * JDBC failure likewise blocks further work until a successful rollback to an existing savepoint or the end of
 * the transaction. A proven full rollback reports {@link TransactionResult#ROLLED_BACK}. JDBC callbacks must stop
 * using their borrowed handles when the underlying transaction ends. An unguarded handle can autocommit a subsequent
 * write, leaving the managed transaction outcome {@link TransactionResult#IN_DOUBT}.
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
	private final List<@NonNull Consumer<TransactionResult>> postTransactionOperations;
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
	@NonNull
	private final AtomicBoolean commitSerializationFailure;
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
	private boolean opaqueSqliteSavepointRequired;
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
		this.commitSerializationFailure = new AtomicBoolean(false);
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
		return new ManagedSavepoint(createJdbcSavepoint());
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
	 * does not clear that mark. The refusal for another thread's active savepoint scope comes before any rollback is
	 * attempted and does not mark the transaction.
	 *
	 * @param savepoint the savepoint to roll back to
	 * @throws IllegalStateException if this transaction has already completed or another thread owns an active savepoint scope
	 */
	public void rollback(@NonNull Savepoint savepoint) {
		requireNonNull(savepoint);
		boolean connectionLockAcquired = false;
		boolean acquired = false;

		try {
			lockConnectionInterruptibly("roll back to a savepoint");
			connectionLockAcquired = true;
			assertNotCompleted("roll back to a savepoint");
			Connection connection = getConnection(true);
			acquired = true;
			connection.rollback(ManagedSavepoint.jdbc(savepoint));
			clearSuspectFailure();
			getMetricsCollectorDispatcher().didRollbackToSavepoint(this, getDatabaseType());
		} catch (SavepointScopeConflictException e) {
			// No JDBC rollback was attempted. A caller may handle this ownership conflict and retry after the scope ends.
			throw e;
		} catch (SQLException e) {
			markRollbackOnlyIfActive();
			DatabaseException wrapped = databaseException("Unable to roll back to savepoint", e);
			if (acquired) recordSuspectFailure(wrapped);
			throw wrapped;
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
	 * @throws IllegalStateException if this transaction has already completed or another thread owns an active savepoint scope
	 * @since 4.1.0
	 */
	public void releaseSavepoint(@NonNull Savepoint savepoint) {
		requireNonNull(savepoint);
		assertNotCompleted("release a savepoint");
		releaseSavepointJdbc(ManagedSavepoint.jdbc(savepoint));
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
	public <T> Optional<T> withSavepoint(@NonNull ReturningTransactionalOperation<T> transactionalOperation) {
		requireNonNull(transactionalOperation);
		enterSavepointScope();

		try {
			Savepoint savepoint = createJdbcSavepoint();

			try {
				Optional<T> returnValue = transactionalOperation.perform();

				if (returnValue == null)
					returnValue = Optional.empty();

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
	public void addPostTransactionOperation(@NonNull Consumer<TransactionResult> postTransactionOperation) {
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
	public Boolean removePostTransactionOperation(@NonNull Consumer<TransactionResult> postTransactionOperation) {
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
	public List<@NonNull Consumer<TransactionResult>> getPostTransactionOperations() {
		return Collections.unmodifiableList(this.postTransactionOperations);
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

			LOGGER.finer("Committing transaction...");

			long startTime = nanoTime();

			try {
				this.physicalCommitAttempted = true;
				requireNonNull(this.connection).commit();
				this.physicalCommitSucceeded = true;
			} catch (SQLException e) {
				// Classify only the driver's original failure, before wrapping, metrics, rollback or cleanup alter it.
				this.commitSerializationFailure.set(TransactionCommitEvidence.provesSerializationAbort(e, this.databaseType.dialect()));
				DatabaseException wrapped = databaseException("Unable to commit transaction", e);
				getMetricsCollectorDispatcher().didFailToCommitPhysicalTransaction(this, getDatabaseType(), Duration.ofNanos(nanoTime() - startTime), wrapped);
				throw wrapped;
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

	boolean didCommitFailWithSerializationFailure() {
		return this.commitSerializationFailure.get();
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

			// A check that lock contention or an interrupt kept from running falls through to the physical rollback. SQLite
			// accepts ROLLBACK only inside a transaction, so its success is the evidence the check would have given. If a busy
			// lock blocked the latest check, do not check again: that would wait out the busy timeout and prove no more. A
			// shared-cache lock or a pending interrupt fails the check at once, so check again: it can show the transaction ended.
			// Like any completion check, that one can still wait out a busy lock if SQLite must first load the schema.
			if (!this.physicalCommitAttempted && this.sqliteRollbackMonitor != null
					&& !this.sqliteRollbackMonitor.blockedByBusyLock()
					&& this.sqliteRollbackMonitor.checkContinuity() == SqliteRollbackMonitor.Continuity.NO_TRANSACTION)
				return; // Nothing remains to roll back. The coordinator retains the unknown outcome of the original work.

			if (!this.physicalCommitAttempted && this.sqliteRollbackMonitor != null && this.sqliteRollbackMonitor.rolledBack()) {
				// SQLite has already ended the physical transaction. Unguarded JDBC work on the same handle
				// can subsequently autocommit. A commit hook is enough to make replay unsafe, even if that
				// commit ultimately failed. A redundant JDBC rollback cannot undo such work.
				if (this.sqliteRollbackMonitor.workMayHaveCommitted())
					throw sqliteRefusal("Cannot establish that no work committed on the SQLite transaction connection");
				return;
			}

			LOGGER.finer("Rolling back transaction...");

			long startTime = nanoTime();

			try {
				requireNonNull(this.connection).rollback();
				this.physicalRollbackSucceeded = true;
			} catch (SQLException e) {
				DatabaseException wrapped = databaseException("Unable to roll back transaction", e);
				getMetricsCollectorDispatcher().didFailToRollbackPhysicalTransaction(this, getDatabaseType(), Duration.ofNanos(nanoTime() - startTime), wrapped);
				throw wrapped;
			} catch (RuntimeException | Error e) {
				getMetricsCollectorDispatcher().didFailToRollbackPhysicalTransaction(this, getDatabaseType(), Duration.ofNanos(nanoTime() - startTime), e);
				throw e;
			}
			getMetricsCollectorDispatcher().didRollbackPhysicalTransaction(this, getDatabaseType(), Duration.ofNanos(nanoTime() - startTime));
			LOGGER.finer("Transaction rolled back.");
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
		SqliteRollbackMonitor.Continuity continuity = this.sqliteRollbackMonitor.checkContinuity();
		if (continuity == SqliteRollbackMonitor.Continuity.PENDING) {
			// A successful rollback to an existing savepoint can itself establish continuity.
			if (!recoveringToSavepoint) throw pendingSqliteRefusal();
		} else if (continuity != SqliteRollbackMonitor.Continuity.USABLE) {
			// A successful rollback to an existing savepoint can establish continuity after a failed check.
			if (!recoveringToSavepoint || continuity == SqliteRollbackMonitor.Continuity.NO_TRANSACTION)
				throw uncertainSqliteRefusal();
		} else if (this.sqliteRollbackMonitor.rolledBack()) {
			throw sqliteRefusal("SQLite rolled back the transaction before completion");
		} else if (this.opaqueSqliteSavepointRequired) {
			if (!recoveringToSavepoint)
				throw sqliteRefusal("Cannot verify SQLite transaction continuity after a JDBC failure");
		} else {
			this.sqliteJdbcFailure = null;
		}
	}

	boolean sqliteOutcomeUncertain() {
		return this.sqliteRollbackMonitor != null && this.sqliteRollbackMonitor.continuity() != SqliteRollbackMonitor.Continuity.USABLE;
	}

	DatabaseException uncertainSqliteRefusal() {
		SqliteRollbackMonitor monitor = requireNonNull(this.sqliteRollbackMonitor);
		String message = monitor.continuity() == SqliteRollbackMonitor.Continuity.NO_TRANSACTION
				? "SQLite ended the transaction before completion"
				: "Cannot verify SQLite transaction continuity";
		DatabaseException refusal = sqliteRefusal(message);
		Throwable checkFailure = monitor.checkFailure();
		if (checkFailure != null && checkFailure != this.sqliteJdbcFailure) refusal.addSuppressed(checkFailure);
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
		return sqliteOutcomeUncertain() || (this.sqliteRollbackMonitor != null && this.sqliteRollbackMonitor.rolledBack()
				&& !this.physicalRollbackSucceeded);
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
				this.physicalRollbackPermitted = !this.initialAutoCommit;
			} catch (SQLException e) {
				DatabaseException wrapped = databaseException("Unable to determine database connection autocommit setting", e);
				throw wrapped;
			}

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

			if (desiredReadOnly != null && !desiredReadOnly.equals(this.initialReadOnly)) {
				phase = MetricsCollector.PhysicalTransactionBeginFailurePhase.SET_READ_ONLY;
				try {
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

			if (getReadOnlyWasChanged() && initialReadOnly != null) {
				try {
					this.connection.setReadOnly(initialReadOnly);
				} catch (SQLException e) {
					throw databaseException("Unable to restore original read-only setting", e);
				} finally {
					this.readOnlyWasChanged.set(false);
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
			if (rollbackConnectionAcquired) recordSuspectFailure(wrapped);
			if (primary != rollbackException)
				Database.appendCleanupFailure(primary, wrapped);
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
		private final Savepoint delegate;

		private ManagedSavepoint(Savepoint delegate) {
			this.delegate = requireNonNull(delegate);
		}

		private static Savepoint jdbc(Savepoint savepoint) {
			return savepoint instanceof ManagedSavepoint managed ? managed.delegate : savepoint;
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
