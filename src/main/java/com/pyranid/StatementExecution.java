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

import java.sql.Array;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.time.Duration;
import java.util.IdentityHashMap;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/** Per-operation connection lease. Owns a standalone connection or a transaction lock, never both. */
final class StatementExecution {
	private final StatementContext<?> context;
	private final StatementConnections connections;
	private final MetricsCollectorDispatcher metrics;
	private final LongSupplier clock;
	private final long started;
	private final Optional<Transaction> transaction;
	private final @Nullable Transaction sqliteTransaction;
	private final ReentrantLock lock;
	private boolean locked;
	private boolean closed;
	private GuardedJdbcValue.@Nullable TypeMap typeMap;
	private @Nullable ResultSet activeRows;
	private DefaultResultSetMapper.MapColumn @Nullable [] mapColumns;
	private @Nullable MapLabels mapLabels;
	private @Nullable SchemaSignature schemaSignature;
	private boolean mappedColumnsChecked;
	private Connection connection;
	private long heldSince;
	private Duration acquisitionDuration;
	private Duration elapsedDuration;
	// Only guards supplied by this execution may be delegated back to its trusted default binder or mapper.
	private @Nullable IdentityHashMap<Object, Object> callbackDelegates;
	private @Nullable StatementCancellation cancellation;

	StatementExecution(StatementContext<?> context, StatementConnections connections, MetricsCollectorDispatcher metrics) {
		this(context, connections, metrics, System::nanoTime);
	}

	StatementExecution(StatementContext<?> context, StatementConnections connections, MetricsCollectorDispatcher metrics,
			LongSupplier clock) {
		this.clock = clock;
		this.started = clock.getAsLong();
		this.context = context;
		this.connections = connections;
		this.metrics = metrics;
		this.transaction = connections.currentTransaction();
		Transaction owner = this.transaction.orElse(null);
		this.sqliteTransaction = owner != null && owner.getDatabaseType() == DatabaseType.SQLITE ? owner : null;
		this.lock = this.transaction.map(Transaction::getConnectionLock).orElse(null);
	}

	Connection acquire(String operation) {
		if (this.lock != null) {
			Database.lockInterruptibly(this.lock, operation);
			this.locked = true;
		}
		boolean alreadyAcquired = this.transaction.isPresent() && this.transaction.get().hasConnection();
		if (this.transaction.isPresent()) {
			try {
				this.connection = this.transaction.get().getConnection();
			} finally {
				// The first statement owns lazy acquisition/begin time even when either phase fails.
				this.acquisitionDuration = alreadyAcquired ? null : since(this.started);
			}
		} else {
			this.metrics.willAcquireStatementConnection(this.context);
			try {
				this.connection = this.connections.acquire();
			} catch (SQLException e) {
				DatabaseException wrapped = DatabaseException.wrapSafely("Unable to acquire database connection", e,
						this.connections.dialect());
				acquisitionFailed(wrapped);
				throw wrapped;
			} catch (RuntimeException | Error e) {
				acquisitionFailed(e);
				throw e;
			}
		}
		if (this.transaction.isEmpty()) {
			this.acquisitionDuration = since(this.started);
			this.heldSince = this.clock.getAsLong();
			this.metrics.didAcquireStatementConnection(this.context, this.acquisitionDuration);
		}
		return this.connection;
	}

	private void acquisitionFailed(Throwable failure) {
		this.acquisitionDuration = since(this.started);
        // No connection was acquired, so ownership has ended before terminal acquisition metrics.
        this.elapsedDuration = this.acquisitionDuration;
		this.metrics.didFailToAcquireStatementConnection(this.context, this.connections.databaseType(),
				this.acquisitionDuration, failure);
	}

	boolean transactional() { return this.transaction.isPresent(); }
	Duration acquisitionDuration() { return this.acquisitionDuration; }
	Duration elapsedDuration() { return this.elapsedDuration; }

	void recordFailure(Throwable failure) {
		if (this.connection != null && this.transaction.isPresent() && this.locked
				&& this.lock.isHeldByCurrentThread())
			this.transaction.get().recordSuspectFailure(failure);
	}

	void checkSqliteTransaction() {
		if (this.sqliteTransaction != null) this.sqliteTransaction.checkSqliteTransaction();
	}

	boolean beforeSqliteFailureDiagnostics() {
		return this.sqliteTransaction != null && this.connection != null && this.locked && this.lock.isHeldByCurrentThread()
				&& this.sqliteTransaction.beforeSqliteFailureDiagnostics();
	}

	void recordSqliteReportedFailure(Throwable failure) {
		if (this.sqliteTransaction != null) this.sqliteTransaction.recordSqliteReportedFailure(failure);
	}

	DatabaseException statementFailure(Throwable failure) {
		return Database.databaseExceptionWithStatementContext(this, this.context, null, failure);
	}

	DatabaseException rowMappingFailure(Throwable failure) {
		return Database.databaseExceptionWithStatementContext(this, this.context, this.context.rowMappingFailureMessage(), failure);
	}

	// Stepping a SQLite cursor can execute user-defined functions after a row mapper has reentered JDBC.
	boolean nextResultSetRow(ResultSet rows) throws SQLException {
		checkSqliteTransaction();
		boolean hasRow = rows.next();
		if (hasRow) {
			if (this.typeMap == null) this.typeMap = GuardedJdbcValue.configuredTypeMap(this.connection);
			// A single SQLite expression can acquire a type named by the connection's map on a later row.
			if (this.mappedColumnsChecked && (this.activeRows != rows || this.context.getDatabaseDialect() instanceof SqliteDialect))
				this.mappedColumnsChecked = false;
			if (this.activeRows != rows) {
				this.activeRows = rows;
				this.mapColumns = null;
				this.mapLabels = null;
				this.schemaSignature = null;
			}
		}
		return hasRow;
	}

	DefaultResultSetMapper.MapColumn[] mapColumns(int columnCount) {
		if (this.mapColumns == null || this.mapColumns.length != columnCount)
			this.mapColumns = new DefaultResultSetMapper.MapColumn[columnCount];
		return this.mapColumns;
	}

	private record MapLabels(DefaultResultSetMapper mapper, ResultSetMetaData metadata,
			DefaultResultSetMapper.MapLabel[] columns) {}

	DefaultResultSetMapper.MapLabel @Nullable [] mapLabels(DefaultResultSetMapper mapper,
			ResultSetMetaData metadata, int columnCount) {
		MapLabels cached = this.mapLabels;
		return cached != null && cached.mapper() == mapper && cached.metadata() == metadata
				&& cached.columns().length == columnCount ? cached.columns() : null;
	}

	void cacheMapLabels(DefaultResultSetMapper mapper, ResultSetMetaData metadata,
			DefaultResultSetMapper.MapLabel[] columns) {
		this.mapLabels = new MapLabels(mapper, metadata, columns);
	}

	void checkMappedColumns(ResultSet rows) throws SQLException {
		GuardedJdbcValue.TypeMap types = this.typeMap;
		if (types != null && types.hasConverters() && this.activeRows == rows && !this.mappedColumnsChecked) {
			GuardedJdbcValue.checkTypeMappedColumns(rows, types);
			this.mappedColumnsChecked = true;
		}
	}

	boolean ownsRows(StatementContext<?> context, ResultSet rows) {
		return this.activeRows == rows && this.context.getDatabaseDialect() == context.getDatabaseDialect();
	}

	private record SchemaSignature(DefaultResultSetMapper mapper, String value, @Nullable SqliteRowShape sqliteShape) {}

	// Within one native Xerial projection the declaration is fixed, but the JDBC type and type name
	// also depend on the current value. getColumnClassName reads the storage class directly and
	// distinguishes small and large integers. Xerial reports Object for both NULL and BLOB, so read
	// the actual JDBC metadata for those and for any unrecognized driver representation.
	private record SqliteRowShape(ResultSetMetaData metadata, String[] knownClasses, int[] jdbcTypes,
			String[] typeNames, @Nullable Class<?> stableResultType) {
		private static final Set<String> PLAIN_DECLARATIONS = Set.of("INTEGER", "FLOAT", "TEXT", "BLOB",
				"NUMERIC", "REAL", "BOOLEAN");

		static SqliteRowShape read(ResultSetMetaData metadata, DefaultResultSetMapper mapper,
				@Nullable Class<?> resultType) throws SQLException {
			int count = metadata.getColumnCount();
			String[] knownClasses = new String[count];
			int[] jdbcTypes = new int[count];
			String[] typeNames = new String[count];
			for (int i = 0; i < count; i++) {
				knownClasses[i] = knownSqliteColumnClass(metadata, i + 1);
				jdbcTypes[i] = metadata.getColumnType(i + 1);
				typeNames[i] = metadata.getColumnTypeName(i + 1);
			}
			// Xerial reports a fixed declaration or infers one from the storage class. These
			// names can never select a temporal reader or CLOB conversion on a later row.
			for (String name : typeNames) {
				if (name == null || !PLAIN_DECLARATIONS.contains(name)) {
					resultType = null;
					break;
				}
			}
			if (resultType != null && !mapper.hasPlainSqliteProperties(resultType)) resultType = null;
			return new SqliteRowShape(metadata, knownClasses, jdbcTypes, typeNames, resultType);
		}

		boolean matches(ResultSetMetaData metadata, @Nullable Class<?> resultType) throws SQLException {
			if (this.metadata != metadata) return false;
			if (resultType != null && this.stableResultType == resultType) return true;
			for (int i = 0; i < this.jdbcTypes.length; i++) {
				String className = knownSqliteColumnClass(metadata, i + 1);
				if (className != null && className.equals(this.knownClasses[i])) continue;
				if (this.jdbcTypes[i] != metadata.getColumnType(i + 1)
						|| !Objects.equals(this.typeNames[i], metadata.getColumnTypeName(i + 1))) return false;
				// A NULL in a declared column often has the same JDBC type and declaration as the
				// preceding value. Keep the plan and the last unambiguous class for the next row.
				if (className != null) this.knownClasses[i] = className;
			}
			return true;
		}
	}

	/** Only on native Xerial metadata. NULL and BLOB both report Object and need the full type check. */
	static @Nullable String knownSqliteColumnClass(ResultSetMetaData metadata, int column) throws SQLException {
		String className = metadata.getColumnClassName(column);
		if ("java.lang.Integer".equals(className) || "java.lang.Long".equals(className)
				|| "java.lang.Double".equals(className) || "java.lang.String".equals(className)) return className;
		return null;
	}

	String schemaSignatureFor(DefaultResultSetMapper mapper, StatementContext<?> context,
			ResultSetMetaData metadata, @Nullable Class<?> resultType) throws SQLException {
		SqliteRowShape sqliteShape = null;
		if (context.getDatabaseDialect() instanceof SqliteDialect) {
			if (mapper.getClass() != DefaultResultSetMapper.class
					|| !metadata.getClass().getName().equals("org.sqlite.jdbc4.JDBC4ResultSet"))
				return mapper.schemaSignatureFor(context, metadata);
			if (this.schemaSignature != null && this.schemaSignature.mapper() == mapper
					&& this.schemaSignature.sqliteShape().matches(metadata, resultType)) return this.schemaSignature.value();
			sqliteShape = SqliteRowShape.read(metadata, mapper, resultType);
		} else if (this.schemaSignature != null && this.schemaSignature.mapper() == mapper) {
			return this.schemaSignature.value();
		}
		this.schemaSignature = new SchemaSignature(mapper, mapper.schemaSignatureFor(context, metadata), sqliteShape);
		return this.schemaSignature.value();
	}

	/** Built-in mapping reads array elements without a type map argument, so the connection's map would apply. */
	void checkArrayElements(Array array) throws SQLException {
		if (this.typeMap == null) this.typeMap = GuardedJdbcValue.configuredTypeMap(this.connection);
		if (!this.typeMap.hasConverters()) return;
		try {
			GuardedJdbcValue.checkArrayElements(array, this.typeMap);
		} catch (GuardedJdbcValue.ConversionRefusal refusal) {
			// Array extraction wraps its own failures without the statement, which the error should name.
			throw rowMappingFailure(refusal);
		}
	}

	/** A returned array reads its elements with an empty type map, so the connection's map must not apply to them. */
	void checkReturnedArrays(Object value) throws SQLException {
		if (this.typeMap == null) this.typeMap = GuardedJdbcValue.configuredTypeMap(this.connection);
		if (!this.typeMap.hasConverters()) return;
		try {
			GuardedJdbcValue.checkContainedArrays(value, this.typeMap);
		} catch (GuardedJdbcValue.ConversionRefusal refusal) {
			throw rowMappingFailure(refusal);
		}
	}

	boolean typeMapsUnsupported() {
		return this.typeMap != null && this.typeMap.unsupported();
	}

	void checkSqliteFallback(Throwable failure) {
		if (this.sqliteTransaction != null) this.sqliteTransaction.checkSqliteExecutionFallback(failure);
	}

	void requireCompletionValidation() {
		if (this.connection != null && this.transaction.isPresent() && this.locked && this.lock.isHeldByCurrentThread())
			this.transaction.get().requireCompletionValidation();
	}

	<T> JdbcCallbackContext.Guard<T> guard(Class<T> type, T jdbc) {
		PyranidRawConnection handle = callbackConnection();
		return registerGuard(handle.guardCallback(type, jdbc), jdbc, handle);
	}

	JdbcCallbackContext.Guard<PreparedStatement> guardCustomizer(PreparedStatement statement) {
		PyranidRawConnection handle = callbackConnection();
		this.cancellation = new StatementCancellation(statement);
		return registerGuard(handle.guardCustomizer(statement, this.cancellation), statement, handle);
	}

	void finishCancellation() {
		if (this.cancellation != null) {
			this.cancellation.release();
			this.cancellation = null;
		}
	}

	private PyranidRawConnection callbackConnection() {
		requireCompletionValidation();
		checkSqliteTransaction();
		return new PyranidRawConnection(this.connection, this.sqliteTransaction, this.typeMap);
	}

	private <T> JdbcCallbackContext.Guard<T> registerGuard(T guarded, T jdbc, PyranidRawConnection handle) {
		if (this.callbackDelegates == null) this.callbackDelegates = new IdentityHashMap<>();
		this.callbackDelegates.put(guarded, jdbc);
		return new JdbcCallbackContext.Guard<>(guarded, handle, this);
	}

	<T> T delegate(Class<T> type, T jdbc) {
		Object raw = this.callbackDelegates == null ? null : this.callbackDelegates.get(jdbc);
		return raw == null ? jdbc : type.cast(raw);
	}

	void releaseGuard(Object jdbc) {
		if (this.callbackDelegates != null) this.callbackDelegates.remove(jdbc);
	}

	@Nullable
	DatabaseException prepareCapabilityFailure(Supplier<DatabaseException> failure) {
		if (this.connection == null || this.transaction.isEmpty() || !this.locked
				|| !this.lock.isHeldByCurrentThread()
				|| (this.connections.databaseType() != DatabaseType.POSTGRESQL
						&& this.connections.databaseType() != DatabaseType.DUCK_DB))
			return null;
		return failure.get();
	}

	/** Build the escaping cleanup failure before releasing ownership, preserving its identity in completion. */
	static Throwable prepareCleanupFailure(Throwable cleanupFailure, Throwable primary) {
		return cleanupFailure != null && primary == null
				&& !(cleanupFailure instanceof RuntimeException) && !(cleanupFailure instanceof Error)
				? new RuntimeException("Unable to clean up statement resources", cleanupFailure) : cleanupFailure;
	}

	void assertCloseThread() {
		if (this.locked && !this.lock.isHeldByCurrentThread())
			throw new DatabaseException("Transactional streams must be closed by the thread that opened them");
	}

	Throwable close(Throwable failure) {
		if (this.closed) return failure;
		assertCloseThread();
		this.closed = true;
		this.activeRows = null;
		this.mapColumns = null;
		this.mapLabels = null;
		this.schemaSignature = null;
		try {
			if (this.connection != null && this.transaction.isEmpty()) {
				Duration held = since(this.heldSince);
				Throwable releaseFailure = null;
				try {
					this.connections.release(this.connection);
				} catch (Throwable cleanup) {
					releaseFailure = cleanup;
					if (failure == null) failure = cleanup;
					else if (failure != cleanup) failure.addSuppressed(cleanup);
				}
				// Resource ownership ends before terminal release metrics; collectors can run arbitrary code.
				this.elapsedDuration = since(this.started);
				if (releaseFailure == null) this.metrics.didReleaseStatementConnection(this.context, held);
				else this.metrics.didFailToReleaseStatementConnection(this.context, held, releaseFailure);
			}
		} finally {
			try {
				if (failure != null) recordFailure(failure);
			} finally {
				if (this.locked) {
					this.lock.unlock();
					this.locked = false;
				}
				if (this.elapsedDuration == null) this.elapsedDuration = since(this.started);
			}
		}
		return failure;
	}

	private Duration since(long start) { return Duration.ofNanos(this.clock.getAsLong() - start); }
}
