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
import java.lang.ref.Reference;
import java.lang.ref.ReferenceQueue;
import java.lang.ref.WeakReference;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.sql.Array;
import java.sql.Blob;
import java.sql.CallableStatement;
import java.sql.Clob;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.NClob;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLWarning;
import java.sql.SQLXML;
import java.sql.Savepoint;
import java.sql.ShardingKey;
import java.sql.Statement;
import java.sql.Struct;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Properties;
import java.util.WeakHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.locks.ReentrantLock;

import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

/**
 * Callback-scoped handle used for standard JDBC access through either {@code Database.useRawConnection} overload.
 * <p>
 * The handle and its views work only on the thread that created it. In a raw callback the one exception is
 * {@link Statement#cancel()} on a statement the callback created, which any thread may call until the callback calls the
 * statement's {@code close()} or the handle is released. A statement the driver closes by itself stays cancellable until
 * then.
 */
@NotThreadSafe
final class PyranidRawConnection implements Connection {
	private @Nullable Connection connection;
	private final Thread ownerThread = Thread.currentThread();
	private volatile boolean released;
	// True only for useRawConnection and readDatabaseMetaData handles. Statements other callbacks create stay confined.
	private final boolean crossThreadCancel;
	// Only with crossThreadCancel. Held while a driver cancels a statement for another thread, and while a statement stops
	// being cancellable, so neither a close nor release() can overtake a cancel already under way. Fair, so a thread that
	// keeps cancelling cannot hold off a close or release() that is waiting.
	private final @Nullable ReentrantLock cancelLock;
	// Cancel handles, one per native statement and shared by all its views. Weak keys and weak open handles let
	// dropped statements be collected during the callback. A failed close retires the handle and keeps it available
	// to other views of the same statement. Created on first use and used only on the owner thread.
	private @Nullable Map<StatementKey, CancellationReference> cancellations;
	// Owner-thread only. A driver exception may itself retain JDBC objects, so drop failures at callback release.
	private @Nullable Map<CrossThreadCancel, Throwable> closeFailures;
	private @Nullable ReferenceQueue<Statement> collectedStatements;
	private @Nullable ResultSet borrowedCursor;
	private @Nullable Statement borrowedStatement;
	private boolean cursorStatementKnown;
	private GuardedJdbcValue.@Nullable TypeMap typeMap;
	// The first borrowed view refers to a cursor or statement that the callback already retains.
	// Keep additional views weak so the callback can drop them as it runs.
	private @Nullable GuardedJdbcValue firstBorrowedView;
	private @Nullable Object firstBorrowedTarget;
	private @Nullable Map<GuardedJdbcValue, Object> activeViews;
	private @Nullable StatementContext<?> bindingContext;
	private @Nullable PreparedStatement delegatedBindingStatement;
	private @Nullable Map<Object, BindingResource<?>> bindingResources;
	@Nullable
	private Transaction sqliteTransaction;


	PyranidRawConnection(@NonNull Connection connection) {
		this(connection, null);
	}

	PyranidRawConnection(@NonNull Connection connection, @Nullable Transaction sqliteTransaction) {
		this(connection, sqliteTransaction, null);
	}

	PyranidRawConnection(@NonNull Connection connection, @Nullable Transaction sqliteTransaction, GuardedJdbcValue.@Nullable TypeMap typeMap) {
		this(connection, sqliteTransaction, typeMap, false);
	}

	PyranidRawConnection(@NonNull Connection connection, @Nullable Transaction sqliteTransaction,
			GuardedJdbcValue.@Nullable TypeMap typeMap, boolean crossThreadCancel) {
		this.connection = requireNonNull(connection);
		this.sqliteTransaction = sqliteTransaction;
		this.typeMap = typeMap;
		this.crossThreadCancel = crossThreadCancel;
		this.cancelLock = crossThreadCancel ? new ReentrantLock(true) : null;
	}

	GuardedJdbcValue.TypeMap configuredTypeMap() throws SQLException {
		if (this.typeMap == null) this.typeMap = GuardedJdbcValue.configuredTypeMap(connection());
		return this.typeMap;
	}

	void release() {
		ReentrantLock lock = this.cancelLock;
		if (lock == null) {
			this.released = true;
		} else {
			lock.lock();
			try {
				this.released = true;
				Map<StatementKey, CancellationReference> cancellations = this.cancellations;
				if (cancellations != null) {
					for (CancellationReference reference : cancellations.values()) {
						CrossThreadCancel cancellation = reference.get();
						if (cancellation != null) cancellation.statement = null;
					}
				}
				this.cancellations = null;
				this.closeFailures = null;
				this.collectedStatements = null;
			} finally {
				lock.unlock();
			}
		}
		this.firstBorrowedView = null;
		this.firstBorrowedTarget = null;
		this.activeViews = null;
		this.bindingContext = null;
		this.delegatedBindingStatement = null;
		this.bindingResources = null;
		this.borrowedCursor = null;
		this.borrowedStatement = null;
		this.connection = null;
		this.sqliteTransaction = null;
	}

	<T> T guard(Class<T> declaredType, T value) {
		assertUsable();
		return declaredType.cast(GuardedJdbcValue.wrap(this, declaredType, value, false, null));
	}

	void manageBindingResources(StatementContext<?> context, PreparedStatement statement, boolean ownsStatement) {
		if (ownsStatement) this.bindingContext = context;
		else {
			// All JDBC values in this nested binding scope must originate from the caller's statement and its
			// reported connection. A forwarding decorator then receives at most the same views it supplied.
			this.delegatedBindingStatement = statement;
			this.connection = null;
			this.typeMap = null;
		}
	}

	boolean delegatesBinding() {
		return this.delegatedBindingStatement != null;
	}

	// A binding callback ends before JDBC consumes its parameters. Queue native cleanup separately from the
	// callback views, which must still expire immediately. The same queue handles failed binds and batch chunks.
	private <T> T guardCreated(Class<T> type, T value, ResourceFree<T> free) {
		if (this.bindingContext != null && value != null) {
			if (this.bindingResources == null) this.bindingResources = new IdentityHashMap<>();
			if (!this.bindingResources.containsKey(value)) {
				var resource = new BindingResource<>(value, free);
				this.bindingResources.put(value, resource);
				this.bindingContext.addCleanupOperation(resource::closeAfterCallbackBinding);
			}
		}
		return guard(type, value);
	}

	boolean freeBindingResource(Object value) throws SQLException {
		BindingResource<?> resource = this.bindingResources == null ? null : this.bindingResources.get(value);
		if (resource == null) return false;
		resource.close();
		return true;
	}

	boolean registerBuiltInArrayCleanup(GuardedJdbcValue view, StatementContext<?> context) {
		if (this.bindingContext != context || this.bindingResources == null) return false;
		BindingResource<?> resource = this.bindingResources.get(findViewTarget(view));
		if (resource == null) return false;
		// A forwarding statement may return this binding callback's connection to the default binder. Let its
		// normal cleanup order free outer arrays before their elements, without queuing a scoped view.
		if (!resource.builtInArray) {
			context.addCleanupOperation(resource);
			resource.builtInArray = true;
		}
		return true;
	}

	@FunctionalInterface
	private interface ResourceFree<T> { void free(T value) throws SQLException; }

	private static final class BindingResource<T> implements AutoCloseable {
		private @Nullable T value;
		private final ResourceFree<T> free;
		private boolean builtInArray;

		private BindingResource(T value, ResourceFree<T> free) {
			this.value = value;
			this.free = free;
		}

		private void closeAfterCallbackBinding() throws SQLException {
			if (!this.builtInArray) close();
		}

		@Override public void close() throws SQLException {
			T resource = this.value;
			if (resource != null) {
				this.free.free(resource);
				this.value = null;
			}
		}
	}

	/**
	 * Returns what lets any thread cancel a statement the callback created, or null if this handle confines its statements
	 * to the owner thread. Every view of the same native statement shares one.
	 */
	GuardedJdbcValue.@Nullable Cancellation cancellation(Statement statement) {
		if (!this.crossThreadCancel) return null;
		assertUsable();
		Map<StatementKey, CancellationReference> cancellations = this.cancellations;
		ReferenceQueue<Statement> collected = this.collectedStatements;
		if (cancellations == null || collected == null) {
			this.cancellations = cancellations = new HashMap<>();
			this.collectedStatements = collected = new ReferenceQueue<>();
		}
		for (Reference<? extends Statement> key; (key = collected.poll()) != null; ) cancellations.remove(key);
		CancellationReference existing = cancellations.get(new StatementKey(statement, null));
		CrossThreadCancel cancellation = existing == null ? null : existing.get();
		if (cancellation == null) {
			cancellation = new CrossThreadCancel(statement);
			cancellations.put(new StatementKey(statement, collected), new CancellationReference(cancellation));
		}
		return cancellation;
	}

	/**
	 * Stop cancellation before closing on the owner thread. Even when close throws, the driver may have already
	 * recycled the statement. Its old views must report that failure without closing the native statement again.
	 */
	void closeStatement(CrossThreadCancel cancellation, Method method) throws Throwable {
		Statement target;
		ReentrantLock lock = requireNonNull(this.cancelLock);
		lock.lock();
		try {
			target = cancellation.statement;
			if (target == null) {
				Throwable failure = this.closeFailures == null ? null : this.closeFailures.get(cancellation);
				// A fresh exception also lets try-with-resources suppress it on the original close failure.
				if (failure != null) throw new SQLException("Previous statement close failed", failure);
				return;
			}
			cancellation.statement = null;
		} finally {
			lock.unlock();
		}
		try {
			invoke(method, target, null);
		} catch (Throwable failure) {
			if (this.closeFailures == null) this.closeFailures = new WeakHashMap<>();
			this.closeFailures.put(cancellation, failure);
			requireNonNull(this.cancellations).get(new StatementKey(target, null)).failed = cancellation;
			throw failure;
		}
		// Keep aliases on the retired handle until the driver's close is finished, including any reentrant calls.
		if (this.cancellations != null) this.cancellations.remove(new StatementKey(target, null));
	}

	private <T extends Statement> T guardNewStatement(Class<T> type, T statement) {
		// After a failed close, rediscovering a statement through a cursor still yields the failed handle. Only a
		// connection factory can establish that the driver has handed the same statement out for a new use.
		if (this.closeFailures != null && this.cancellations != null) {
			var key = new StatementKey(statement, null);
			var existing = this.cancellations.get(key);
			if (existing != null && this.closeFailures.containsKey(existing.get())) this.cancellations.remove(key);
		}
		return guard(type, statement);
	}

	/** Keep a failed handle discoverable through its weak statement key even after the last view is collected. */
	private static final class CancellationReference extends WeakReference<CrossThreadCancel> {
		private @Nullable CrossThreadCancel failed;

		private CancellationReference(CrossThreadCancel cancellation) {
			super(cancellation);
		}

		@Override public @Nullable CrossThreadCancel get() {
			return this.failed != null ? this.failed : super.get();
		}
	}

	/** Identifies a native statement by identity without keeping it reachable. */
	private static final class StatementKey extends WeakReference<Statement> {
		private final int hash;

		private StatementKey(Statement statement, @Nullable ReferenceQueue<Statement> queue) {
			super(statement, queue);
			this.hash = System.identityHashCode(statement);
		}

		@Override
		public int hashCode() {
			return this.hash;
		}

		@Override
		public boolean equals(@Nullable Object other) {
			if (this == other) return true;
			if (!(other instanceof StatementKey key)) return false;
			Statement statement = get();
			return statement != null && statement == key.get();
		}
	}

	/**
	 * Lets any thread cancel one statement the callback created. The scope's lock is held until the driver's cancel
	 * returns, so no cancel reaches the driver after the callback calls the statement's close() or returns. By then the
	 * statement may be closed or cached by the driver for other work, and the connection may belong to other work. A pool
	 * that wraps one driver statement in several objects, as HikariCP does for the statement behind a metadata result
	 * set, gets one handle per wrapper.
	 */
	final class CrossThreadCancel implements GuardedJdbcValue.Cancellation {
		// Null once the callback calls close() or returns.
		private volatile @Nullable Statement statement;

		private CrossThreadCancel(Statement statement) {
			this.statement = statement;
		}

		@Override
		public void cancel() throws SQLException {
			ReentrantLock lock = requireNonNull(PyranidRawConnection.this.cancelLock);
			lock.lock();
			try {
				Statement target = this.statement;
				if (target == null) throw new SQLException(STATEMENT_CLOSED);
				target.cancel();
			} finally {
				lock.unlock();
			}
		}
	}

	<T> T guardCallback(Class<T> declaredType, T value) {
		assertUsable();
		if (declaredType == ResultSet.class) this.borrowedCursor = (ResultSet) value;
		else if (Statement.class.isAssignableFrom(declaredType)) this.borrowedStatement = (Statement) value;
		return declaredType.cast(GuardedJdbcValue.wrap(this, declaredType, value, true, null));
	}

	PreparedStatement guardCustomizer(PreparedStatement statement, StatementCancellation cancellation) {
		assertUsable();
		this.borrowedStatement = statement;
		return GuardedJdbcValue.customizer(this, statement, cancellation);
	}

	static @Nullable Object guardMappedValue(@Nullable Object value) {
		StatementExecution origin = JdbcCallbackContext.current();
		return GuardedJdbcValue.mappedValue(value, origin != null && origin.typeMapsUnsupported());
	}

	private Connection connection() throws SQLException {
		assertUsable();
		if (this.connection == null)
			this.connection = requireNonNull(this.delegatedBindingStatement).getConnection();
		return requireNonNull(this.connection);
	}

	/** Internal metadata recovery must not expose transaction controls through the public raw handle. */
	Connection metadataConnection() throws SQLException {
		Connection source = connection();
		return source instanceof PyranidRawConnection parent ? parent.metadataConnection() : source;
	}

	@Override
	public Statement createStatement() throws SQLException {
		return guardNewStatement(Statement.class, connection().createStatement());
	}

	@Override
	public PreparedStatement prepareStatement(String sql) throws SQLException {
		return prepareGuardedStatement(() -> connection().prepareStatement(sql), PreparedStatement.class);
	}

	@Override
	public CallableStatement prepareCall(String sql) throws SQLException {
		return prepareGuardedStatement(() -> connection().prepareCall(sql), CallableStatement.class);
	}

	@Override
	public String nativeSQL(String sql) throws SQLException {
		return connection().nativeSQL(sql);
	}

	@Override
	public void setAutoCommit(boolean autoCommit) {
		throw guardedOperation("setAutoCommit");
	}

	@Override
	public boolean getAutoCommit() throws SQLException {
		return connection().getAutoCommit();
	}

	@Override
	public void commit() {
		throw guardedOperation("commit");
	}

	@Override
	public void rollback() {
		throw guardedOperation("rollback");
	}

	@Override
	public void close() {
		throw guardedOperation("close");
	}

	@Override
	public boolean isClosed() throws SQLException {
		return connection().isClosed();
	}

	@Override
	public DatabaseMetaData getMetaData() throws SQLException {
		return guard(DatabaseMetaData.class, connection().getMetaData());
	}

	@Override
	public void setReadOnly(boolean readOnly) {
		throw guardedOperation("setReadOnly");
	}

	@Override
	public boolean isReadOnly() throws SQLException {
		return connection().isReadOnly();
	}

	@Override
	public void setCatalog(String catalog) {
		throw guardedOperation("setCatalog");
	}

	@Override
	public String getCatalog() throws SQLException {
		return connection().getCatalog();
	}

	@Override
	public void setTransactionIsolation(int level) {
		throw guardedOperation("setTransactionIsolation");
	}

	@Override
	public int getTransactionIsolation() throws SQLException {
		return connection().getTransactionIsolation();
	}

	@Override
	public SQLWarning getWarnings() throws SQLException {
		return guard(SQLWarning.class, connection().getWarnings());
	}

	@Override
	public void clearWarnings() throws SQLException {
		assertUsable();
		connection().clearWarnings();
	}

	@Override
	public Statement createStatement(int resultSetType,
																	 int resultSetConcurrency) throws SQLException {
		return guardNewStatement(Statement.class, connection().createStatement(resultSetType, resultSetConcurrency));
	}

	@Override
	public PreparedStatement prepareStatement(String sql,
																						int resultSetType,
																						int resultSetConcurrency) throws SQLException {
		return prepareGuardedStatement(() -> connection().prepareStatement(sql, resultSetType, resultSetConcurrency), PreparedStatement.class);
	}

	@Override
	public CallableStatement prepareCall(String sql,
																			 int resultSetType,
																			 int resultSetConcurrency) throws SQLException {
		return prepareGuardedStatement(() -> connection().prepareCall(sql, resultSetType, resultSetConcurrency), CallableStatement.class);
	}

	@Override
	public Map<String, Class<?>> getTypeMap() throws SQLException {
		assertUsable();
		Map<String, Class<?>> types = connection().getTypeMap();
		return types == null ? null : java.util.Collections.unmodifiableMap(new java.util.HashMap<>(types));
	}

	@Override
	public void setTypeMap(Map<String, Class<?>> map) {
		throw guardedOperation("setTypeMap");
	}

	@Override
	public void setHoldability(int holdability) {
		throw guardedOperation("setHoldability");
	}

	@Override
	public int getHoldability() throws SQLException {
		return connection().getHoldability();
	}

	@Override
	public Savepoint setSavepoint() {
		throw guardedOperation("setSavepoint");
	}

	@Override
	public Savepoint setSavepoint(String name) {
		throw guardedOperation("setSavepoint");
	}

	@Override
	public void rollback(Savepoint savepoint) {
		throw guardedOperation("rollback");
	}

	@Override
	public void releaseSavepoint(Savepoint savepoint) {
		throw guardedOperation("releaseSavepoint");
	}

	@Override
	public Statement createStatement(int resultSetType,
																	 int resultSetConcurrency,
																	 int resultSetHoldability) throws SQLException {
		return guardNewStatement(Statement.class, connection().createStatement(resultSetType, resultSetConcurrency, resultSetHoldability));
	}

	@Override
	public PreparedStatement prepareStatement(String sql,
																						int resultSetType,
																						int resultSetConcurrency,
																						int resultSetHoldability) throws SQLException {
		return prepareGuardedStatement(() -> connection().prepareStatement(sql, resultSetType, resultSetConcurrency, resultSetHoldability), PreparedStatement.class);
	}

	@Override
	public CallableStatement prepareCall(String sql,
																			 int resultSetType,
																			 int resultSetConcurrency,
																			 int resultSetHoldability) throws SQLException {
		return prepareGuardedStatement(() -> connection().prepareCall(sql, resultSetType, resultSetConcurrency, resultSetHoldability), CallableStatement.class);
	}

	@Override
	public PreparedStatement prepareStatement(String sql,
																						int autoGeneratedKeys) throws SQLException {
		return prepareGuardedStatement(() -> connection().prepareStatement(sql, autoGeneratedKeys), PreparedStatement.class);
	}

	@Override
	public PreparedStatement prepareStatement(String sql,
																						int[] columnIndexes) throws SQLException {
		return prepareGuardedStatement(() -> connection().prepareStatement(sql, columnIndexes), PreparedStatement.class);
	}

	@Override
	public PreparedStatement prepareStatement(String sql,
																						String[] columnNames) throws SQLException {
		return prepareGuardedStatement(() -> connection().prepareStatement(sql, columnNames), PreparedStatement.class);
	}

	@Override
	public Clob createClob() throws SQLException {
		return guardCreated(Clob.class, connection().createClob(), Clob::free);
	}

	@Override
	public Blob createBlob() throws SQLException {
		return guardCreated(Blob.class, connection().createBlob(), Blob::free);
	}

	@Override
	public NClob createNClob() throws SQLException {
		return guardCreated(NClob.class, connection().createNClob(), NClob::free);
	}

	@Override
	public SQLXML createSQLXML() throws SQLException {
		return guardCreated(SQLXML.class, connection().createSQLXML(), SQLXML::free);
	}

	@Override
	public boolean isValid(int timeout) throws SQLException {
		return connection().isValid(timeout);
	}

	@Override
	public void setClientInfo(String name,
														String value) {
		throw guardedOperation("setClientInfo");
	}

	@Override
	public void setClientInfo(Properties properties) {
		throw guardedOperation("setClientInfo");
	}

	@Override
	public String getClientInfo(String name) throws SQLException {
		return connection().getClientInfo(name);
	}

	@Override
	public Properties getClientInfo() throws SQLException {
		assertUsable();
		Properties info = connection().getClientInfo();
		if (info == null) return null;
		Properties copy = new Properties();
		for (String name : info.stringPropertyNames()) copy.setProperty(name, info.getProperty(name));
		return copy;
	}

	@Override
	public Array createArrayOf(String typeName,
														 Object[] elements) throws SQLException {
		return guardCreated(Array.class, connection().createArrayOf(typeName, (Object[]) GuardedJdbcValue.argument(this, elements)), Array::free);
	}

	@Override
	public Struct createStruct(String typeName,
														 Object[] attributes) throws SQLException {
		return guard(Struct.class, connection().createStruct(typeName, (Object[]) GuardedJdbcValue.argument(this, attributes)));
	}

	@Override
	public void setSchema(String schema) {
		throw guardedOperation("setSchema");
	}

	@Override
	public String getSchema() throws SQLException {
		return connection().getSchema();
	}

	@Override
	public void abort(Executor executor) {
		throw guardedOperation("abort");
	}

	@Override
	public void setNetworkTimeout(Executor executor,
																int milliseconds) {
		throw guardedOperation("setNetworkTimeout");
	}

	@Override
	public int getNetworkTimeout() throws SQLException {
		return connection().getNetworkTimeout();
	}

	@Override
	public void beginRequest() {
		throw guardedOperation("beginRequest");
	}

	@Override
	public void endRequest() {
		throw guardedOperation("endRequest");
	}

	@Override
	public boolean setShardingKeyIfValid(ShardingKey shardingKey,
																			 ShardingKey superShardingKey,
																			 int timeout) {
		throw guardedOperation("setShardingKeyIfValid");
	}

	@Override
	public boolean setShardingKeyIfValid(ShardingKey shardingKey,
																			 int timeout) {
		throw guardedOperation("setShardingKeyIfValid");
	}

	@Override
	public void setShardingKey(ShardingKey shardingKey,
														 ShardingKey superShardingKey) {
		throw guardedOperation("setShardingKey");
	}

	@Override
	public void setShardingKey(ShardingKey shardingKey) {
		throw guardedOperation("setShardingKey");
	}

	@Override
	public <T> T unwrap(Class<T> iface) throws SQLException {
		if (isWrapperFor(iface)) return iface.cast(this);
		throw new SQLException("Cannot unwrap a Pyranid-managed connection to " + iface.getName());
	}

	@Override
	public boolean isWrapperFor(Class<?> iface) throws SQLException {
		assertUsable();
		if (iface == null) throw new SQLException("Expected a JDBC wrapper interface");
		return iface.isInterface() && iface.isInstance(this);
	}

	@FunctionalInterface
	private interface StatementPreparation<T extends Statement> {
		T prepare() throws SQLException;
	}

	private <T extends Statement> T prepareGuardedStatement(StatementPreparation<T> preparation, Class<T> statementType) throws SQLException {
		assertUsable();
		Transaction sqlite = this.sqliteTransaction;
		if (sqlite != null) sqlite.checkSqliteTransaction();
		try {
			return guardNewStatement(statementType, preparation.prepare());
		} catch (SQLException | RuntimeException | Error failure) {
			if (sqlite != null) sqlite.recordSqliteJdbcFailure(failure);
			throw failure;
		}
	}

	Object invoke(@NonNull Method method,
												@NonNull Object target,
												Object[] args) throws Throwable {
		requireNonNull(method);
		requireNonNull(target);

		Transaction sqlite = this.sqliteTransaction;
		boolean sqliteExecution = sqlite != null && switch (method.getName()) {
			case "execute", "executeQuery", "executeUpdate", "executeLargeUpdate", "executeBatch", "executeLargeBatch",
					"getMoreResults", "getGeneratedKeys", "next", "previous", "first", "last", "absolute", "relative",
					"beforeFirst", "afterLast", "updateRow", "insertRow", "deleteRow", "refreshRow" -> true;
			default -> false;
		};
		if (sqliteExecution) sqlite.checkSqliteTransaction();
		try {
			return method.invoke(target, args);
		} catch (InvocationTargetException e) {
			// Closing can finalize a partially stepped statement. Always allow cleanup, and remember its failure.
			if (sqlite != null && (sqliteExecution || "close".equals(method.getName())))
				sqlite.recordSqliteJdbcFailure(e.getCause());
			// SQLite runs every statement in the text given to these calls, so a commit that a throwing commit listener hid from
			// Pyranid's can be followed by a new BEGIN before any check. A SQLException can be SQLite's own report on the text, so
			// only another failure counts.
			if (sqliteExecution && runsSqlText(method, args) && !(e.getCause() instanceof SQLException))
				sqlite.recordSqliteDriverCallbackFailure();
			throw e.getCause();
		}
	}

	/** Whether the call is a {@code Statement.executeUpdate} or {@code executeLargeUpdate} of SQL text. */
	private static boolean runsSqlText(@NonNull Method method, Object[] args) {
		return ("executeUpdate".equals(method.getName()) || "executeLargeUpdate".equals(method.getName()))
				&& args != null && args.length > 0 && args[0] instanceof String;
	}

	@Override
	public String toString() {
		return "Pyranid-managed Connection";
	}

	/** Drivers can return the same native cursor or statement via getObject, metadata or a nested cursor. */
	boolean ownsResource(Object candidate) {
		if (candidate == this.borrowedCursor || candidate == this.borrowedStatement) return true;
		if (candidate instanceof Statement && this.borrowedCursor != null && !this.cursorStatementKnown) {
			try {
				this.borrowedStatement = this.borrowedCursor.getStatement();
				this.cursorStatementKnown = true;
			} catch (SQLException failure) {
				throw new DatabaseException("Unable to establish ownership of the cursor's statement", failure);
			}
		}
		return candidate == this.borrowedStatement;
	}

	void retain(GuardedJdbcValue view, Object nativeValue) {
		assertUsable();
		if (this.firstBorrowedView == null && (nativeValue == this.borrowedCursor || nativeValue == this.borrowedStatement)) {
			this.firstBorrowedView = view;
			this.firstBorrowedTarget = nativeValue;
			return;
		}
		if (this.activeViews == null) this.activeViews = new WeakHashMap<>();
		this.activeViews.put(view, nativeValue);
	}

	Object nativeValue(GuardedJdbcValue view) {
		assertUsable();
		return requireNonNull(findViewTarget(view));
	}

	private @Nullable Object findViewTarget(GuardedJdbcValue view) {
		if (view == this.firstBorrowedView) return this.firstBorrowedTarget;
		return this.activeViews == null ? null : this.activeViews.get(view);
	}

	void assertUsable() {
		if (this.released) throw expired();
		if (Thread.currentThread() != this.ownerThread)
			throw new IllegalStateException(this.crossThreadCancel
					? "Pyranid-managed JDBC handle may only be used on its callback's thread. "
							+ "Another thread may only call Statement.cancel() on a statement the callback created"
					: "Pyranid-managed JDBC handle may only be used on its callback's thread");
	}

	private static IllegalStateException expired() {
		return new IllegalStateException("Pyranid-managed JDBC handle is no longer valid outside its callback");
	}

	@NonNull
	private IllegalStateException guardedOperation(@NonNull String methodName) {
		requireNonNull(methodName);
		assertUsable();
		return new IllegalStateException(format(
				"Cannot call Connection.%s(...) on a Pyranid-managed Connection; use Pyranid transaction APIs instead",
				methodName));
	}
}
