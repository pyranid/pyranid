/*
 * Copyright 2026 Revetware LLC.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at https://www.apache.org/licenses/LICENSE-2.0
 */

package com.pyranid;

import org.jspecify.annotations.Nullable;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Proxy;
import java.sql.Array;
import java.sql.Blob;
import java.sql.CallableStatement;
import java.sql.Clob;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.JDBCType;
import java.sql.NClob;
import java.sql.ParameterMetaData;
import java.sql.PreparedStatement;
import java.sql.Ref;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.RowId;
import java.sql.SQLException;
import java.sql.SQLXML;
import java.sql.Statement;
import java.sql.Struct;
import java.sql.Types;
import java.sql.SQLFeatureNotSupportedException;
import java.util.Collection;
import java.util.HashSet;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

import static java.util.Objects.requireNonNull;

/** A view of exactly one standard JDBC interface. A driver may implement several on the same object. */
final class GuardedJdbcValue implements InvocationHandler {
	private static final Class<?>[] JDBC_TYPES = { Connection.class, CallableStatement.class, PreparedStatement.class,
			Statement.class, ResultSet.class, ResultSetMetaData.class, ParameterMetaData.class, DatabaseMetaData.class,
			Array.class, Struct.class, Ref.class, NClob.class, Clob.class, Blob.class, SQLXML.class, java.sql.Wrapper.class };

	// These exact overloads consume a column index and return plain values.
	private static final Map<Method, IndexedResultSetGetter> INDEXED_RESULT_SET_GETTERS = Map.of(
			indexedGetter("getBoolean"), ResultSet::getBoolean,
			indexedGetter("getByte"), ResultSet::getByte,
			indexedGetter("getShort"), ResultSet::getShort,
			indexedGetter("getInt"), ResultSet::getInt,
			indexedGetter("getLong"), ResultSet::getLong,
			indexedGetter("getFloat"), ResultSet::getFloat,
			indexedGetter("getDouble"), ResultSet::getDouble,
			indexedGetter("getString"), ResultSet::getString,
			indexedGetter("getBytes"), ResultSet::getBytes);

	@FunctionalInterface
	private interface IndexedResultSetGetter {
		@Nullable Object read(ResultSet rows, int index) throws SQLException;
	}

	private static Method indexedGetter(String name) {
		try {
			return ResultSet.class.getMethod(name, int.class);
		} catch (NoSuchMethodException failure) {
			throw new ExceptionInInitializerError(failure);
		}
	}

	private final @Nullable PyranidRawConnection scope;
	private final @Nullable Object mappedTarget;
	// Also available after a callback releases its target.
	private final Class<?> driverType;
	private final Class<?> viewType;
	private final boolean borrowed;
	private final boolean typeMapsUnsupported;
	private final @Nullable Statement parent;
	// Set on statement views that another thread may cancel. A no-arg cancel() goes to it before the thread check.
	private final @Nullable Cancellation cancellation;
	// Set once, before the view is returned, on the element rows of an array whose element type was checked.
	private boolean arrayElementRows;

	private GuardedJdbcValue(@Nullable PyranidRawConnection scope, Class<?> viewType, Object target,
			boolean borrowed, @Nullable Statement parent, @Nullable Cancellation cancellation, boolean typeMapsUnsupported) {
		this.typeMapsUnsupported = typeMapsUnsupported;
		this.scope = scope;
		this.cancellation = cancellation;
		this.mappedTarget = scope == null ? target : null;
		this.driverType = target.getClass();
		if (scope != null) scope.retain(this, target);
		this.viewType = viewType;
		this.borrowed = borrowed;
		this.parent = parent;
	}

	static PreparedStatement customizer(PyranidRawConnection scope, PreparedStatement statement, StatementCancellation cancellation) {
		return PreparedStatement.class.cast(proxy(new GuardedJdbcValue(scope, PreparedStatement.class, statement, true, null, cancellation, false)));
	}

	/** A {@link Statement#cancel()} that any thread may call. It decides for itself when it has expired. */
	@FunctionalInterface
	interface Cancellation {
		// JDBC: cancel() on a closed statement throws SQLException. A watchdog that catches only that keeps running.
		String STATEMENT_CLOSED = "Statement is closed";

		void cancel() throws SQLException;
	}

	private static Object proxy(GuardedJdbcValue handler) {
		Class<?> view = handler.viewType;
		return Proxy.newProxyInstance(view.getClassLoader(), new Class<?>[]{view}, handler);
	}

	private Object target() {
		return this.scope == null ? requireNonNull(this.mappedTarget) : this.scope.nativeValue(this);
	}

	static @Nullable Object wrap(@Nullable PyranidRawConnection scope, Class<?> declaredType, @Nullable Object value,
			boolean borrowed, @Nullable Statement parent) {
		return wrap(scope, declaredType, value, borrowed, parent, false);
	}

	static @Nullable Object mappedValue(@Nullable Object value, boolean typeMapsUnsupported) {
		return wrap(null, Object.class, value, false, null, typeMapsUnsupported);
	}

	private static @Nullable Object wrap(@Nullable PyranidRawConnection scope, Class<?> declaredType, @Nullable Object value,
			boolean borrowed, @Nullable Statement parent, boolean typeMapsUnsupported) {
		if (value == null || declaredType.isPrimitive() || isPlainValue(value, 2)) return value;
		Object result = wrapLeaf(scope, declaredType, value, borrowed, parent, typeMapsUnsupported);
		if (result == value && JdbcValueContainers.isContainer(value))
			return JdbcValueContainers.transform(value, element -> wrapLeaf(scope, Object.class, element, false, null, typeMapsUnsupported));
		return result;
	}

	private static Object wrapLeaf(@Nullable PyranidRawConnection scope, Class<?> declaredType, Object value,
			boolean borrowed, @Nullable Statement parent, boolean typeMapsUnsupported) {
		ValueType type = VALUE_TYPES.get(value.getClass());
		Class<?> view = type instanceof JdbcView jdbc ? jdbc.type() : null;
		if (view != null && declaredType != Object.class && DECLARED_VIEWS.contains(declaredType))
			view = declaredType;
		if (view == null) {
			if (type == Shape.CONNECTION_CARRIER)
				throw new DatabaseException("A driver-specific JDBC value exposing its connection requires a typed raw connection");
			return value;
		}
		// A RowId that also implements a guarded interface cannot be returned as a native value. Preserve
		// the declared return type of getRowId(), and prefer RowId to Wrapper for generic row-ID reads.
		if (declaredType == RowId.class || (declaredType == Object.class && view == java.sql.Wrapper.class && value instanceof RowId))
			view = RowId.class;
		GuardedJdbcValue existing = handler(value);
		if (existing != null && existing.scope == scope && existing.viewType == view) return value;
		if (view == Connection.class) return requireConnection(scope);
		if (scope == null && view == ResultSet.class) {
			DatabaseException refused = new DatabaseException("A JDBC cursor cannot leave its mapping callback; consume it inside a RowMapper using row.resultSet()");
			try { ((ResultSet) value).close(); }
			catch (SQLException | RuntimeException | Error cleanup) { if (cleanup != refused) refused.addSuppressed(cleanup); }
			throw refused;
		}
		if (scope == null && (Statement.class.isAssignableFrom(view) || view == DatabaseMetaData.class))
			throw new DatabaseException("Mapped JDBC values cannot expose a statement or connection");
		boolean owned = borrowed || (scope != null && scope.ownsResource(value));
		// In a raw callback another thread may cancel a statement the callback created, but not one Pyranid is running.
		Cancellation cancellation = scope != null && !owned && Statement.class.isAssignableFrom(view)
				? scope.cancellation((Statement) value) : null;
		return proxy(new GuardedJdbcValue(scope, view, value, owned, parent, cancellation, typeMapsUnsupported));
	}

	private static PyranidRawConnection requireConnection(@Nullable PyranidRawConnection scope) {
		if (scope == null) throw new DatabaseException("Mapped JDBC values cannot expose a connection");
		return scope;
	}

	private static final Set<Class<?>> DECLARED_VIEWS = Set.of(JDBC_TYPES);

	private interface ValueType {}
	private enum Shape implements ValueType { PLAIN, CONTAINER, CONNECTION_CARRIER }
	private record JdbcView(Class<?> type) implements ValueType {}

	private static final ClassValue<ValueType> VALUE_TYPES = new ClassValue<>() {
		@Override protected ValueType computeValue(Class<?> type) {
			for (Class<?> view : JDBC_TYPES)
				if (view.isAssignableFrom(type)) return new JdbcView(view);
			if (type.isArray()) {
				Class<?> component = type.getComponentType();
				// An array class is final even when its elements can be subtypes (e.g. Object[][]).
				if (component.isPrimitive() || (Modifier.isFinal(component.getModifiers()) && isPlainClass(component)))
					return Shape.PLAIN;
				return Shape.CONTAINER;
			}
			if (exposesConnection(type)) return Shape.CONNECTION_CARRIER;
			if (Map.class.isAssignableFrom(type) || Collection.class.isAssignableFrom(type)) return Shape.CONTAINER;
			return Shape.PLAIN;
		}
	};

	// Some driver values, including Oracle OPAQUE, have no standard JDBC interface and publish their connection directly.
	private static boolean exposesConnection(Class<?> type) {
		if (javax.sql.DataSource.class.isAssignableFrom(type) || javax.sql.PooledConnection.class.isAssignableFrom(type))
			return true;
		for (Method method : type.getMethods()) {
			if (Modifier.isStatic(method.getModifiers())) continue;
			Class<?> result = method.getReturnType();
			if (Connection.class.isAssignableFrom(result) || javax.sql.DataSource.class.isAssignableFrom(result)
					|| javax.sql.PooledConnection.class.isAssignableFrom(result) || Statement.class.isAssignableFrom(result)
					|| ResultSet.class.isAssignableFrom(result)) return true;
		}
		return false;
	}

	static boolean isPlainClass(Class<?> type) {
		return knownValueType(type) == Shape.PLAIN;
	}

	private static @Nullable ValueType knownValueType(Class<?> type) {
		try {
			return VALUE_TYPES.get(type);
		} catch (LinkageError | SecurityException unavailable) {
			// An optional driver type can be absent from a public method signature. A failed inspection
			// cannot prove a class plain. Only an actual value inside a managed callback needs the guard.
			return null;
		}
	}

	// A driver may return the same child under many keys. Bound repeated scans of that child and let
	// the identity-aware traversal visit larger shared children once. Flat root containers keep their full scan.
	private static final int MAX_NESTED_ENTRIES = 64;

	private static boolean isPlainValue(@Nullable Object value, int containerLevels) {
		if (value == null) return true;
		ValueType type = knownValueType(value.getClass());
		if (type != Shape.CONTAINER || containerLevels == 0) return type == Shape.PLAIN;

		int remaining = containerLevels == 1 ? MAX_NESTED_ENTRIES : Integer.MAX_VALUE;
		if (value instanceof Object[] array) {
			if (array.length > remaining) return false;
			for (Object item : array) if (!isPlainValue(item, containerLevels - 1)) return false;
		} else if (value instanceof Map<?, ?> map) {
			for (Map.Entry<?, ?> entry : map.entrySet()) {
				if (remaining-- == 0 || !isPlainValue(entry.getKey(), containerLevels - 1)
						|| !isPlainValue(entry.getValue(), containerLevels - 1)) return false;
			}
		} else {
			for (Object item : (Collection<?>) value)
				if (remaining-- == 0 || !isPlainValue(item, containerLevels - 1)) return false;
		}
		return true;
	}

	private static @Nullable GuardedJdbcValue handler(Object value) {
		if (!Proxy.isProxyClass(value.getClass())) return null;
		return Proxy.getInvocationHandler(value) instanceof GuardedJdbcValue guard ? guard : null;
	}

	static boolean registerBuiltInArrayCleanup(Array array, StatementContext<?> context) {
		GuardedJdbcValue view = handler(array);
		while (view != null && view.scope != null) {
			if (view.scope.registerBuiltInArrayCleanup(view, context)) return true;
			// A nested binding callback can wrap an enclosing callback's array.
			view = handler(view.target());
		}
		return false;
	}

	/** Describes a mapping mismatch without exposing a driver object or depending on a callback still being active. */
	static String describeValueType(Object value) {
		GuardedJdbcValue guard = handler(value);
		if (guard == null) return value.getClass().getTypeName();
		return guard.viewType.getTypeName() + " (driver class " + guard.driverType.getTypeName() + ")";
	}

	/** Used only when the executing lease has verified the target driver's statement by identity. */
	static @Nullable Object bindingArgument(@Nullable Object value) {
		if (value == null) return null;
		if (JdbcValueContainers.isContainer(value))
			return JdbcValueContainers.transform(value, GuardedJdbcValue::bindingLeaf);
		return bindingLeaf(value);
	}

	private static Object bindingLeaf(Object value) {
		GuardedJdbcValue guard = handler(value);
		return argumentLeaf(guard == null ? null : guard.scope, value);
	}

	private static final ClassValue<Boolean> CUSTOM_JDBC_CONVERTER = new ClassValue<>() {
		@Override protected Boolean computeValue(Class<?> type) {
			if (java.sql.SQLData.class.isAssignableFrom(type)) return true;
			// ojdbc gives these vendor conversions its physical connection or a native Datum.
			if (switch (type.getName()) {
				case "oracle.sql.ORAData", "oracle.sql.CustomDatum", "oracle.jdbc.OracleData",
						"oracle.sql.ORADataFactory", "oracle.sql.CustomDatumFactory", "oracle.jdbc.OracleDataFactory" -> true;
				default -> false;
			}) return true;
			for (Class<?> api : type.getInterfaces()) if (get(api)) return true;
			return type.getSuperclass() != null && get(type.getSuperclass());
		}
	};

	/**
	 * The part of a connection's JDBC type map that can make the driver run application code ({@code SQLData} or an
	 * Oracle factory). Drivers apply a type map by SQL type name, and only to values of user-defined types.
	 */
	static final class TypeMap {
		static final TypeMap NONE = new TypeMap(false, false, Set.of(), false);
		static final TypeMap UNSUPPORTED = new TypeMap(true, false, Set.of(), false);
		// Standard JDBC types that are never user-defined, so a driver applies the map to them only by their SQL type name.
		// ARRAY and SQLXML are not among them: an Oracle collection is a user-defined type that a map can name, and Oracle
		// reports its user-defined XMLTYPE as SQLXML.
		private static final Set<Integer> BUILT_IN_TYPES = Set.of(Types.BIT, Types.TINYINT, Types.SMALLINT, Types.INTEGER,
				Types.BIGINT, Types.FLOAT, Types.REAL, Types.DOUBLE, Types.NUMERIC, Types.DECIMAL, Types.CHAR, Types.VARCHAR,
				Types.LONGVARCHAR, Types.DATE, Types.TIME, Types.TIMESTAMP, Types.BINARY, Types.VARBINARY, Types.LONGVARBINARY,
				Types.NULL, Types.BLOB, Types.CLOB, Types.DATALINK, Types.BOOLEAN, Types.ROWID, Types.NCHAR,
				Types.NVARCHAR, Types.LONGNVARCHAR, Types.NCLOB, Types.REF_CURSOR, Types.TIME_WITH_TIMEZONE,
				Types.TIMESTAMP_WITH_TIMEZONE);
		private final boolean unsupported;
		private final boolean converters;
		private final Set<String> convertedNames;
		private final boolean convertsAnyName;

		private TypeMap(boolean unsupported, boolean converters, Set<String> convertedNames, boolean convertsAnyName) {
			this.unsupported = unsupported;
			this.converters = converters;
			this.convertedNames = convertedNames;
			this.convertsAnyName = convertsAnyName;
		}

		/** The driver cannot report a type map, so locator reads must not pass one either. */
		boolean unsupported() {
			return this.unsupported;
		}

		boolean hasConverters() {
			return this.converters;
		}

		/** Whether the driver could apply the map to a value of this type, as a column, element or attribute. */
		boolean canConvert(int jdbcType, @Nullable String typeName) {
			if (!this.converters) return false;
			if (this.convertsAnyName) return true;
			// The declared type does not decide: an Oracle object column can hold an instance of a subtype that the map names.
			if (jdbcType == Types.STRUCT || jdbcType == Types.DISTINCT || jdbcType == Types.REF || jdbcType == Types.JAVA_OBJECT)
				return true;
			String name = unqualifiedTypeName(typeName);
			if (name == null) return !BUILT_IN_TYPES.contains(jdbcType);
			return this.convertedNames.contains(name);
		}
	}

	// Drivers differ in case and in whether a key needs its schema, so compare unqualified names without case. A name
	// that matches by accident only makes Pyranid refuse a read.
	private static @Nullable String unqualifiedTypeName(@Nullable String typeName) {
		if (typeName == null) return null;
		String name = typeName.replace("\"", "").trim().toUpperCase(Locale.ROOT);
		int separator = name.lastIndexOf('.');
		if (separator >= 0 && separator < name.length() - 1) name = name.substring(separator + 1);
		return name.isEmpty() ? null : name;
	}

	/** A pooled connection may already have mappings which cause the driver to call application SQLData/factories. */
	static TypeMap configuredTypeMap(Connection connection) throws SQLException {
		Map<?, ?> types;
		try {
			types = connection.getTypeMap();
		} catch (SQLFeatureNotSupportedException | UnsupportedOperationException | AbstractMethodError unavailable) {
			if (JdbcFallbacks.isTerminal(unavailable)) throw unavailable;
			return TypeMap.UNSUPPORTED;
		} catch (SQLException failure) {
			if (JdbcFallbacks.isTerminal(failure)) throw failure;
			String state = failure.getSQLState();
			if (state != null && (state.startsWith("0A") || state.equals("HYC00") || state.equals("S1C00"))) return TypeMap.UNSUPPORTED;
			throw failure;
		}
		if (types == null || types.isEmpty()) return TypeMap.NONE;
		Set<String> convertedNames = new HashSet<>();
		boolean convertsAnyName = false;
		for (Map.Entry<?, ?> entry : types.entrySet()) {
			if (entry.getValue() instanceof Class<?> mappedClass && !CUSTOM_JDBC_CONVERTER.get(mappedClass)) continue;
			// A key that is not a type name cannot be matched safely, so treat it as naming every type.
			String name = entry.getKey() instanceof String key ? unqualifiedTypeName(key) : null;
			if (name == null) convertsAnyName = true;
			else convertedNames.add(name);
		}
		if (convertedNames.isEmpty() && !convertsAnyName) return TypeMap.NONE;
		return new TypeMap(false, true, Set.copyOf(convertedNames), convertsAnyName);
	}

	static void checkTypeMappedColumns(ResultSet rows, TypeMap types) throws SQLException {
		if (!types.hasConverters()) return;
		ResultSetMetaData metadata = rows.getMetaData();
		if (metadata == null) throw configuredConversionFailure("this result");
		int count = metadata.getColumnCount();
		if (count < 1) throw configuredConversionFailure("this result");
		for (int column = 1; column <= count; column++) checkTypeMappedColumn(metadata, column, types);
	}

	private static void checkTypeMappedColumn(ResultSetMetaData metadata, int column, TypeMap types) throws SQLException {
		int jdbcType = metadata.getColumnType(column);
		String typeName = optionalName(() -> metadata.getColumnTypeName(column));
		if (!types.canConvert(jdbcType, typeName)) return;
		String label = optionalName(() -> metadata.getColumnLabel(column));
		throw configuredConversionFailure("column " + column + " (" + (label == null ? "" : label + ": ")
				+ describeType(jdbcType, typeName) + ")");
	}

	/** Reading array elements applies the map to them, so the element type decides, as it does for a column. */
	static void checkArrayElements(Array array, TypeMap types) throws SQLException {
		checkArrayElements(array, types, true);
	}

	private static void checkArrayElements(Array array, TypeMap types, boolean nestedArraysChecked) throws SQLException {
		if (!types.hasConverters()) return;
		int baseType;
		try {
			baseType = array.getBaseType();
		} catch (SQLException | RuntimeException | AbstractMethodError unavailable) {
			if (JdbcFallbacks.isTerminal(unavailable)) throw unavailable;
			SQLException refusal = configuredConversionFailure("SQL ARRAY elements of an unknown type");
			refusal.initCause(unavailable);
			throw refusal;
		}
		String typeName = optionalName(array::getBaseTypeName);
		if (types.canConvert(baseType, typeName))
			throw configuredConversionFailure("SQL ARRAY elements (" + describeType(baseType, typeName) + ")");
		// Elements that are themselves arrays are checked the same way when they are read, unless the caller
		// cannot check them then.
		if (!nestedArraysChecked && baseType == Types.ARRAY)
			throw configuredConversionFailure("SQL ARRAY elements (" + describeType(baseType, typeName) + ") of a returned "
					+ "java.sql.Array, which reads nested arrays without the type map; read the column as a nested Java array "
					+ "such as Object[][]");
	}

	/**
	 * Checks every SQL array in a value that is returned as a mapped locator, including arrays inside driver-provided
	 * containers. The locator reads its elements, and any nested arrays, with an empty type map, so nested arrays are
	 * refused here: their elements cannot be checked when they are read.
	 */
	static void checkContainedArrays(Object value, TypeMap types) throws SQLException {
		if (!types.hasConverters()) return;
		if (value instanceof Array array) {
			checkArrayElements(array, types, false);
			return;
		}
		if (!JdbcValueContainers.isContainer(value)) return;
		SQLException[] refusal = new SQLException[1];
		JdbcValueContainers.transform(value, leaf -> {
			if (refusal[0] == null && leaf instanceof Array array) {
				try { checkArrayElements(array, types, false); }
				catch (SQLException failure) { refusal[0] = failure; }
			}
			return leaf;
		});
		if (refusal[0] != null) throw refusal[0];
	}

	private interface NameReader { @Nullable String read() throws SQLException; }

	// A name that cannot be read counts as unknown. Some drivers throw unchecked exceptions here, for example ojdbc
	// for the user-defined columns of implicit results.
	private static @Nullable String optionalName(NameReader reader) throws SQLException {
		try {
			return reader.read();
		} catch (SQLException | RuntimeException | AbstractMethodError unavailable) {
			if (JdbcFallbacks.isTerminal(unavailable)) throw unavailable;
			return null;
		}
	}

	private static String describeType(int jdbcType, @Nullable String typeName) {
		String jdbcName;
		try { jdbcName = JDBCType.valueOf(jdbcType).getName(); }
		catch (IllegalArgumentException vendorType) { jdbcName = "JDBC type " + jdbcType; }
		return typeName == null || typeName.isBlank() || typeName.equalsIgnoreCase(jdbcName) ? jdbcName : jdbcName + " " + typeName;
	}

	private static SQLException configuredConversionFailure(String value) {
		return new ConversionRefusal("Configured JDBC type conversions require a typed raw connection for " + value);
	}

	/** Pyranid's own refusal, as distinct from a driver's {@link SQLFeatureNotSupportedException}. */
	static final class ConversionRefusal extends SQLFeatureNotSupportedException {
		private static final long serialVersionUID = 1L;

		private ConversionRefusal(String message) {
			super(message);
		}
	}

	static @Nullable Object argument(@Nullable PyranidRawConnection scope, @Nullable Object value) {
		if (value == null) return null;
		if (JdbcValueContainers.isContainer(value))
			return JdbcValueContainers.transform(value, element -> argumentLeaf(scope, element));
		return argumentLeaf(scope, value);
	}

	private static Object argumentLeaf(@Nullable PyranidRawConnection scope, Object value) {
		GuardedJdbcValue guard = handler(value);
		if (guard != null && guard.scope != null) {
			guard.scope.assertUsable();
			if (guard.scope != scope) throw new IllegalStateException("JDBC value belongs to another callback");
		}
		Object target = guard == null ? value : guard.target();
		if (CUSTOM_JDBC_CONVERTER.get(target.getClass()))
			throw new DatabaseException("Custom JDBC type conversions require a typed raw connection");
		if (guard == null) return target;
		if (target instanceof Connection || target instanceof Statement || target instanceof ResultSet
				|| target instanceof DatabaseMetaData || target instanceof ParameterMetaData || target instanceof ResultSetMetaData)
			throw new IllegalStateException("Cannot bind a JDBC connection, cursor, statement, or metadata handle");
		// A caller-provided statement may forward the argument to a managed statement, which can perform the
		// conversion itself. Keep mapped values public until then. For a view made by the delegated callback
		// itself, target is exactly the representation that the caller's statement or connection supplied.
		if (guard.scope == null && scope != null && scope.delegatesBinding()) return value;
		return target;
	}

	private boolean isMappedLocator() {
		return this.scope == null && (this.viewType == Array.class || this.viewType == Struct.class || this.viewType == Ref.class
				|| this.viewType == RowId.class || this.viewType == Blob.class || this.viewType == Clob.class || this.viewType == NClob.class || this.viewType == SQLXML.class);
	}

	private boolean equalsView(Object proxy, @Nullable Object other) {
		if (proxy == other) return true;
		if (other == null || !isMappedLocator()) return false;
		GuardedJdbcValue peer = handler(other);
		// A driver class that compares its own instances need not recognize their JDBC views. Compare like views only.
		if (peer == null || peer.scope != null || peer.viewType != this.viewType) return false;
		Object target = target();
		Object peerTarget = peer.target();
		// Never hand a native locator to another implementation's equals(), including an application-supplied wrapper.
		return target == peerTarget || (this.driverType == peer.driverType && !Proxy.isProxyClass(this.driverType)
				&& target.equals(peerTarget));
	}

	@Override
	public @Nullable Object invoke(Object proxy, Method method, Object @Nullable [] args) throws Throwable {
		if (method.getDeclaringClass() == Object.class) {
			return switch (method.getName()) {
				case "equals" -> equalsView(proxy, requireNonNull(args)[0]);
				case "hashCode" -> isMappedLocator() ? target().hashCode() : System.identityHashCode(proxy);
				case "toString" -> this.scope == null ? target().toString() : "Pyranid-managed " + this.viewType.getSimpleName();
				default -> throw new UnsupportedOperationException(method.getName());
			};
		}
		if (!method.getDeclaringClass().isAssignableFrom(this.viewType))
			throw new SQLException("Method does not belong to the guarded JDBC interface");
		if (this.borrowed && this.scope != null && this.viewType == ResultSet.class
				&& args != null && args.length == 1 && args[0] instanceof Integer index) {
			IndexedResultSetGetter getter = INDEXED_RESULT_SET_GETTERS.get(method);
			if (getter != null)
				return getter.read((ResultSet) target(), index);
		}
		String name = method.getName();
		if (this.cancellation != null && name.equals("cancel") && method.getParameterCount() == 0) {
			this.cancellation.cancel();
			return null;
		}
		if (this.scope != null) this.scope.assertUsable();
		if (this.scope != null && name.equals("free") && method.getParameterCount() == 0 && this.scope.freeBindingResource(target()))
			return null;
		if (this.scope == null && this.viewType == Array.class && name.equals("getResultSet"))
			throw new SQLException("Mapped JDBC arrays do not expose driver cursors");
		if (name.equals("isWrapperFor") || name.equals("unwrap")) {
			if (!(requireNonNull(args)[0] instanceof Class<?> requested)) throw new SQLException("Expected a JDBC wrapper interface");
			boolean supported = requested.isInterface() && requested.isInstance(proxy);
			if (name.equals("isWrapperFor")) return supported;
			if (supported) return proxy;
			throw new SQLException("Cannot unwrap Pyranid-managed " + this.viewType.getSimpleName() + " to " + requested.getName());
		}
		if (name.equals("getConnection") && method.getReturnType() == Connection.class)
			return requireConnection(this.scope);
		if (name.equals("getStatement") && method.getReturnType() == Statement.class) {
			if (this.scope == null) return null;
			if (this.parent != null) return this.parent;
		}
		if (this.borrowed && changesOwnedResource(name))
			throw new IllegalStateException("Cannot call " + name + " on Pyranid's active " + this.viewType.getSimpleName());

		Object[] driverArgs = args;
		if (args != null) {
			Class<?>[] parameterTypes = method.getParameterTypes();
			for (int index = 0; index < args.length; index++) {
				Object supplied = driverArgs[index];
				Object converted;
				if (parameterTypes[index] == Map.class) {
					if (supplied != null && !((Map<?, ?>) supplied).isEmpty())
						throw new SQLFeatureNotSupportedException("Custom JDBC type maps require a typed raw connection");
					converted = Map.of();
				} else {
					if (name.equals("getObject") && supplied instanceof Class<?> type && CUSTOM_JDBC_CONVERTER.get(type))
						throw new SQLFeatureNotSupportedException("Custom SQLData readers require a typed raw connection");
					converted = argument(this.scope, supplied);
				}
				if (converted != supplied) {
					// An InvocationHandler caller may retain its argument array. Keep native locators private.
					if (driverArgs == args) driverArgs = args.clone();
					driverArgs[index] = converted;
				}
			}
		}
		if (this.cancellation instanceof PyranidRawConnection.CrossThreadCancel crossThread && name.equals("close")
				&& method.getParameterCount() == 0) {
			requireNonNull(this.scope).closeStatement(crossThread, method);
			return null;
		}
		Object value;
		if (this.scope != null) {
			boolean mapsValue = name.equals("getObject") || name.equals("getArray") || name.equals("getAttributes")
					|| (this.viewType == Array.class && name.equals("getResultSet"));
			if (mapsValue) {
				TypeMap types = this.scope.configuredTypeMap();
				if (types.hasConverters()) checkConvertibleRead(types, name, driverArgs);
			}
			value = this.scope.invoke(method, this.target(), driverArgs);
		} else {
			value = invokeMappedValue(method, driverArgs);
		}
		if (value == null) return null;
		Class<?> declaredType = method.getReturnType();
		if (name.equals("getObject") && args != null && args.length == 2 && args[1] instanceof Class<?> requested)
			declaredType = requested;
		boolean ownerReference = name.equals("getStatement") || name.equals("getResultSet") || name.equals("getGeneratedKeys");
		Statement resultParent = proxy instanceof Statement statement && declaredType == ResultSet.class ? statement : null;
		Object result = wrap(this.scope, declaredType, value, this.borrowed && ownerReference, resultParent, this.typeMapsUnsupported);
		if (result != value && !declaredType.isInstance(result))
			throw new SQLException("Cannot expose driver-specific JDBC value as " + declaredType.getName());
		if (this.viewType == Array.class && name.equals("getResultSet")) {
			GuardedJdbcValue elementRows = handler(result);
			if (elementRows != null) elementRows.arrayElementRows = true;
		}
		return result;
	}

	// Only reads that the type map could apply to are refused. Other values read as they would without the map.
	private void checkConvertibleRead(TypeMap types, String name, Object @Nullable [] args) throws SQLException {
		if (this.viewType == ResultSet.class && args != null && args.length > 0) {
			// The array that produced these rows passed the same check for its elements, and some drivers
			// (Oracle) have no metadata for such rows.
			if (this.arrayElementRows) return;
			ResultSet rows = (ResultSet) target();
			ResultSetMetaData metadata = rows.getMetaData();
			if (metadata == null) throw configuredConversionFailure("this result");
			int column = args[0] instanceof Integer index ? index : rows.findColumn((String) args[0]);
			checkTypeMappedColumn(metadata, column, types);
		} else if (this.viewType == Array.class) {
			checkArrayElements((Array) target(), types);
		} else {
			// Struct attributes, Ref targets and procedure results have no type information to check first.
			throw configuredConversionFailure(this.viewType.getSimpleName() + "." + name + "()");
		}
	}

	private @Nullable Object invokeMappedValue(Method method, Object @Nullable [] args) throws Throwable {
		// The locator may outlive its statement. Keep later reads independent of the connection's current type map.
		if (!this.typeMapsUnsupported && this.viewType == Struct.class && method.getName().equals("getAttributes") && method.getParameterCount() == 0)
			return ((Struct) target()).getAttributes(Map.of());
		if (!this.typeMapsUnsupported && this.viewType == Ref.class && method.getName().equals("getObject") && method.getParameterCount() == 0)
			return ((Ref) target()).getObject(Map.of());
		if (!this.typeMapsUnsupported && this.viewType == Array.class && method.getName().equals("getArray")) {
			if (method.getParameterCount() == 0) return ((Array) target()).getArray(Map.of());
			if (method.getParameterCount() == 2) return ((Array) target()).getArray((long) requireNonNull(args)[0], (int) args[1], Map.of());
		}
		try { return method.invoke(this.target(), args); }
		catch (InvocationTargetException exception) { throw exception.getCause(); }
	}

	private boolean changesOwnedResource(String name) {
		if (this.viewType == ResultSet.class) {
			return name.startsWith("update") || switch (name) {
				case "close", "next", "previous", "first", "last", "absolute", "relative", "beforeFirst", "afterLast",
						"moveToInsertRow", "moveToCurrentRow", "insertRow", "deleteRow", "refreshRow", "cancelRowUpdates" -> true;
				default -> false;
			};
		}
		return Statement.class.isAssignableFrom(this.viewType) && (name.startsWith("execute") || switch (name) {
			case "close", "closeOnCompletion", "cancel", "getMoreResults", "addBatch", "clearBatch" -> true;
			default -> false;
		});
	}
}
