/*
 * Copyright 2026 Revetware LLC.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may obtain a copy of the License at https://www.apache.org/licenses/LICENSE-2.0
 */
package com.pyranid;

import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Wrapper;
import java.util.AbstractList;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class GuardedJdbcValueTests {
	private static final class NativeWrapper extends ArrayList<String> implements Wrapper {
		@Override public boolean isWrapperFor(Class<?> type) { return true; }
		@Override public <T> T unwrap(Class<T> type) { throw new AssertionError("Must not consult the native wrapper"); }
	}

	private static final class ConnectionMap extends HashMap<String, Object> {
		public Connection nativeConnection() { throw new AssertionError("Inspection must not call the accessor"); }
	}

	@Test
	void nestedWrapperGetsOnlyItsStandardViewAndContainerAliasesSurvive() throws SQLException {
		Wrapper source = new NativeWrapper();
		Wrapper[][] arrays = new Wrapper[][]{{source}};
		Object[] cycle = new Object[2];
		cycle[0] = cycle;
		cycle[1] = Map.of("aliases", List.of(arrays, source));

		Object[] guarded = (Object[]) PyranidRawConnection.guardMappedValue(cycle);
		assertNotSame(cycle, guarded);
		assertSame(guarded, guarded[0]);
		List<?> aliases = (List<?>) ((Map<?, ?>) guarded[1]).get("aliases");
		Wrapper view = ((Wrapper[][]) aliases.get(0))[0][0];
		assertNotSame(source, view);
		assertSame(view, aliases.get(1));
		assertSame(view, view.unwrap(Wrapper.class));
		assertFalse(view.isWrapperFor(Object.class));
		assertThrows(SQLException.class, () -> view.unwrap(Connection.class));
		assertThrows(SQLException.class, () -> view.unwrap(NativeWrapper.class));
	}

	@Test
	void manyAliasesOfALargeNestedListDoNotRescanItsElementsForEachAlias() {
		class CountingList extends AbstractList<Integer> {
			int elementReads;

			@Override public int size() { return 1_024; }
			@Override public Integer get(int index) {
				++elementReads;
				return java.util.Objects.checkIndex(index, size());
			}
		}
		var child = new CountingList();
		var aliases = Collections.nCopies(128, child);
		assertSame(aliases, PyranidRawConnection.guardMappedValue(aliases));
		assertTrue(child.elementReads <= 2 * child.size(), () -> "Shared list was read " + child.elementReads + " times");
	}

	@Test
	void aJdbcWrapperThatIsAlsoACollectionExpiresWithItsCallbackWhenUsedAsAMapKey() throws SQLException {
		var key = new NativeWrapper();
		key.add("ordinary element");
		var original = Map.of(key, List.of(1, 2));
		var scope = new PyranidRawConnection(connectionWithTypeMap(Map.of()));
		Wrapper guardedKey;
		try {
			var guarded = (Map<?, ?>) GuardedJdbcValue.wrap(scope, Object.class, original, false, null);
			guardedKey = assertInstanceOf(Wrapper.class, guarded.keySet().iterator().next());
			assertNotSame(key, guardedKey);
			assertEquals(List.of(1, 2), guarded.get(guardedKey));
			assertFalse(guardedKey.isWrapperFor(NativeWrapper.class));
		} finally {
			scope.release();
		}
		assertThrows(IllegalStateException.class, () -> guardedKey.isWrapperFor(Wrapper.class));
	}

	@Test
	void nestedObjectsCannotReopenTheOwnedCursorOrReexecuteItsStatement() throws SQLException {
		for (boolean crossThreadCancel : List.of(false, true))
			assertOwnedCursorAndStatementStayClosedToCallbacks(crossThreadCancel);
	}

	private static void assertOwnedCursorAndStatementStayClosedToCallbacks(boolean crossThreadCancel) throws SQLException {
		var connection = connectionWithTypeMap(Map.of());
		var statement = stub(java.sql.Statement.class, (proxy, method, args) -> { throw new AssertionError(method); });
		java.sql.ResultSet nested = stub(java.sql.ResultSet.class, (proxy, method, args) -> switch (method.getName()) {
			case "next" -> true;
			case "getStatement" -> statement;
			default -> throw new AssertionError(method);
		});
		java.sql.ResultSet root = stub(java.sql.ResultSet.class, (proxy, method, args) -> switch (method.getName()) {
			case "getStatement" -> statement;
			case "getObject" -> args[0].equals(1) ? nested : proxy;
			default -> throw new AssertionError(method);
		});
		var scope = new PyranidRawConnection(connection, null, null, crossThreadCancel);
		try {
			var rows = scope.guardCallback(java.sql.ResultSet.class, root);
			var child = (java.sql.ResultSet) rows.getObject(1);
			assertTrue(child.next());
			assertThrows(IllegalStateException.class, () -> child.getStatement().execute("SELECT 1"));
			assertEquals("Cannot call cancel on Pyranid's active Statement",
					assertThrows(IllegalStateException.class, () -> child.getStatement().cancel()).getMessage());
			var owned = child.getStatement();
			// Even where callbacks may cancel their own statements from another thread, Pyranid's statement stays closed to it.
			String wrongThread = "Pyranid-managed JDBC handle may only be used on its callback's thread" + (crossThreadCancel
					? ". Another thread may only call Statement.cancel() on a statement the callback created" : "");
			var otherThread = java.util.concurrent.CompletableFuture.runAsync(() -> assertEquals(wrongThread,
					assertThrows(IllegalStateException.class, owned::cancel).getMessage()));
			otherThread.join();
			assertThrows(IllegalStateException.class, () -> ((java.sql.ResultSet) rows.getObject(2)).close());
			assertThrows(IllegalStateException.class, () -> ((java.sql.ResultSet) rows.getObject(2)).next());
		} finally {
			scope.release();
		}
	}

	@Test
	void everyViewOfAClosedRawStatementStopsReachingTheDriversCancel() throws Exception {
		var cancels = new java.util.concurrent.atomic.AtomicInteger();
		var statement = stub(java.sql.Statement.class, (proxy, method, args) -> switch (method.getName()) {
			case "cancel" -> { cancels.incrementAndGet(); yield null; }
			case "close" -> null;
			default -> throw new AssertionError(method);
		});
		var scope = new PyranidRawConnection(connectionWithTypeMap(Map.of()), null, null, true);
		java.sql.Statement reopened;
		try {
			// A driver may return the same object again, as a metadata cursor's getStatement() or a statement cache does.
			var first = (java.sql.Statement) GuardedJdbcValue.wrap(scope, java.sql.Statement.class, statement, false, null);
			var second = (java.sql.Statement) GuardedJdbcValue.wrap(scope, java.sql.Statement.class, statement, false, null);
			assertNotSame(first, second);
			java.util.concurrent.CompletableFuture.runAsync(() -> {
				try { second.cancel(); } catch (SQLException failure) { throw new AssertionError(failure); }
			}).join();
			assertEquals(1, cancels.get());
			first.close();
			assertEquals("Statement is closed", assertThrows(SQLException.class, second::cancel).getMessage());
			assertEquals("Statement is closed", assertThrows(SQLException.class, first::cancel).getMessage());
			reopened = (java.sql.Statement) GuardedJdbcValue.wrap(scope, java.sql.Statement.class, statement, false, null);
			reopened.cancel();
			assertEquals(2, cancels.get());
			assertEquals("Statement is closed", assertThrows(SQLException.class, second::cancel).getMessage());
		} finally {
			scope.release();
		}
		assertEquals("Statement is closed", assertThrows(SQLException.class, reopened::cancel).getMessage());
		assertEquals(2, cancels.get());
	}

	@Test
	void aRetainedRawStatementViewDoesNotKeepTheDriverStatementAfterRelease() throws Exception {
		var scope = new PyranidRawConnection(connectionWithTypeMap(Map.of()), null, null, true);
		var nativeStatement = new java.util.concurrent.atomic.AtomicReference<java.sql.Statement>(
				stub(java.sql.Statement.class, (proxy, method, args) -> { throw new AssertionError(method); }));
		var collected = new java.lang.ref.WeakReference<>(nativeStatement.get());
		var retained = (java.sql.Statement) GuardedJdbcValue.wrap(scope, java.sql.Statement.class, nativeStatement.get(), false, null);
		scope.release();
		nativeStatement.set(null);
		for (int attempt = 0; attempt < 100 && !collected.refersTo(null); attempt++) {
			System.gc();
			Thread.sleep(10);
		}
		assertTrue(collected.refersTo(null), "A retained view kept the driver's statement reachable after its callback returned");
		assertEquals("Statement is closed", assertThrows(SQLException.class, retained::cancel).getMessage());
	}

	@Test
	void closingAClosedRawStatementViewAgainDoesNotReachTheDriver() throws Exception {
		var closes = new java.util.concurrent.atomic.AtomicInteger();
		var cancels = new java.util.concurrent.atomic.AtomicInteger();
		var statement = stub(java.sql.Statement.class, (proxy, method, args) -> switch (method.getName()) {
			case "close" -> { closes.incrementAndGet(); yield null; }
			case "cancel" -> { cancels.incrementAndGet(); yield null; }
			default -> throw new AssertionError(method);
		});
		var scope = new PyranidRawConnection(connectionWithTypeMap(Map.of()), null, null, true);
		try {
			var first = (java.sql.Statement) GuardedJdbcValue.wrap(scope, java.sql.Statement.class, statement, false, null);
			var sibling = (java.sql.Statement) GuardedJdbcValue.wrap(scope, java.sql.Statement.class, statement, false, null);
			first.close();
			assertEquals(1, closes.get());
			// A statement cache may hand the same native statement to the callback's next prepare.
			var reused = (java.sql.Statement) GuardedJdbcValue.wrap(scope, java.sql.Statement.class, statement, false, null);
			first.close();
			sibling.close();
			assertEquals(1, closes.get(), "A second close reached a statement the driver had reused");
			reused.cancel();
			assertEquals(1, cancels.get());
			reused.close();
			assertEquals(2, closes.get());
		} finally {
			scope.release();
		}
	}

	@Test
	void aFailedRawStatementCloseRemainsVisibleToItsAliasesAndTryWithResources() throws SQLException {
		var driverFailure = new SQLException("could not finish close", "08006", 17);
		var closes = new java.util.concurrent.atomic.AtomicInteger();
		var statement = stub(Statement.class, (proxy, method, args) -> switch (method.getName()) {
			case "close" -> {
				if (closes.incrementAndGet() == 1) throw driverFailure;
				yield null;
			}
			case "isClosed" -> closes.get() > 1;
			default -> throw new AssertionError(method);
		});
		var connection = stub(Connection.class, (proxy, method, args) -> {
			if (method.getName().equals("createStatement")) return statement;
			throw new AssertionError(method);
		});
		var scope = new PyranidRawConnection(connection, null, null, true);
		try {
			var first = scope.createStatement();
			var rows = scope.guard(java.sql.ResultSet.class, stub(java.sql.ResultSet.class, (proxy, method, args) -> {
				if (method.getName().equals("getStatement")) return statement;
				throw new AssertionError(method);
			}));
			var sibling = rows.getStatement();
			SQLException thrown = assertThrows(SQLException.class, () -> {
				try (first) { first.close(); }
			});
			assertSame(driverFailure, thrown);
			assertEquals(1, thrown.getSuppressed().length);
			assertSame(thrown, thrown.getSuppressed()[0].getCause());
			assertFalse(first.isClosed());
			for (Statement alias : List.of(first, sibling, rows.getStatement())) {
				SQLException repeated = assertThrows(SQLException.class, alias::close);
				assertSame(driverFailure, repeated.getCause());
				assertEquals("Statement is closed", assertThrows(SQLException.class, alias::cancel).getMessage());
			}
			assertEquals(1, closes.get());
			// A later factory call may check the same driver object out again. Only its new view may close it.
			try (var reused = scope.createStatement()) {
				assertSame(driverFailure, assertThrows(SQLException.class, sibling::close).getCause());
				assertFalse(reused.isClosed());
			}
			assertEquals(2, closes.get());
		} finally {
			scope.release();
		}
	}

	@Test
	void aCursorRetainsTheFailedCloseWhenTheOriginalStatementViewIsCollected() throws Exception {
		var driverFailure = new SQLException("close failed") {
			@Override public String getSQLState() { throw new AssertionError("Unexpected driver diagnostic lookup"); }
			@Override public int getErrorCode() { throw new AssertionError("Unexpected driver diagnostic lookup"); }
		};
		var closes = new java.util.concurrent.atomic.AtomicInteger();
		var statement = stub(Statement.class, (proxy, method, args) -> {
			if (!method.getName().equals("close")) throw new AssertionError(method);
			closes.incrementAndGet();
			throw driverFailure;
		});
		var scope = new PyranidRawConnection(connectionWithTypeMap(Map.of()), null, null, true);
		try {
			var cursor = scope.guard(java.sql.ResultSet.class, stub(java.sql.ResultSet.class, (proxy, method, args) -> {
				if (method.getName().equals("getStatement")) return statement;
				throw new AssertionError(method);
			}));
			Statement view = cursor.getStatement();
			var collected = new java.lang.ref.WeakReference<>(view);
			assertSame(driverFailure, assertThrows(SQLException.class, view::close));
			view = null;
			for (int attempt = 0; attempt < 100 && !collected.refersTo(null); attempt++) {
				System.gc();
				Thread.sleep(10);
			}
			assertTrue(collected.refersTo(null));
			assertSame(driverFailure, assertThrows(SQLException.class, cursor.getStatement()::close).getCause());
			assertEquals(1, closes.get());
		} finally {
			scope.release();
		}
	}

	@Test
	void aRawStatementTheCallbackDropsCanBeCollectedWhileTheCallbackRuns() throws Exception {
		var scope = new PyranidRawConnection(connectionWithTypeMap(Map.of()), null, null, true);
		try {
			var nativeStatement = new java.util.concurrent.atomic.AtomicReference<java.sql.Statement>(
					stub(java.sql.Statement.class, (proxy, method, args) -> { throw new AssertionError(method); }));
			var collected = new java.lang.ref.WeakReference<>(nativeStatement.get());
			GuardedJdbcValue.wrap(scope, java.sql.Statement.class, nativeStatement.get(), false, null);
			nativeStatement.set(null);
			// The callback keeps working: each new view lets the scope drop entries for views that were collected. The
			// newest view's entry and, until the collector queues it, the previous one remain.
			for (int attempt = 0; attempt < 100 && (!collected.refersTo(null) || cancelHandleCount(scope) > 2); attempt++) {
				System.gc();
				GuardedJdbcValue.wrap(scope, java.sql.Statement.class,
						stub(java.sql.Statement.class, (proxy, method, args) -> { throw new AssertionError(method); }), false, null);
				Thread.sleep(10);
			}
			assertTrue(collected.refersTo(null), "The callback's cancel handles kept a dropped driver statement reachable");
			assertTrue(cancelHandleCount(scope) <= 2, "The scope kept " + cancelHandleCount(scope) + " cancel handles");
		} finally {
			scope.release();
		}
	}

	private static int cancelHandleCount(PyranidRawConnection scope) throws ReflectiveOperationException {
		java.lang.reflect.Field field = PyranidRawConnection.class.getDeclaredField("cancellations");
		field.setAccessible(true);
		Map<?, ?> cancellations = (Map<?, ?>) field.get(scope);
		return cancellations == null ? 0 : cancellations.size();
	}

	private static <T> T stub(Class<T> api, java.lang.reflect.InvocationHandler handler) {
		return api.cast(java.lang.reflect.Proxy.newProxyInstance(api.getClassLoader(), new Class<?>[]{api}, handler));
	}

	@Test
	void indexedGetterDispatchRespectsTheDeclaredOverload() throws Throwable {
		var indexGetter = ResultSet.class.getMethod("getString", int.class);
		var labelGetter = ResultSet.class.getMethod("getString", String.class);
		ResultSet rows = stub(ResultSet.class, (proxy, method, args) -> {
			if (method.equals(indexGetter)) return "index " + args[0];
			if (method.equals(labelGetter)) return "label " + args[0];
			throw new AssertionError(method);
		});
		var scope = new PyranidRawConnection(connectionWithTypeMap(Map.of()));
		try {
			ResultSet cursor = scope.guardCallback(ResultSet.class, rows);
			assertEquals("index 1", cursor.getString(1));
			assertEquals("label 1", cursor.getString("1"));
			var handler = Proxy.getInvocationHandler(cursor);
			assertThrows(IllegalArgumentException.class, () -> handler.invoke(cursor, labelGetter, new Object[]{1}));
			assertEquals("index 1", handler.invoke(cursor, indexGetter, new Object[]{(byte) 1}));
		} finally {
			scope.release();
		}
	}

	@Test
	void driverConversionsLeaveTheCallersArgumentArrayUntouched() throws Throwable {
		var connection = connectionWithTypeMap(Map.of());
		var nativeArray = stub(java.sql.Array.class, (proxy, method, args) -> { throw new AssertionError(method); });
		var statement = stub(java.sql.PreparedStatement.class, (proxy, method, args) -> {
			assertSame(nativeArray, args[1]);
			return null;
		});
		var types = new HashMap<String, Class<?>>();
		var rows = stub(java.sql.ResultSet.class, (proxy, method, args) -> {
			assertNotSame(types, args[1]);
			assertTrue(((Map<?, ?>) args[1]).isEmpty());
			assertThrows(UnsupportedOperationException.class, () -> ((Map<?, ?>) args[1]).clear());
			return 42;
		});
		var scope = new PyranidRawConnection(connection);
		try {
			var locator = scope.guard(java.sql.Array.class, nativeArray);
			var target = scope.guard(java.sql.PreparedStatement.class, statement);
			Object[] bindArguments = {1, locator};
			java.lang.reflect.Proxy.getInvocationHandler(target).invoke(target,
					java.sql.PreparedStatement.class.getMethod("setArray", int.class, java.sql.Array.class), bindArguments);
			assertSame(locator, bindArguments[1]);

			var cursor = scope.guard(java.sql.ResultSet.class, rows);
			Object[] readArguments = {1, types};
			assertEquals(42, java.lang.reflect.Proxy.getInvocationHandler(cursor).invoke(cursor,
					java.sql.ResultSet.class.getMethod("getObject", int.class, Map.class), readArguments));
			assertSame(types, readArguments[1]);
		} finally {
			scope.release();
		}
	}

	@Test
	void nativeSqlDataCallbacksAreRejectedBeforeBindingOrReading() throws SQLException {
		var conversion = new java.sql.SQLData() {
			public String getSQLTypeName() { throw new AssertionError(); }
			public void readSQL(java.sql.SQLInput input, String name) { throw new AssertionError(); }
			public void writeSQL(java.sql.SQLOutput output) { throw new AssertionError(); }
		};
		assertThrows(DatabaseException.class, () -> GuardedJdbcValue.bindingArgument(List.of(conversion)));

		var connection = connectionWithTypeMap(Map.of());
		var source = stub(java.sql.ResultSet.class, (proxy, method, args) -> { throw new AssertionError(method); });
		var scope = new PyranidRawConnection(connection);
		try {
			var cursor = scope.guard(java.sql.ResultSet.class, source);
			assertThrows(SQLException.class, () -> cursor.getObject(1, Map.of("CUSTOM", conversion.getClass())));
			assertThrows(SQLException.class, () -> cursor.getObject(1, conversion.getClass()));
			var nativeConverter = java.lang.reflect.Proxy.newProxyInstance(java.sql.Array.class.getClassLoader(),
					new Class<?>[]{java.sql.Array.class, java.sql.SQLData.class},
					(proxy, method, args) -> { throw new AssertionError(method); });
			var locator = scope.guard(java.sql.Array.class, (java.sql.Array) nativeConverter);
			assertThrows(DatabaseException.class, () -> GuardedJdbcValue.bindingArgument(locator));
		} finally {
			scope.release();
		}
	}

	private static Connection connectionWithTypeMap(Map<String, Class<?>> types) {
		return stub(Connection.class, (proxy, method, args) -> {
			if (method.getName().equals("getTypeMap")) return types;
			throw new AssertionError(method);
		});
	}

	@Test
	void standardReadsCheckPooledTypeMapsBeforeDriverConversion() throws SQLException {
		Map<String, Class<?>> types = new HashMap<>();
		var physical = connectionWithTypeMap(types);
		var metadata = stub(java.sql.ResultSetMetaData.class, (proxy, method, args) -> switch (method.getName()) {
			case "getColumnType" -> args[0].equals(1) ? java.sql.Types.INTEGER : java.sql.Types.STRUCT;
			case "getColumnTypeName" -> args[0].equals(1) ? "INTEGER" : "APP.RECORD_TYPE";
			case "getColumnLabel" -> args[0].equals(1) ? "answer" : "record";
			default -> throw new AssertionError(method);
		});
		var source = stub(java.sql.ResultSet.class, (proxy, method, args) -> switch (method.getName()) {
			case "getMetaData" -> metadata;
			case "findColumn" -> 1;
			case "getObject" -> {
				assertTrue(args[0].equals(1) || args[0].equals("answer") || types.isEmpty(),
						"Driver read a structured value under the configured map");
				yield 42;
			}
			default -> throw new AssertionError(method);
		});
		var initial = new PyranidRawConnection(physical);
		try {
			assertEquals(42, initial.guard(java.sql.ResultSet.class, source).getObject(2));
		} finally {
			initial.release();
		}
		types.put("record_type", java.sql.SQLData.class);
		var next = new PyranidRawConnection(physical);
		try {
			var cursor = next.guard(java.sql.ResultSet.class, source);
			assertEquals(42, cursor.getObject("answer"));
			var refused = assertThrows(java.sql.SQLFeatureNotSupportedException.class, () -> cursor.getObject(2));
			assertEquals("Configured JDBC type conversions require a typed raw connection for column 2 (record: STRUCT APP.RECORD_TYPE)",
					refused.getMessage());
		} finally {
			next.release();
		}
	}

	private static GuardedJdbcValue.TypeMap typeMap(Map<?, ?> types) throws SQLException {
		return GuardedJdbcValue.configuredTypeMap(stub(Connection.class, (proxy, method, args) -> {
			if (method.getName().equals("getTypeMap")) return types;
			throw new AssertionError(method);
		}));
	}

	@Test
	void converterMapsCoverOnlyUserDefinedTypesAndTheTypeNamesTheyMap() throws SQLException {
		var types = typeMap(Map.of("APP.ADDRESS_T", java.sql.SQLData.class, "APP.LABEL", String.class));
		assertTrue(types.hasConverters());
		for (int userDefined : new int[]{java.sql.Types.STRUCT, java.sql.Types.DISTINCT, java.sql.Types.REF, java.sql.Types.JAVA_OBJECT}) {
			assertTrue(types.canConvert(userDefined, "APP.OTHER_T"), "user-defined type " + userDefined);
			assertTrue(types.canConvert(userDefined, null), "unnamed user-defined type " + userDefined);
		}
		// Unrelated built-in, vendor and OTHER values, named as Oracle, PostgreSQL and SQLite report them.
		Map<Integer, String> unrelated = new java.util.LinkedHashMap<>();
		unrelated.put(java.sql.Types.CLOB, "CLOB");
		unrelated.put(java.sql.Types.BLOB, "BLOB");
		unrelated.put(java.sql.Types.ARRAY, "_int4");
		unrelated.put(java.sql.Types.OTHER, "uuid");
		unrelated.put(java.sql.Types.SQLXML, "SYS.XMLTYPE");
		unrelated.put(java.sql.Types.ROWID, "ROWID");
		unrelated.put(-101, "TIMESTAMP WITH TIME ZONE");
		unrelated.put(101, "BINARY_DOUBLE");
		unrelated.put(-104, "INTERVALDS");
		unrelated.put(java.sql.Types.VARCHAR, "APP.LABEL");
		for (Map.Entry<Integer, String> column : unrelated.entrySet())
			assertFalse(types.canConvert(column.getKey(), column.getValue()), column.toString());
		// Drivers match keys with or without the schema, and the check ignores case and quoting.
		for (String name : List.of("APP.ADDRESS_T", "ADDRESS_T", "app.address_t", "\"APP\".\"ADDRESS_T\"", "OTHER_SCHEMA.ADDRESS_T",
				"CATALOG.APP.ADDRESS_T"))
			for (int jdbcType : new int[]{java.sql.Types.OTHER, java.sql.Types.VARCHAR, java.sql.Types.ARRAY, 2007})
				assertTrue(types.canConvert(jdbcType, name), jdbcType + " " + name);
		// Without a name, only a standard built-in type is known not to be user-defined. An Oracle collection is a
		// user-defined array type, and Oracle's user-defined XMLTYPE reports SQLXML.
		for (String unnamed : java.util.Arrays.asList(null, "", " "))
			for (int jdbcType : new int[]{java.sql.Types.OTHER, 2007, java.sql.Types.ARRAY, java.sql.Types.SQLXML})
				assertTrue(types.canConvert(jdbcType, unnamed), jdbcType + " named [" + unnamed + "]");
		assertFalse(types.canConvert(java.sql.Types.BLOB, null));
		assertFalse(types.canConvert(java.sql.Types.CLOB, ""));
		assertFalse(types.canConvert(java.sql.Types.VARCHAR, null));

		assertSame(GuardedJdbcValue.TypeMap.NONE, typeMap(Map.of("APP.LABEL", String.class)));
		assertSame(GuardedJdbcValue.TypeMap.NONE, typeMap(Map.of()));
		assertFalse(GuardedJdbcValue.TypeMap.NONE.canConvert(java.sql.Types.STRUCT, "APP.ADDRESS_T"));
		assertFalse(GuardedJdbcValue.TypeMap.NONE.unsupported());
		assertFalse(types.unsupported());
		var unsupported = GuardedJdbcValue.configuredTypeMap(stub(Connection.class, (proxy, method, args) -> {
			throw new java.sql.SQLFeatureNotSupportedException();
		}));
		assertTrue(unsupported.unsupported());
		assertFalse(unsupported.hasConverters());
		// A plain class does not hide a converter, in either order.
		for (boolean converterFirst : new boolean[]{true, false}) {
			Map<String, Class<?>> mixed = new java.util.LinkedHashMap<>();
			if (converterFirst) mixed.put("APP.ADDRESS_T", java.sql.SQLData.class);
			mixed.put("APP.LABEL", String.class);
			if (!converterFirst) mixed.put("APP.ADDRESS_T", java.sql.SQLData.class);
			assertTrue(typeMap(mixed).canConvert(java.sql.Types.OTHER, "ADDRESS_T"), "converter first: " + converterFirst);
			assertFalse(typeMap(mixed).canConvert(java.sql.Types.VARCHAR, "LABEL"), "converter first: " + converterFirst);
		}
		Map<Object, Object> untyped = new HashMap<>();
		untyped.put(42, java.sql.SQLData.class);
		assertTrue(typeMap(untyped).canConvert(java.sql.Types.CLOB, "CLOB"), "A key that is not a type name names every type");
		assertTrue(typeMap(Map.of("APP.LABEL", "com.example.Label")).canConvert(java.sql.Types.VARCHAR, "LABEL"),
				"A value that is not a class may name a factory");
	}

	@Test
	void callbackReadsUnderAConverterMapAreCheckedByTheTypeTheyRead() throws SQLException {
		var physical = connectionWithTypeMap(Map.of("APP.ADDRESS_T", java.sql.SQLData.class, "APP.ADDRESS_LIST", java.sql.SQLData.class));
		var metadata = stub(java.sql.ResultSetMetaData.class, (proxy, method, args) -> switch (method.getName()) {
			case "getColumnType" -> switch ((Integer) args[0]) {
				case 1 -> java.sql.Types.CLOB;
				case 2, 4 -> java.sql.Types.ARRAY;
				default -> java.sql.Types.OTHER;
			};
			case "getColumnTypeName" -> switch ((Integer) args[0]) {
				case 1 -> "CLOB";
				case 2 -> "APP.NUMBERS";
				case 4 -> "APP.ADDRESS_LIST";
				default -> "app.address_t";
			};
			case "getColumnLabel" -> "column" + args[0];
			default -> throw new AssertionError(method);
		});
		var elementRows = stub(java.sql.ResultSet.class, (proxy, method, args) -> switch (method.getName()) {
			case "getMetaData" -> throw new java.sql.SQLFeatureNotSupportedException("no metadata for element rows");
			case "getObject" -> 7;
			case "close" -> null;
			default -> throw new AssertionError(method);
		});
		java.util.function.Function<Integer, java.sql.Array> array = baseType -> stub(java.sql.Array.class, (proxy, method, args) -> switch (method.getName()) {
			case "getBaseType" -> baseType;
			case "getBaseTypeName" -> baseType == java.sql.Types.STRUCT ? "APP.ADDRESS_T" : "NUMBER";
			case "getArray" -> new Object[]{7};
			case "getResultSet" -> elementRows;
			default -> throw new AssertionError(method);
		});
		var numbers = array.apply(java.sql.Types.NUMERIC);
		var addresses = array.apply(java.sql.Types.STRUCT);
		java.util.function.BiFunction<Integer, String, java.sql.Array> named = (baseType, baseName) -> stub(java.sql.Array.class,
				(proxy, method, args) -> switch (method.getName()) {
					case "getBaseType" -> baseType;
					case "getBaseTypeName" -> baseName;
					case "getArray" -> new Object[]{7};
					default -> throw new AssertionError(method);
				});
		var source = stub(java.sql.ResultSet.class, (proxy, method, args) -> switch (method.getName()) {
			case "getMetaData" -> metadata;
			case "getObject" -> args[0].equals(1) ? "text" : numbers;
			case "getArray" -> numbers;
			default -> throw new AssertionError(method);
		});
		var connection = new PyranidRawConnection(physical);
		try {
			var cursor = connection.guard(java.sql.ResultSet.class, source);
			assertEquals("text", cursor.getObject(1));
			var guardedNumbers = cursor.getArray(2);
			assertArrayEquals(new Object[]{7}, (Object[]) guardedNumbers.getArray());
			try (var rows = guardedNumbers.getResultSet()) {
				assertEquals(7, rows.getObject(2), "The array's element type was already checked");
			}
			var refusedColumn = assertThrows(java.sql.SQLFeatureNotSupportedException.class, () -> cursor.getObject(3));
			assertEquals("Configured JDBC type conversions require a typed raw connection for column 3 (column3: OTHER app.address_t)",
					refusedColumn.getMessage());
			// A collection type the map names is refused by its column, before any element read.
			var refusedCollection = assertThrows(java.sql.SQLFeatureNotSupportedException.class, () -> cursor.getArray(4));
			assertEquals("Configured JDBC type conversions require a typed raw connection for column 4 (column4: ARRAY APP.ADDRESS_LIST)",
					refusedCollection.getMessage());
			var guardedAddresses = connection.guard(java.sql.Array.class, addresses);
			for (org.junit.jupiter.api.function.Executable read : List.<org.junit.jupiter.api.function.Executable>of(
					guardedAddresses::getArray, () -> guardedAddresses.getArray(1, 1), guardedAddresses::getResultSet)) {
				var refused = assertThrows(java.sql.SQLFeatureNotSupportedException.class, read);
				assertEquals("Configured JDBC type conversions require a typed raw connection for SQL ARRAY elements (STRUCT APP.ADDRESS_T)",
						refused.getMessage());
			}
			// Unrelated OTHER elements and nested arrays read; each nested array is checked when it is read.
			assertArrayEquals(new Object[]{7}, (Object[]) connection.guard(java.sql.Array.class, named.apply(java.sql.Types.OTHER, "uuid")).getArray());
			assertArrayEquals(new Object[]{7}, (Object[]) connection.guard(java.sql.Array.class, named.apply(java.sql.Types.ARRAY, "APP.NUMBERS")).getArray());
			assertEquals("Configured JDBC type conversions require a typed raw connection for SQL ARRAY elements (ARRAY APP.ADDRESS_LIST)",
					assertThrows(java.sql.SQLFeatureNotSupportedException.class,
							connection.guard(java.sql.Array.class, named.apply(java.sql.Types.ARRAY, "APP.ADDRESS_LIST"))::getArray).getMessage());
			var unavailable = new java.sql.SQLFeatureNotSupportedException("no element type");
			var untyped = connection.guard(java.sql.Array.class, stub(java.sql.Array.class, (proxy, method, args) -> {
				if (method.getName().equals("getBaseType")) throw unavailable;
				throw new AssertionError(method);
			}));
			var unknown = assertThrows(java.sql.SQLFeatureNotSupportedException.class, untyped::getArray);
			assertEquals("Configured JDBC type conversions require a typed raw connection for SQL ARRAY elements of an unknown type",
					unknown.getMessage());
			assertSame(unavailable, unknown.getCause());
			var broken = new NullPointerException("driver failure");
			var unreadable = connection.guard(java.sql.Array.class, stub(java.sql.Array.class, (proxy, method, args) -> {
				if (method.getName().equals("getBaseType")) throw broken;
				throw new AssertionError(method);
			}));
			assertSame(broken, assertThrows(java.sql.SQLFeatureNotSupportedException.class, unreadable::getArray).getCause());
			var struct = connection.guard(java.sql.Struct.class, stub(java.sql.Struct.class, (proxy, method, args) -> { throw new AssertionError(method); }));
			assertEquals("Configured JDBC type conversions require a typed raw connection for Struct.getAttributes()",
					assertThrows(java.sql.SQLFeatureNotSupportedException.class, struct::getAttributes).getMessage());
			var ref = connection.guard(java.sql.Ref.class, stub(java.sql.Ref.class, (proxy, method, args) -> { throw new AssertionError(method); }));
			assertThrows(java.sql.SQLFeatureNotSupportedException.class, ref::getObject);
		} finally {
			connection.release();
		}
	}

	@Test
	void unreadableTypeNamesAndMissingMetadataStillRefuseUnderAConverterMap() throws SQLException {
		var types = typeMap(Map.of("APP.ADDRESS_T", java.sql.SQLData.class));
		// ojdbc throws NullPointerException for the type names of an implicit result's user-defined columns.
		var metadata = stub(java.sql.ResultSetMetaData.class, (proxy, method, args) -> switch (method.getName()) {
			case "getColumnCount" -> 4;
			case "getColumnType" -> switch ((Integer) args[0]) {
				case 1 -> java.sql.Types.STRUCT;
				case 2 -> java.sql.Types.ARRAY;
				case 3 -> java.sql.Types.SQLXML;
				default -> java.sql.Types.VARCHAR;
			};
			case "getColumnTypeName" -> throw new NullPointerException("otype is null");
			case "getColumnLabel" -> "c" + args[0];
			default -> throw new AssertionError(method);
		});
		var source = stub(java.sql.ResultSet.class, (proxy, method, args) -> switch (method.getName()) {
			case "getMetaData" -> metadata;
			case "getObject" -> "value";
			default -> throw new AssertionError(method);
		});
		var connection = new PyranidRawConnection(connectionWithTypeMap(Map.of("APP.ADDRESS_T", java.sql.SQLData.class)));
		try {
			var cursor = connection.guard(java.sql.ResultSet.class, source);
			assertEquals("Configured JDBC type conversions require a typed raw connection for column 1 (c1: STRUCT)",
					assertThrows(java.sql.SQLFeatureNotSupportedException.class, () -> cursor.getObject(1)).getMessage());
			assertEquals("Configured JDBC type conversions require a typed raw connection for column 2 (c2: ARRAY)",
					assertThrows(java.sql.SQLFeatureNotSupportedException.class, () -> cursor.getObject(2)).getMessage());
			// ojdbc reports an implicit result's XMLTYPE column as SQLXML, and applies a map entry for SYS.XMLTYPE to it.
			assertEquals("Configured JDBC type conversions require a typed raw connection for column 3 (c3: SQLXML)",
					assertThrows(java.sql.SQLFeatureNotSupportedException.class, () -> cursor.getObject(3)).getMessage());
			assertEquals("value", cursor.getObject(4));
			var withoutMetadata = connection.guard(java.sql.ResultSet.class, stub(java.sql.ResultSet.class, (proxy, method, args) -> {
				if (method.getName().equals("getMetaData")) return null;
				throw new AssertionError(method);
			}));
			assertEquals("Configured JDBC type conversions require a typed raw connection for this result",
					assertThrows(java.sql.SQLFeatureNotSupportedException.class, () -> withoutMetadata.getObject(1)).getMessage());
		} finally {
			connection.release();
		}
		assertThrows(java.sql.SQLFeatureNotSupportedException.class, () -> GuardedJdbcValue.checkTypeMappedColumns(source, types));
		for (Object empty : java.util.Arrays.asList(null, stub(java.sql.ResultSetMetaData.class, (proxy, method, args) -> {
			if (method.getName().equals("getColumnCount")) return 0;
			throw new AssertionError(method);
		}))) {
			var rows = stub(java.sql.ResultSet.class, (proxy, method, args) -> {
				if (method.getName().equals("getMetaData")) return empty;
				throw new AssertionError(method);
			});
			assertEquals("Configured JDBC type conversions require a typed raw connection for this result",
					assertThrows(java.sql.SQLFeatureNotSupportedException.class, () -> GuardedJdbcValue.checkTypeMappedColumns(rows, types)).getMessage());
		}
	}

	@Test
	void procedureResultsAreRefusedUnderAConverterMapButTypedGettersRead() throws SQLException {
		var procedure = stub(java.sql.CallableStatement.class, (proxy, method, args) -> switch (method.getName()) {
			case "getBigDecimal" -> java.math.BigDecimal.TEN;
			default -> throw new AssertionError(method);
		});
		var connection = new PyranidRawConnection(connectionWithTypeMap(Map.of("APP.ADDRESS_T", java.sql.SQLData.class)));
		try {
			var guarded = connection.guard(java.sql.CallableStatement.class, procedure);
			String refusal = "Configured JDBC type conversions require a typed raw connection for CallableStatement.";
			for (org.junit.jupiter.api.function.Executable read : List.<org.junit.jupiter.api.function.Executable>of(
					() -> guarded.getObject(1), () -> guarded.getObject("result"), () -> guarded.getObject(1, java.math.BigDecimal.class)))
				assertEquals(refusal + "getObject()", assertThrows(java.sql.SQLFeatureNotSupportedException.class, read).getMessage());
			assertEquals(refusal + "getArray()",
					assertThrows(java.sql.SQLFeatureNotSupportedException.class, () -> guarded.getArray(1)).getMessage());
			assertEquals(java.math.BigDecimal.TEN, guarded.getBigDecimal(1));
		} finally {
			connection.release();
		}
	}

	@Test
	void returnedArrayLocatorsRefuseElementsTheyCannotCheckWhenRead() throws SQLException {
		var types = typeMap(Map.of("APP.ADDRESS_T", java.sql.SQLData.class));
		java.util.function.BiFunction<Integer, String, java.sql.Array> array = (baseType, baseName) -> stub(java.sql.Array.class,
				(proxy, method, args) -> switch (method.getName()) {
					case "getBaseType" -> baseType;
					case "getBaseTypeName" -> baseName;
					default -> throw new AssertionError(method);
				});
		GuardedJdbcValue.checkContainedArrays(array.apply(java.sql.Types.NUMERIC, "NUMBER"), types);
		GuardedJdbcValue.checkContainedArrays(new Object[]{"text", List.of(array.apply(java.sql.Types.NUMERIC, "NUMBER"))}, types);
		// A locator reads nested arrays later with an empty type map, so their elements cannot be checked then.
		assertEquals("Configured JDBC type conversions require a typed raw connection for SQL ARRAY elements (ARRAY APP.NUMBERS)"
						+ " of a returned java.sql.Array, which reads nested arrays without the type map; read the column as a nested Java array such as Object[][]",
				assertThrows(java.sql.SQLFeatureNotSupportedException.class,
						() -> GuardedJdbcValue.checkContainedArrays(array.apply(java.sql.Types.ARRAY, "APP.NUMBERS"), types)).getMessage());
		// A collection type that the map names is refused for that reason.
		assertEquals("Configured JDBC type conversions require a typed raw connection for SQL ARRAY elements (ARRAY APP.ADDRESS_T)",
				assertThrows(java.sql.SQLFeatureNotSupportedException.class,
						() -> GuardedJdbcValue.checkContainedArrays(array.apply(java.sql.Types.ARRAY, "APP.ADDRESS_T"), types)).getMessage());
		assertEquals("Configured JDBC type conversions require a typed raw connection for SQL ARRAY elements (STRUCT APP.ADDRESS_T)",
				assertThrows(java.sql.SQLFeatureNotSupportedException.class, () -> GuardedJdbcValue.checkContainedArrays(
						new Object[]{"text", Map.of("points", List.of(array.apply(java.sql.Types.STRUCT, "APP.ADDRESS_T")))}, types)).getMessage());
		var untouched = stub(java.sql.Array.class, (proxy, method, args) -> { throw new AssertionError(method); });
		GuardedJdbcValue.checkContainedArrays(new Object[]{untouched}, GuardedJdbcValue.TypeMap.NONE);
	}

	@Test
	void mappedLocatorsKeepNoArgumentReadsOnDriversWithoutTypeMapping() throws SQLException {
		var connection = stub(Connection.class, (proxy, method, args) -> { throw new java.sql.SQLFeatureNotSupportedException(); });
		GuardedJdbcValue.TypeMap status = GuardedJdbcValue.configuredTypeMap(connection);
		var nativeArray = stub(java.sql.Array.class, (proxy, method, args) -> {
			assertNull(args, "This driver supports only the basic array getter");
			return new Object[]{42};
		});
		var mapped = (java.sql.Array) GuardedJdbcValue.mappedValue(nativeArray, status.unsupported());
		assertArrayEquals(new Object[]{42}, (Object[]) mapped.getArray());
	}

	@Test
	void laterReadsOfMappedLocatorsAlwaysSpecifyAnEmptyTypeMap() throws SQLException {
		java.lang.reflect.InvocationHandler reader = (proxy, method, args) -> {
			assertNotNull(args, "Implicit reads would consult the connection's current type map");
			assertEquals(Map.of(), args[args.length - 1]);
			return method.getName().equals("getObject") ? "value" : new Object[]{"value"};
		};
		var array = (java.sql.Array) PyranidRawConnection.guardMappedValue(stub(java.sql.Array.class, reader));
		var struct = (java.sql.Struct) PyranidRawConnection.guardMappedValue(stub(java.sql.Struct.class, reader));
		var ref = (java.sql.Ref) PyranidRawConnection.guardMappedValue(stub(java.sql.Ref.class, reader));
		assertArrayEquals(new Object[]{"value"}, (Object[]) array.getArray());
		assertArrayEquals(new Object[]{"value"}, (Object[]) array.getArray(1, 1));
		assertArrayEquals(new Object[]{"value"}, struct.getAttributes());
		assertEquals("value", ref.getObject());
		assertEquals("value", ref.getObject(null));
	}

	@Test
	void vendorConnectionCarriersCannotPassAsOrdinaryContainers() {
		assertThrows(DatabaseException.class, () -> PyranidRawConnection.guardMappedValue(new ConnectionMap()));
		assertThrows(DatabaseException.class, () -> PyranidRawConnection.guardMappedValue(List.of(new ConnectionMap())));
		var values = new ArrayList<Object>(Collections.nCopies(128, "plain"));
		values.add(new ConnectionMap());
		assertThrows(DatabaseException.class, () -> PyranidRawConnection.guardMappedValue(Map.of("list", values)));
	}
}
