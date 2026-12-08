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

import org.hsqldb.jdbc.JDBCDataSource;
import org.junit.jupiter.api.Test;

import javax.sql.rowset.serial.SerialBlob;
import java.lang.reflect.Proxy;
import java.sql.Array;
import java.sql.Blob;
import java.sql.Clob;
import java.sql.Connection;
import java.sql.NClob;
import java.sql.ParameterMetaData;
import java.sql.Ref;
import java.sql.ResultSetMetaData;
import java.sql.RowId;
import java.sql.SQLXML;
import java.sql.Struct;
import java.sql.Wrapper;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class MappedJdbcValueTests {
	public record VendorBlobRecord(SerialBlob value) {}
	public static class VendorBlobBean {
		public void setValue(SerialBlob value) { fail("Unexpected vendor value"); }
	}

	@Test
	void mappedViewsUseDriverTextAndOnlyValueInterfacesCompareThroughTheDriver() {
		for (Class<?> type : List.of(Array.class, Struct.class, Ref.class, NClob.class, Clob.class,
				Blob.class, SQLXML.class, ResultSetMetaData.class, ParameterMetaData.class, Wrapper.class)) {
			Object nativeValue = Proxy.newProxyInstance(type.getClassLoader(), new Class<?>[]{type}, (proxy, method, args) -> switch (method.getName()) {
				case "toString" -> "driver text";
				case "equals" -> proxy == args[0];
				case "hashCode" -> 19;
				default -> throw new AssertionError(method);
			});
			Object first = PyranidRawConnection.guardMappedValue(nativeValue);
			Object second = PyranidRawConnection.guardMappedValue(nativeValue);
			assertNotSame(first, second);
			assertEquals("driver text", first.toString(), type.getName());
			assertEquals(first, first);
			assertNotEquals(first, null);
			assertNotEquals(first, nativeValue);
			assertNotEquals(nativeValue, first);
			if (type == Wrapper.class || type == ParameterMetaData.class || type == ResultSetMetaData.class) {
				assertNotEquals(first, second);
				assertEquals(System.identityHashCode(first), first.hashCode());
			} else {
				assertEquals(first, second, type.getName());
				assertEquals(second, first, type.getName());
				assertEquals(nativeValue.hashCode(), first.hashCode(), type.getName());
			}
		}
	}

	@Test
	void comparingMappedLocatorsNeverPassesANativeHandleToAnotherImplementation() throws Exception {
		var handler = (java.lang.reflect.InvocationHandler) (proxy, method, args) -> {
			throw new AssertionError("Unexpected " + method.getName());
		};
		Class<?>[] interfaces = {Struct.class, Ref.class};
		Object nativeValue = Proxy.newProxyInstance(Struct.class.getClassLoader(), interfaces, handler);
		Object struct = GuardedJdbcValue.wrap(null, Struct.class, nativeValue, false, null);
		Object ref = GuardedJdbcValue.wrap(null, Ref.class, nativeValue, false, null);
		assertFalse(struct.equals(ref));
		Object otherProxy = Proxy.newProxyInstance(Struct.class.getClassLoader(), interfaces, handler);
		assertFalse(struct.equals(GuardedJdbcValue.wrap(null, Struct.class, otherProxy, false, null)));
		SerialBlob custom = new SerialBlob(new byte[]{1}) {
			@Override public boolean equals(Object value) { throw new AssertionError("Unexpected native peer"); }
			@Override public int hashCode() { return 42; }
		};
		assertFalse(PyranidRawConnection.guardMappedValue(custom)
				.equals(PyranidRawConnection.guardMappedValue(new SerialBlob(new byte[]{1}))));
	}

	@Test
	void mappedBlobsCompareDistinctNativeValuesAndKeepCallbackViewsIsolated() throws Exception {
		var nativeBlob = new SerialBlob(new byte[]{1});
		Object mapped = PyranidRawConnection.guardMappedValue(nativeBlob);
		Object equal = PyranidRawConnection.guardMappedValue(new SerialBlob(new byte[]{1}));
		assertEquals(mapped, equal);
		assertEquals(mapped.hashCode(), equal.hashCode());
		assertNotEquals(mapped, PyranidRawConnection.guardMappedValue(new SerialBlob(new byte[]{2})));
		try (var connection = dataSource().getConnection()) {
			var scope = new PyranidRawConnection(connection);
			Blob scoped = scope.guard(Blob.class, nativeBlob);
			scope.release();
			assertNotEquals(mapped, scoped);
			assertNotEquals(scoped, mapped);
			assertEquals("Pyranid-managed Blob", scoped.toString());
			assertEquals(System.identityHashCode(scoped), scoped.hashCode());
		}
	}

	@Test
	void distinctKeysThatBecomeEqualAfterWrappingFailWithTheirContainerType() throws Exception {
		Blob first = new SerialBlob(new byte[]{1});
		Blob second = new SerialBlob(new byte[]{1});
		var keys = new IdentityHashMap<Blob, Object>();
		keys.put(first, null);
		keys.put(second, null);
		var values = Collections.newSetFromMap(new IdentityHashMap<Blob, Boolean>());
		values.addAll(keys.keySet());
		assertEquals("JDBC map contains keys that become equal after conversion",
				assertThrows(DatabaseException.class, () -> PyranidRawConnection.guardMappedValue(keys)).getMessage());
		assertEquals("JDBC set contains elements that become equal after conversion",
				assertThrows(DatabaseException.class, () -> PyranidRawConnection.guardMappedValue(values)).getMessage());
	}

	private record SimpleRowId(String value) implements RowId {
		@Override public byte[] getBytes() { return value.getBytes(java.nio.charset.StandardCharsets.UTF_8); }
		@Override public String toString() { return value; }
	}

	private record ConnectionRowId(Connection connection) implements RowId {
		@Override public byte[] getBytes() { return new byte[0]; }
	}

	@Test
	void ordinaryRowIdsKeepTheirDriverSemanticsWhileConnectionCarryingRowIdsAreRefused() throws Exception {
		RowId nativeId = new SimpleRowId("ABC");
		try (var connection = dataSource().getConnection()) {
			var scope = new PyranidRawConnection(connection);
			try {
				assertSame(nativeId, PyranidRawConnection.guardMappedValue(nativeId));
				assertSame(nativeId, scope.guard(RowId.class, nativeId));
				RowId connected = new ConnectionRowId(connection);
				assertThrows(DatabaseException.class, () -> PyranidRawConnection.guardMappedValue(connected));
				assertThrows(DatabaseException.class, () -> scope.guard(RowId.class, connected));
			} finally {
				scope.release();
			}
		}
	}

	@Test
	void rowIdImplementingAnotherJdbcInterfaceKeepsTheGettersReturnType() throws Exception {
		RowId hybrid = (RowId) Proxy.newProxyInstance(RowId.class.getClassLoader(), new Class<?>[]{RowId.class, Wrapper.class},
				(proxy, method, args) -> {
					return switch (method.getName()) {
						case "getBytes" -> new byte[]{42};
						case "hashCode" -> 42;
						default -> throw new AssertionError(method);
					};
				});
		RowId mapped = assertInstanceOf(RowId.class, PyranidRawConnection.guardMappedValue(hybrid));
		assertFalse(mapped instanceof Wrapper);
		assertEquals(mapped, PyranidRawConnection.guardMappedValue(hybrid));
		assertEquals(42, mapped.hashCode());
		assertArrayEquals(new byte[]{42}, mapped.getBytes());
		try (var connection = dataSource().getConnection()) {
			var scope = new PyranidRawConnection(connection);
			try {
				RowId rowId = scope.guard(RowId.class, hybrid);
				assertFalse(rowId instanceof Wrapper);
				assertArrayEquals(new byte[]{42}, rowId.getBytes());
				assertInstanceOf(Wrapper.class, scope.guard(Wrapper.class, (Wrapper) hybrid));
			} finally {
				scope.release();
			}
		}
	}

	@Test
	void vendorPropertyMismatchesIdentifyTheJdbcInterfaceAndDriverClass() throws Exception {
		String query = "SELECT CAST(X'01' AS BLOB) AS value FROM (VALUES (0))";
		var source = dataSource();
		String nativeType;
		try (var connection = source.getConnection(); var statement = connection.createStatement(); var rows = statement.executeQuery(query)) {
			assertTrue(rows.next());
			nativeType = rows.getObject(1).getClass().getName();
		}
		var database = Database.with(source, DatabaseType.GENERIC).build();
		for (Class<?> type : List.of(VendorBlobRecord.class, VendorBlobBean.class)) {
			String message = assertThrows(DatabaseException.class, () -> database.query(query).fetchObject(type)).getMessage();
			assertTrue(message.contains("java.sql.Blob"), message);
			assertTrue(message.contains(nativeType), message);
			assertFalse(message.contains("$Proxy"), message);
		}
	}

	private static JDBCDataSource dataSource() {
		var source = new JDBCDataSource();
		source.setUrl("jdbc:hsqldb:mem:mapped_jdbc_values");
		source.setUser("sa");
		return source;
	}
}
