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

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Statement;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

class SqliteDateFormatTests {
	@AfterEach
	void clearInterruptFlag() { Thread.interrupted(); }

	@Test
	void unavailableBorrowedStatementOrConnectionReturnsUnknownWithoutClosingAnything() throws Exception {
		for (boolean connectionStep : new boolean[]{false, true}) {
			AtomicInteger closes = new AtomicInteger();
			assertNull(SqliteDialect.configuredDateStringFormat(resultSet(connectionStep, null, closes)));
			assertEquals(0, closes.get());
			for (Throwable unavailable : new Throwable[]{new SQLFeatureNotSupportedException("unavailable"),
					new UnsupportedOperationException("unavailable"), new AbstractMethodError("unavailable")}) {
				assertNull(SqliteDialect.configuredDateStringFormat(resultSet(connectionStep, unavailable, closes)));
				assertEquals(0, closes.get());
			}
		}
	}

	@Test
	void pyranidsOwnTimestampTextIsRecognizedOnlyWhereTheConfiguredFormatCannotWriteIt() {
		for (String format : List.of("yyyy/MM/dd HH:mm:ss", "yyyy-dd-MM HH:mm:ss.SSS", "yyyy-MM-dd'T'HH:mm:ss.SSSXXX",
				"yyyy-MM-dd'T'HH:mm:ss.SSS", "yyyy-MM-dd'T'HH:mm:ss", "yyyy-MM-dd HH:mm:ss.SSSSSS", "yyyy-MM-dd'T'HH:mm:ssZZ",
				"yyyy-MM-dd'T'HH:mm:ss.SSSZZ", "MM/dd/yyyy HH:mm:ss.SSS", "dd.MM.yyyy HH:mm:ss", "yyyy-MM-dd'T'HH:mm:ss.SSS a",
				"yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSS z", "yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSS'''", "yyyy-MM-dd'T'HH:mm:ss.SSSSSSSS",
				"yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSSSSS", "yy-MM-dd'T'HH:mm:ss.SSSSSSSSS", "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'000'0",
				"yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSSZZ'Z'", "EEE, dd MMM yyyy HH:mm:ss.SSSSSSSSS", "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'utc'",
				// Z and ZZZ always write a signed offset, and only ZZ writes Z.
				"yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSSZ", "yyyy-MM-dd'T'HH:mm:ss.SSS'000000'Z", "yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSSZZZ",
				// A year of up to nine digits writes over at most the last 9 - width characters before it.
				"dd-MMM-yyyy", "d MMMM yyyy", "EEE, MMM d, yyyy", "EEE MMM dd HH:mm:ss zzz yyyy", "h:mm a, MMM d yyyy",
				"'xxxxxx'yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSS", "'xxxxx'yyyyy-MM-dd'T'HH:mm:ss.SSSSSSSSS")) {
			for (String written : List.of("2026-11-29T10:15:30.123456789", "2026-11-29T10:15:30.123456789Z",
					"+10000-01-02T03:04:05.000000006Z", "-0001-01-02T03:04:05.000000000"))
				assertTrue(SqliteDialect.isUnambiguousWrittenTimestampText(written, format), format + " / " + written);
			for (String other : List.of("2026-11-29T10:15:30.123", "2026-11-29T10:15:30.12345678Z",
					"2026-11-29T10:15:30.1234567890", "2026-11-29 10:15:30.123456789", "2026-11-29t10:15:30.123456789",
					"2026-11-29T10:15:30.123456789+00:00", " 2026-11-29T10:15:30.123456789", "2026-11-29T10:15:30.123456789Z ",
					"2026-11-29T10:15:30,123456789", "2026-11-29", "26-11-29T10:15:30.123456789"))
				assertFalse(SqliteDialect.isUnambiguousWrittenTimestampText(other, format), format + " / " + other);
		}
		// Where Xerial can write the same form for some instant, zone or locale, the text keeps the driver's reading.
		// Xerial writes Z for ZZ in a zone whose ID is UTC, writes a longer year over the text before it, and widens
		// unpadded, two-digit and day-of-year fields with their values. Names can be form characters too: Dzongkha's
		// short name for December is "12", and Estonian's short name for Tuesday is "T".
		List<String> writable = List.of("yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSS", "yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSS'Z'",
				"yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSSX", "yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSSXXX", "yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSSZZ",
				"yyyy-dd-MM'T'HH:mm:ss.SSSSSSSSSZZ", "yyyy-MM-dd'T'HH:mm:ss.SSS'000000'", "yyyy-M-d'T'H:m:s.SSSSSSSSS",
				"yyyy-MM-dd'T'hh:mm:ss.SSSSSSSSS", "yyyy-MM-dd'T'h:mm:ss.SSSSSSSSS", "yyyy-MM-dd'T'K:mm:ss.SSSSSSSSS",
				"yyyy-MM-dd'T'h:mm:ss.SSSSSSSSSX", "yyyy-MM-dd'T'kk:mm:ss.SSSSSSSSS", "yyyy-MM-DD'T'HH:mm:ss.SSSSSSSSS",
				"yyyy-MM-D'T'HH:mm:ss.SSSSSSSSS", "yyyy-MM-DD'T'HH:mm:s.SSSSSSSSS", "yyyy-M-dd'T'h:mm:ss.SSSSSSSSS",
				"yyyy-w-D'T'HH:mm:ss.SSSSSSSSS", "yyyyy-MM-dd'T'HH:mm:ss.SSSS'x'yyyy", "yyyyMM-dd-dd'T'HH:mm:ss.SSSSSSSSS",
				"'+'yyyyy-MM-dd'T'HH:mm:ss.SSSSSSSSS", "''yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSS", "'xxxx'yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSS",
				"'xxxx'yyyyy-MM-dd'T'HH:mm:ss.SSSSSSSSS", "yyyy-MM-dd'T'HH:mm:ss.SSSSSSDD", "Xyyyy-MM-dd'T'HH:mm:ss.SSSSSSSSS",
				"yyyy-MMM-dd'T'HH:mm:ss.SSSSSSSSS", "yyyy-MM-ddEHH:mm:ss.SSSSSSSSS", "EEEyyyy-MM-dd'T'HH:mm:ss.SSSSSSSSS",
				"ZZZyyyy-MM-dd'T'HH:mm:ss.SSSSSSSSS");
		// The check also errs toward "may write" where it cannot be exact: a zone name may be any text, and Xerial
		// rejects an unknown letter or an unterminated quote, but the check need not tell.
		List<String> conservative = List.of("yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSSz", "yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSSq",
				"'2026-11-29T10:15:30.123456789Z");
		for (String format : Stream.concat(writable.stream(), conservative.stream()).toList()) {
			assertFalse(SqliteDialect.isUnambiguousWrittenTimestampText("2026-11-29T10:15:30.123456789Z", format), format);
			assertFalse(SqliteDialect.isUnambiguousWrittenTimestampText("2026-11-29T10:15:30.123456789", format), format);
		}
	}

	@Test
	void accessorFailuresPreserveSqlRollbackCancellationAndFatalEvidence() {
		for (boolean connectionStep : new boolean[]{false, true}) {
			for (Throwable failure : new Throwable[]{new SQLException("rollback", "40001"),
					new SQLException("connection failed", "08006"), new IllegalStateException("application failure"),
					new AssertionError("fatal"),
					new SQLFeatureNotSupportedException("unsupported with cancellation", new InterruptedException("cancelled"))}) {
				AtomicInteger closes = new AtomicInteger();
				assertSame(failure, assertThrows(Throwable.class,
						() -> SqliteDialect.configuredDateStringFormat(resultSet(connectionStep, failure, closes))));
				assertEquals(0, closes.get());
			}
		}
	}

	@Test
	void unsupportedCapabilityCannotHideRollbackOrUnreadableDiagnostics() {
		for (boolean connectionStep : new boolean[]{false, true}) {
			SQLException rollback = new SQLException("rollback", "40001");
			SQLFeatureNotSupportedException unsupported = new SQLFeatureNotSupportedException("unsupported");
			unsupported.addSuppressed(rollback);
			assertSame(unsupported, assertThrows(SQLException.class,
					() -> SqliteDialect.configuredDateStringFormat(resultSet(connectionStep, unsupported, new AtomicInteger()))));
			RuntimeException diagnostic = new IllegalStateException("unreadable SQLState");
			SQLFeatureNotSupportedException unreadable = new SQLFeatureNotSupportedException("unavailable") {
				private boolean first = true;
				@Override public String getSQLState() {
					if (this.first) { this.first = false; throw diagnostic; }
					return null;
				}
			};
			assertSame(unreadable, assertThrows(SQLException.class,
					() -> SqliteDialect.configuredDateStringFormat(resultSet(connectionStep, unreadable, new AtomicInteger()))));
			assertArrayEquals(new Throwable[]{diagnostic}, unreadable.getSuppressed());
		}
	}

	@Test
	void nonNativeBorrowedConnectionReturnsUnknownWithoutClosingHandles() throws Exception {
		AtomicInteger closes = new AtomicInteger();
		java.sql.Connection connection = (java.sql.Connection) Proxy.newProxyInstance(
				java.sql.Connection.class.getClassLoader(), new Class<?>[]{java.sql.Connection.class},
				(proxy, method, args) -> {
					if (method.getName().equals("close")) { closes.incrementAndGet(); return null; }
					if (method.getName().equals("isWrapperFor")) return false;
					throw new AssertionError(method);
				});
		Statement statement = (Statement) Proxy.newProxyInstance(Statement.class.getClassLoader(),
				new Class<?>[]{Statement.class}, (proxy, method, args) -> {
					if (method.getName().equals("close")) { closes.incrementAndGet(); return null; }
					if (method.getName().equals("getConnection")) return connection;
					throw new AssertionError(method);
				});
		ResultSet resultSet = (ResultSet) Proxy.newProxyInstance(ResultSet.class.getClassLoader(),
				new Class<?>[]{ResultSet.class}, (proxy, method, args) -> {
					if (method.getName().equals("close")) { closes.incrementAndGet(); return null; }
					if (method.getName().equals("getStatement")) return statement;
					throw new AssertionError(method);
				});
		assertNull(SqliteDialect.configuredDateStringFormat(resultSet));
		assertEquals(0, closes.get());
	}

	private static ResultSet resultSet(boolean connectionStep, Throwable failure, AtomicInteger closes) {
		Statement statement = (Statement) Proxy.newProxyInstance(Statement.class.getClassLoader(), new Class<?>[]{Statement.class},
				(proxy, method, args) -> {
					if (method.getName().equals("close")) { closes.incrementAndGet(); return null; }
					if (method.getName().equals("getConnection")) {
						if (failure != null) throw failure;
						return null;
					}
					throw new AssertionError(method);
				});
		return (ResultSet) Proxy.newProxyInstance(ResultSet.class.getClassLoader(), new Class<?>[]{ResultSet.class},
				(proxy, method, args) -> {
					if (method.getName().equals("close")) { closes.incrementAndGet(); return null; }
					if (method.getName().equals("getStatement")) {
						if (connectionStep) return statement;
						if (failure != null) throw failure;
						return null;
					}
					throw new AssertionError(method);
				});
	}
}
