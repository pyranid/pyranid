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
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/** Xerial is not on this classpath, so the reset finds no driver connection and runs its statements through JDBC. */
class SqliteTransactionResetTests {
	private static final String PROBE = "PRAGMA temp.synchronous = OFF";

	@Test
	void resetBeginsOnlyWhileTheAutocommitSettingIsFalse() throws Exception {
		var open = new FakeConnection(false, null, null);
		SqliteTransactionReset.reset(open.connection());
		assertEquals(List.of("ROLLBACK", "BEGIN"), open.executed);

		var autoCommit = new FakeConnection(true, null, null);
		SqliteTransactionReset.reset(autoCommit.connection());
		assertEquals(List.of("ROLLBACK"), autoCommit.executed);
	}

	@Test
	void rollbackThatFailsWithoutShowingNoTransactionFailsTheReset() {
		// A wrapper's copy of SQLite's message does not show where it came from, so SQLite is asked. Preparing the check fails
		// while a transaction is open, or when it is blocked or the wrapper fails another way.
		var interrupted = new SQLException("[SQLITE_INTERRUPT] Operation terminated by sqlite3_interrupt() (interrupted)", null, 9);
		var noTransactionCopy = new SQLException(
				"[SQLITE_ERROR] SQL error or missing database (cannot rollback - no transaction is active)", null, 1);
		var transactionOpen = new SQLException("translated: Safety level may not be changed inside a transaction", null, 1);
		var wrapperFailure = new IllegalStateException("wrapper failed");
		for (var failure : List.of(interrupted, noTransactionCopy)) {
			for (Exception probeFailure : List.of(transactionOpen, wrapperFailure)) {
				for (boolean autoCommit : new boolean[]{false, true}) {
					var connection = new FakeConnection(autoCommit, failure, probeFailure);
					assertSame(failure, assertThrows(SQLException.class, () -> SqliteTransactionReset.reset(connection.connection())));
					assertEquals(List.of("ROLLBACK"), connection.executed);
					assertEquals(List.of(PROBE), connection.prepared);
				}
			}
		}
	}

	@Test
	void rollbackThatFailsWithNoTransactionOpenAfterwardsLeavesNothingToRollBack() throws Exception {
		// A wrapper that replaces the driver's exceptions hides SQLite's own report, but cannot hide a check that succeeds.
		var translated = new SQLException("translated: cannot rollback - no transaction is active");
		for (boolean autoCommit : new boolean[]{false, true}) {
			var connection = new FakeConnection(autoCommit, translated, null);
			SqliteTransactionReset.reset(connection.connection());
			assertEquals(autoCommit ? List.of("ROLLBACK") : List.of("ROLLBACK", "BEGIN"), connection.executed);
			assertEquals(List.of(PROBE), connection.prepared);
		}
	}

	@Test
	void beginThatFailsAfterAnAcceptedRollbackFailureKeepsBoth() {
		var translated = new SQLException("translated: cannot rollback - no transaction is active");
		var busy = new SQLException("translated: [SQLITE_BUSY] The database file is locked (database is locked)", null, 5);
		var connection = new FakeConnection(false, translated, null, busy);
		assertSame(busy, assertThrows(SQLException.class, () -> SqliteTransactionReset.reset(connection.connection())));
		assertArrayEquals(new Throwable[]{translated}, busy.getSuppressed());
		assertEquals(List.of("ROLLBACK", "BEGIN"), connection.executed);
	}

	/**
	 * A connection whose {@code ROLLBACK} and {@code BEGIN} fail with {@code rollbackFailure} and {@code beginFailure}, if not
	 * null, and on which preparing the check fails with {@code probeFailure}, if not null. It runs statement text only through
	 * {@code Statement.executeUpdate}, and prepares only the check.
	 */
	private record FakeConnection(boolean autoCommit, @Nullable SQLException rollbackFailure, @Nullable Exception probeFailure,
																@Nullable SQLException beginFailure, List<String> executed, List<String> prepared) {
		FakeConnection(boolean autoCommit, @Nullable SQLException rollbackFailure, @Nullable Exception probeFailure) {
			this(autoCommit, rollbackFailure, probeFailure, null);
		}

		FakeConnection(boolean autoCommit, @Nullable SQLException rollbackFailure, @Nullable Exception probeFailure,
									 @Nullable SQLException beginFailure) {
			this(autoCommit, rollbackFailure, probeFailure, beginFailure, new ArrayList<>(), new ArrayList<>());
		}

		Connection connection() {
			return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
					(proxy, method, arguments) -> switch (method.getName()) {
						case "prepareStatement" -> check((String) arguments[0]);
						case "createStatement" -> statement();
						case "getAutoCommit" -> this.autoCommit;
						case "isWrapperFor" -> false;
						case "unwrap" -> throw new SQLException("not a wrapper");
						default -> throw new UnsupportedOperationException(method.getName());
					});
		}

		private PreparedStatement check(String sql) throws Exception {
			assertEquals(PROBE, sql);
			this.prepared.add(sql);
			if (this.probeFailure != null) throw this.probeFailure;
			return (PreparedStatement) Proxy.newProxyInstance(PreparedStatement.class.getClassLoader(),
					new Class<?>[]{PreparedStatement.class}, (proxy, method, arguments) -> switch (method.getName()) {
						case "close" -> null;
						default -> throw new UnsupportedOperationException(method.getName());
					});
		}

		private Statement statement() {
			return (Statement) Proxy.newProxyInstance(Statement.class.getClassLoader(), new Class<?>[]{Statement.class},
					(proxy, method, arguments) -> switch (method.getName()) {
						case "executeUpdate" -> {
							String sql = (String) arguments[0];
							this.executed.add(sql);
							if (sql.equals("ROLLBACK") && this.rollbackFailure != null) throw this.rollbackFailure;
							if (sql.equals("BEGIN") && this.beginFailure != null) throw this.beginFailure;
							yield 0;
						}
						case "close" -> null;
						default -> throw new UnsupportedOperationException(method.getName());
					});
		}
	}
}
