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

import java.sql.Connection;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;

import static java.util.Objects.requireNonNull;

/**
 * Reflective transport for one physical PostgreSQL-family notification session using pgjdbc or the
 * explicitly supported YugabyteDB smart driver.
 */
final class PostgresNotificationTransport implements NotificationTransport {
	private static final int CLEANUP_NETWORK_TIMEOUT_MILLISECONDS = 30_000;
	private static final long NANOS_PER_MILLISECOND = 1_000_000L;
	@NonNull
	private static final Duration MAX_WAIT_SLICE = Duration.ofMillis(250);
	@NonNull
	private final Connection connection;
	@NonNull
	private final PostgresNotificationAdapter adapter;
	private boolean connectionUncertain;

	private PostgresNotificationTransport(@NonNull Connection connection,
																				@NonNull PostgresNotificationAdapter adapter) {
		this.connection = requireNonNull(connection);
		this.adapter = requireNonNull(adapter);
	}

	@NonNull
	static NotificationTransport open(@NonNull Connection connection)
			throws SQLException, NotificationReceiveUnsupportedException {
		requireNonNull(connection);

		try {
			return new PostgresNotificationTransport(
					connection, PostgresNotificationAdapter.forConnection(connection));
		} catch (SQLFeatureNotSupportedException exception) {
			throw unsupported("JDBC connection does not support PostgreSQL notification receive unwrapping", exception);
		} catch (SQLException exception) {
			if (isConnectionFailure(connection, exception))
				throw exception;

			throw unsupported("JDBC connection cannot expose PostgreSQL notification receive support", exception);
		} catch (UnsupportedOperationException exception) {
			throw unsupported("JDBC connection does not support PostgreSQL notification receive unwrapping", exception);
		}
	}

	@Override
	public void listen(@NonNull Set<@NonNull String> channels,
			@NonNull Consumer<? super SQLException> statementFailureObserver) throws SQLException {
		requireNonNull(channels);
		requireNonNull(statementFailureObserver);

		if (channels.isEmpty())
			throw new IllegalArgumentException("channels must not be empty");

		for (String channel : channels)
			PostgresNotificationSupport.INSTANCE.validateChannel(requireNonNull(channel));

		Statement statement = this.connection.createStatement();
		Throwable primary = null;
		try {
			for (String channel : channels)
				executeNotificationStatement(statement, "LISTEN " + quotedIdentifier(channel), statementFailureObserver);
		} catch (SQLException | RuntimeException | Error failure) {
			primary = failure;
			throw failure;
		} finally {
			JdbcResources.close(statement, primary);
		}
	}

	@Override
	public void unlistenAll(@NonNull Consumer<? super SQLException> statementFailureObserver) throws SQLException {
		Statement statement = this.connection.createStatement();
		Throwable primary = null;
		try {
			executeNotificationStatement(statement, "UNLISTEN *", statementFailureObserver);
		} catch (SQLException | RuntimeException | Error failure) {
			primary = failure;
			throw failure;
		} finally {
			JdbcResources.close(statement, primary);
		}
	}

	private static void executeNotificationStatement(Statement statement, String sql,
			Consumer<? super SQLException> statementFailureObserver) throws SQLException {
		try {
			statement.execute(sql);
		} catch (SQLException failure) {
			statementFailureObserver.accept(failure);
			throw failure;
		}
	}

	@Override
	public void unlistenAllForCleanup() throws SQLException {
		try {
			int originalTimeout;

			try {
				originalTimeout = this.connection.getNetworkTimeout();
			} catch (SQLFeatureNotSupportedException | UnsupportedOperationException | AbstractMethodError failure) {
				// Legacy wrappers may not expose JDBC 4.1 network-timeout support. Cleanup remains compatible,
				// but cannot apply the defensive timeout cap when capability discovery itself is unsupported.
				unlistenAll(ignored -> {});
				return;
			}

			int cleanupTimeout = originalTimeout > 0
					? Math.min(originalTimeout, CLEANUP_NETWORK_TIMEOUT_MILLISECONDS)
					: CLEANUP_NETWORK_TIMEOUT_MILLISECONDS;
			boolean timeoutChanged = cleanupTimeout != originalTimeout;

			if (timeoutChanged) {
				try {
					this.connection.setNetworkTimeout(Runnable::run, cleanupTimeout);
				} catch (SQLFeatureNotSupportedException | UnsupportedOperationException | AbstractMethodError failure) {
					// An explicit capability failure from the initial guard installation occurs before the
					// timeout is mutated. Fall back to the same cleanup available to legacy JDBC wrappers.
					unlistenAll(ignored -> {});
					return;
				}
			}

			// unlistenAll() returns only after both statement execution and statement close succeed.
			unlistenAll(ignored -> {});

			if (timeoutChanged)
				this.connection.setNetworkTimeout(Runnable::run, originalTimeout);
		} catch (SQLException | RuntimeException | Error failure) {
			this.connectionUncertain = true;
			throw failure;
		}
	}

	@NonNull
	@Override
	public List<@NonNull Notification> receive(@NonNull Duration waitSlice) throws SQLException {
		requireNonNull(waitSlice);

		if (waitSlice.isZero() || waitSlice.isNegative())
			throw new IllegalArgumentException("waitSlice must be positive");

		if (waitSlice.compareTo(MAX_WAIT_SLICE) > 0)
			throw new IllegalArgumentException("waitSlice must not exceed 250 milliseconds");

		long waitNanos = waitSlice.toNanos();
		int waitMilliseconds = (int) Math.max(1L,
				(waitNanos + NANOS_PER_MILLISECOND - 1L) / NANOS_PER_MILLISECOND);

		return mapNotifications(guardedReceive(() -> this.adapter.receive(waitMilliseconds)));
	}

	@NonNull
	@Override
	public List<@NonNull Notification> drain() throws SQLException {
		return mapNotifications(guardedReceive(this.adapter::receive));
	}

	@Override
	public boolean isConnectionUncertain() {
		return this.connectionUncertain;
	}

	@NonNull
	private Object[] guardedReceive(@NonNull DriverReceive driverReceive) throws SQLException {
		requireNonNull(driverReceive);

		Integer originalTimeout = null;
		Throwable receiveFailure = null;

		try {
			try {
				originalTimeout = this.connection.getNetworkTimeout();
			} catch (SQLFeatureNotSupportedException | UnsupportedOperationException | AbstractMethodError failure) {
				throw unsupported("JDBC connection does not support notification receive timeout guarding", failure);
			} catch (SQLException failure) {
				if (isConnectionFailure(this.connection, failure))
					throw failure;

				throw unsupported("JDBC connection cannot inspect notification receive timeout guarding", failure);
			}

			if (originalTimeout > 0) {
				try {
					this.connection.setNetworkTimeout(Runnable::run, 0);
				} catch (SQLFeatureNotSupportedException | UnsupportedOperationException | AbstractMethodError failure) {
					throw unsupported("JDBC connection does not support notification receive timeout guarding", failure);
				} catch (SQLException failure) {
					if (isConnectionFailure(this.connection, failure))
						throw failure;

					throw unsupported("JDBC connection cannot neutralize notification receive timeout guarding", failure);
				}
			}

			try {
				return driverReceive.receive();
			} catch (SQLFeatureNotSupportedException | UnsupportedOperationException | AbstractMethodError failure) {
				throw unsupported("PostgreSQL notification receive adapter is incompatible", failure);
			}
		} catch (SQLException | RuntimeException | Error failure) {
			this.connectionUncertain = true;
			receiveFailure = failure;
			throw failure;
		} finally {
			if (originalTimeout != null && originalTimeout > 0) {
				try {
					this.connection.setNetworkTimeout(Runnable::run, originalTimeout);
				} catch (SQLFeatureNotSupportedException | UnsupportedOperationException | AbstractMethodError failure) {
					NotificationReceiveUnsupportedException restoreFailure = unsupported(
							"JDBC connection does not support notification receive timeout restoration", failure);
					this.connectionUncertain = true;

					if (receiveFailure == null)
						throw restoreFailure;

					if (restoreFailure != receiveFailure)
						receiveFailure.addSuppressed(restoreFailure);
				} catch (SQLException restoreFailure) {
					this.connectionUncertain = true;

					if (restoreFailure != receiveFailure) {
						Throwable classifiedRestoreFailure = isConnectionFailure(this.connection, restoreFailure)
								? restoreFailure
								: unsupported(
										"JDBC connection cannot restore notification receive timeout guarding",
										restoreFailure);

						if (receiveFailure == null) {
							if (classifiedRestoreFailure instanceof SQLException)
								throw (SQLException) classifiedRestoreFailure;

							throw (NotificationReceiveUnsupportedException) classifiedRestoreFailure;
						}

						receiveFailure.addSuppressed(classifiedRestoreFailure);
					}
				} catch (RuntimeException | Error restoreFailure) {
					this.connectionUncertain = true;

					if (receiveFailure == null)
						throw restoreFailure;

					if (restoreFailure != receiveFailure)
						receiveFailure.addSuppressed(restoreFailure);
				}
			}
		}
	}

	@NonNull
	private List<@NonNull Notification> mapNotifications(Object[] pgNotifications) {
		/*
		 * Conversion intentionally occurs after guardedReceive returns. The driver has already decoded and dequeued
		 * the protocol batch, and the original network timeout has been restored. A mapping Error therefore does not imply
		 * physical-connection uncertainty and must not trigger connection-loss metrics or abort an otherwise healthy
		 * connection.
		 */
		if (pgNotifications == null || pgNotifications.length == 0)
			return List.of();

		List<Notification> notifications = new ArrayList<>(pgNotifications.length);

		for (Object pgNotification : pgNotifications) {
			requireNonNull(pgNotification);
			String payload = this.adapter.notificationPayload(pgNotification);
			// PostgreSQL's notification payload is never null; defensively preserve that backend-specific contract.
			notifications.add(Notification.of(
					this.adapter.notificationName(pgNotification), payload == null ? "" : payload));
		}

		return List.copyOf(notifications);
	}

	@NonNull
	private static String quotedIdentifier(@NonNull String identifier) {
		requireNonNull(identifier);
		return '"' + identifier.replace("\"", "\"\"") + '"';
	}

	private static boolean isConnectionFailure(@NonNull Connection connection,
																						 @NonNull SQLException exception) {
		requireNonNull(connection);
		requireNonNull(exception);

		try {
			if (hasConnectionSqlState(exception))
				return true;

			return connection.isClosed();
		} catch (Throwable diagnosticFailure) {
			// Classification must not replace a receive failure, including while restoring a timeout in
			// finally. If exception metadata or connection health is unreadable, disposal must fail closed.
			ThrowableGraph.retainInspectionFailure(exception, diagnosticFailure);
			return true;
		}
	}

	private static boolean hasConnectionSqlState(@NonNull SQLException exception) {
		requireNonNull(exception);
		String sqlState = exception.getSQLState();
		return sqlState != null && sqlState.startsWith("08");
	}

	@NonNull
	private static NotificationReceiveUnsupportedException unsupported(@NonNull String message,
																																		 @Nullable Throwable cause) {
		return new NotificationReceiveUnsupportedException(message, cause);
	}

	@FunctionalInterface
	private interface DriverReceive {
		Object[] receive() throws SQLException;
	}
}
