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
import org.jspecify.annotations.NonNull;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

/**
 * @author <a href="https://www.revetkn.com">Mark Allen</a>
 * @since 4.4.0
 */
public class TransactionRetryTests {
	@Test
	public void testTransactionWithRetryRetriesToSuccessAndReturnsValue() {
		Database database = database("retry_success");
		AtomicInteger attempts = new AtomicInteger();
		List<Long> transactionIds = new ArrayList<>();
		RetryPolicy retryPolicy = retryPolicy(3);
		DatabaseException firstFailure = serializationFailure("first");

		TransactionRetryResult<String> result = database.transactionWithRetry(retryPolicy, () -> {
			transactionIds.add(database.currentTransaction().orElseThrow().id());

			if (attempts.incrementAndGet() == 1)
				throw firstFailure;

			return Optional.of("success");
		});

		Assertions.assertEquals(Optional.of("success"), result.getValue());
		Assertions.assertEquals(List.of(firstFailure), result.getFailures());
		Assertions.assertEquals(TransactionResult.COMMITTED, result.getCompletion().getResult());
		Assertions.assertEquals(transactionIds.get(1), result.getCompletion().getTransactionId());
		Assertions.assertEquals(2, result.getAttemptCount());
		Assertions.assertTrue(result.wasRetried());
		Assertions.assertThrows(UnsupportedOperationException.class, () ->
				result.getFailures().add(serializationFailure("mutation")));
		Assertions.assertEquals(2, attempts.get());
		Assertions.assertEquals(2, transactionIds.size());
		Assertions.assertNotEquals(transactionIds.get(0), transactionIds.get(1),
				"Each retry attempt should use a fresh Transaction");
	}

	@Test
	public void retryResultExposesRollbackOnlyFinalAttemptAndPreservesTheReturnedValue() {
		Database database = database("retry_rollback_value");
		List<TransactionCompletion> observed = new ArrayList<>();
		TransactionOptions options = TransactionOptions.withIsolation(TransactionIsolation.DEFAULT)
				.completionObserver(observed::add).build();
		TransactionRetryResult<String> result = database.transactionWithRetry(retryPolicy(2), options, () -> {
			database.query("VALUES (1)").fetchObject(Integer.class);
			database.currentTransaction().orElseThrow().setRollbackOnly(true);
			return Optional.of("attempted");
		});
		Assertions.assertEquals(Optional.of("attempted"), result.getValue());
		Assertions.assertEquals(TransactionResult.ROLLED_BACK, result.getCompletion().getResult());
		Assertions.assertSame(observed.get(0), result.getCompletion());
		Assertions.assertEquals(1, result.getAttemptCount());
	}

	@Test
	public void testTransactionWithRetryReturnsResultWithoutFailuresWhenNoRetry() {
		Database database = database("retry_no_failure");
		RetryPolicy retryPolicy = retryPolicy(3);

		TransactionRetryResult<String> result = database.transactionWithRetry(retryPolicy, () -> Optional.of("success"));

		Assertions.assertEquals(Optional.of("success"), result.getValue());
		Assertions.assertEquals(List.of(), result.getFailures());
		Assertions.assertEquals(1, result.getAttemptCount());
		Assertions.assertFalse(result.wasRetried());
	}

	@Test
	public void testTransactionWithRetryExhaustionThrowsFinalFailureWithPriorSuppressed() {
		Database database = database("retry_exhaustion");
		RetryPolicy retryPolicy = retryPolicy(3);
		DatabaseException first = serializationFailure("first");
		DatabaseException second = serializationFailure("second");
		DatabaseException third = serializationFailure("third");
		List<DatabaseException> failures = List.of(first, second, third);
		AtomicInteger attempts = new AtomicInteger();

		DatabaseException thrown = Assertions.assertThrows(DatabaseException.class, () ->
				database.transactionWithRetry(retryPolicy, () -> {
					throw failures.get(attempts.getAndIncrement());
				}));

		Assertions.assertSame(third, thrown);
		Assertions.assertArrayEquals(new Throwable[]{first, second}, thrown.getSuppressed());
	}

	@Test
	public void testTransactionWithRetryDoesNotCallConditionOnFinalFailedAttempt() {
		Database database = database("retry_final_no_condition");
		AtomicInteger conditionCalls = new AtomicInteger();
		RetryPolicy retryPolicy = RetryPolicy.ofMaxAttempts(1, RetryPolicy.Backoff.fixed(Duration.ZERO), failure -> {
			conditionCalls.incrementAndGet();
			return true;
		});

		DatabaseException thrown = Assertions.assertThrows(DatabaseException.class, () ->
				database.transactionWithRetry(retryPolicy, () -> {
					throw serializationFailure("final");
				}));

		Assertions.assertTrue(thrown.isSerializationFailure());
		Assertions.assertEquals(0, conditionCalls.get());
	}

	@Test
	public void testTransactionWithRetryStopsOnNonRetryableFailureAfterPriorRetry() {
		Database database = database("retry_nonretryable");
		RetryPolicy retryPolicy = retryPolicy(3);
		DatabaseException first = serializationFailure("first");
		DatabaseException second = syntaxFailure("second");
		AtomicInteger attempts = new AtomicInteger();

		DatabaseException thrown = Assertions.assertThrows(DatabaseException.class, () ->
				database.transactionWithRetry(retryPolicy, () -> {
					if (attempts.getAndIncrement() == 0)
						throw first;

					throw second;
				}));

		Assertions.assertSame(second, thrown);
		Assertions.assertArrayEquals(new Throwable[]{first}, thrown.getSuppressed());
		Assertions.assertEquals(2, attempts.get());
	}

	@Test
	public void testTransactionWithRetryFailsInsideExistingTransaction() {
		Database database = database("retry_existing_transaction");
		RetryPolicy retryPolicy = retryPolicy(3);

		Assertions.assertThrows(IllegalStateException.class, () ->
				database.transaction(() ->
						database.transactionWithRetry(retryPolicy, () -> Optional.of("nested"))));
	}

	@Test
	public void testTransactionWithRetryPreInterruptedFailureStopsBeforePolicy() {
		Database database = database("retry_interrupt");
		RetryPolicy retryPolicy = RetryPolicy.ofMaxAttempts(3, (attempt, failure) -> {
			throw new AssertionError("Interrupted attempts must not invoke backoff");
		}, failure -> {
			throw new AssertionError("Interrupted attempts must not invoke the condition");
		});
		DatabaseException failure = serializationFailure("interrupted");

		try {
			Thread.currentThread().interrupt();

			DatabaseException thrown = Assertions.assertThrows(DatabaseException.class, () ->
					database.transactionWithRetry(retryPolicy, () -> {
						throw failure;
					}));

			Assertions.assertSame(failure, thrown);
			Assertions.assertTrue(Thread.currentThread().isInterrupted());
			Assertions.assertEquals(0, thrown.getSuppressed().length);
		} finally {
			Thread.interrupted();
		}
	}

	@Test
	public void testTransactionWithRetryConditionFailurePreservesDatabaseFailure() {
		Database database = database("retry_condition_failure");
		RuntimeException conditionFailure = new RuntimeException("condition");
		DatabaseException databaseFailure = serializationFailure("serialization");
		RetryPolicy retryPolicy = RetryPolicy.ofMaxAttempts(3, RetryPolicy.Backoff.fixed(Duration.ZERO), failure -> {
			throw conditionFailure;
		});

		RuntimeException thrown = Assertions.assertThrows(RuntimeException.class, () ->
				database.transactionWithRetry(retryPolicy, () -> {
					throw databaseFailure;
				}));

		Assertions.assertSame(conditionFailure, thrown);
		Assertions.assertArrayEquals(new Throwable[]{databaseFailure}, thrown.getSuppressed());
	}

	@Test
	public void testTransactionWithRetryBackoffFailurePreservesDatabaseFailure() {
		Database database = database("retry_backoff_failure");
		RuntimeException backoffFailure = new RuntimeException("backoff");
		DatabaseException databaseFailure = serializationFailure("serialization");
		RetryPolicy retryPolicy = RetryPolicy.ofMaxAttempts(3, (attempt, failure) -> {
			throw backoffFailure;
		}, RetryPolicy.Condition.serializationFailure());

		RuntimeException thrown = Assertions.assertThrows(RuntimeException.class, () ->
				database.transactionWithRetry(retryPolicy, () -> {
					throw databaseFailure;
				}));

		Assertions.assertSame(backoffFailure, thrown);
		Assertions.assertArrayEquals(new Throwable[]{databaseFailure}, thrown.getSuppressed());
	}

	@Test
	public void testTransactionWithRetryPostTransactionOperationsArePerAttempt() {
		Database database = database("retry_post_transaction");
		RetryPolicy retryPolicy = retryPolicy(3);
		AtomicInteger attempts = new AtomicInteger();
		List<TransactionResult> transactionResults = new ArrayList<>();

		TransactionRetryResult<Void> result = database.transactionWithRetry(retryPolicy, () -> {
			database.currentTransaction().orElseThrow().addPostTransactionOperation(transactionResults::add);

			if (attempts.incrementAndGet() == 1)
				throw serializationFailure("first");
		});

		Assertions.assertEquals(Optional.empty(), result.getValue());
		Assertions.assertEquals(1, result.getFailures().size());
		Assertions.assertEquals(2, result.getAttemptCount());
		Assertions.assertTrue(result.wasRetried());
		Assertions.assertEquals(List.of(TransactionResult.ROLLED_BACK, TransactionResult.COMMITTED), transactionResults);
	}

	@Test
	public void testTransactionWithRetryPostTransactionFailureAfterRetryableFailureDoesNotPreventRetry() {
		Database database = database("retry_post_transaction_failure_after_retryable_failure");
		RetryPolicy retryPolicy = retryPolicy(3);
		AtomicInteger attempts = new AtomicInteger();
		RuntimeException postFailure = new RuntimeException("post");

		database.transactionWithRetry(retryPolicy, () -> {
			if (attempts.incrementAndGet() == 1) {
				database.currentTransaction().orElseThrow().addPostTransactionOperation(result -> {
					throw postFailure;
				});

				throw serializationFailure("first");
			}
		});

		Assertions.assertEquals(2, attempts.get());
	}

	@Test
	public void testTransactionWithRetryPostTransactionFailureAfterCommitDoesNotRetryCommittedWork() {
		Database database = database("retry_post_transaction_failure_after_commit");
		RetryPolicy retryPolicy = retryPolicy(3);
		AtomicInteger attempts = new AtomicInteger();
		RuntimeException postFailure = new RuntimeException("post");

		PostTransactionOperationException thrown = Assertions.assertThrows(PostTransactionOperationException.class, () ->
				database.transactionWithRetry(retryPolicy, () -> {
					attempts.incrementAndGet();
					database.currentTransaction().orElseThrow().addPostTransactionOperation(result -> {
						throw postFailure;
					});
				}));

		Assertions.assertEquals(1, attempts.get());
		Assertions.assertSame(postFailure, thrown.getCause());
		Assertions.assertEquals(TransactionResult.COMMITTED, thrown.getTransactionResult());
	}

	@Test
	public void testTransactionWithRetryDoesNotReplayCommittedWorkWhenConnectionCloseFails() {
		DataSource delegate = createInMemoryDataSource("retry_committed_close_failure");
		Database setupDatabase = Database.with(delegate, DatabaseType.GENERIC).build();
		setupDatabase.query("CREATE TABLE events (id INT)").execute();

		Database database = Database.with(closeFailingDataSource(delegate), DatabaseType.GENERIC).build();
		AtomicInteger attempts = new AtomicInteger();

		DatabaseException thrown = Assertions.assertThrows(DatabaseException.class, () ->
				database.transactionWithRetry(retryPolicy(3), () -> {
					attempts.incrementAndGet();
					database.query("INSERT INTO events(id) VALUES (1)").execute();
				}));

		Assertions.assertEquals(1, attempts.get(), "Committed work must never be replayed after cleanup failure");
		Assertions.assertTrue(thrown.getMessage().contains("Unable to close database connection"));
		Assertions.assertEquals(1L, setupDatabase.query("SELECT COUNT(*) FROM events").fetchObject(Long.class).orElseThrow());
	}

	@Test
	public void testTransactionWithRetryAppliesOptionsEachAttempt() {
		Database database = database("retry_options");
		RetryPolicy retryPolicy = retryPolicy(3);
		TransactionOptions transactionOptions = TransactionOptions.withIsolation(TransactionIsolation.SERIALIZABLE).build();
		AtomicInteger attempts = new AtomicInteger();
		List<TransactionIsolation> isolations = new ArrayList<>();

		database.transactionWithRetry(retryPolicy, transactionOptions, () -> {
			isolations.add(database.currentTransaction().orElseThrow().getTransactionIsolation());

			if (attempts.incrementAndGet() == 1)
				throw serializationFailure("first");
		});

		Assertions.assertEquals(List.of(TransactionIsolation.SERIALIZABLE, TransactionIsolation.SERIALIZABLE), isolations);
	}

	@Test
	public void testTransactionWithRetryBackoffNullOrNegativeFailsFast() {
		Database database = database("retry_backoff_bad_value");
		DatabaseException nullDelayFailure = serializationFailure("null");
		RetryPolicy nullDelayPolicy = RetryPolicy.ofMaxAttempts(3, (attempt, failure) -> null, RetryPolicy.Condition.serializationFailure());

		NullPointerException nullDelay = Assertions.assertThrows(NullPointerException.class, () ->
				database.transactionWithRetry(nullDelayPolicy, () -> {
					throw nullDelayFailure;
				}));
		Assertions.assertArrayEquals(new Throwable[]{nullDelayFailure}, nullDelay.getSuppressed());

		DatabaseException negativeDelayFailure = serializationFailure("negative");
		RetryPolicy negativeDelayPolicy = RetryPolicy.ofMaxAttempts(3, (attempt, failure) -> Duration.ofNanos(-1),
				RetryPolicy.Condition.serializationFailure());

		IllegalArgumentException negativeDelay = Assertions.assertThrows(IllegalArgumentException.class, () ->
				database.transactionWithRetry(negativeDelayPolicy, () -> {
					throw negativeDelayFailure;
				}));
		Assertions.assertArrayEquals(new Throwable[]{negativeDelayFailure}, negativeDelay.getSuppressed());
	}

	private RetryPolicy retryPolicy(Integer maxAttempts) {
		return RetryPolicy.ofMaxAttempts(maxAttempts, RetryPolicy.Backoff.fixed(Duration.ZERO), RetryPolicy.Condition.serializationFailure());
	}

	private DatabaseException serializationFailure(String message) {
		return new DatabaseException(message, new SQLException(message, "40001", 0), DatabaseType.GENERIC.dialect());
	}

	private DatabaseException syntaxFailure(String message) {
		return new DatabaseException(message, new SQLException(message, "42000", 0), DatabaseType.GENERIC.dialect());
	}

	private Database database(String databaseName) {
		return Database.with(createInMemoryDataSource(databaseName), DatabaseType.GENERIC).build();
	}

	private DataSource closeFailingDataSource(@NonNull DataSource delegate) {
		requireNonNull(delegate);

		return (DataSource) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{DataSource.class},
				(proxy, method, args) -> {
					Object result;

					try {
						result = method.invoke(delegate, args);
					} catch (InvocationTargetException e) {
						throw e.getCause();
					}

					if (!(result instanceof Connection connection))
						return result;

					return Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{Connection.class},
							(connectionProxy, connectionMethod, connectionArgs) -> {
								try {
									Object connectionResult = connectionMethod.invoke(connection, connectionArgs);

									if ("close".equals(connectionMethod.getName()))
										throw new SQLException("close failed", "40001");

									return connectionResult;
								} catch (InvocationTargetException e) {
									throw e.getCause();
								}
							});
				});
	}

	private DataSource createInMemoryDataSource(@NonNull String databaseName) {
		requireNonNull(databaseName);

		JDBCDataSource dataSource = new JDBCDataSource();
		dataSource.setUrl(format("jdbc:hsqldb:mem:%s", databaseName));
		dataSource.setUser("sa");
		dataSource.setPassword("");

		return dataSource;
	}
}
