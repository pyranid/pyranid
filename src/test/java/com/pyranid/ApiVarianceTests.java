/*
 * Copyright 2026 Revetware LLC.
 * Licensed under the Apache License, Version 2.0.
 */
package com.pyranid;

import org.hsqldb.jdbc.JDBCConnection;
import org.hsqldb.jdbc.JDBCDataSource;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Each call passes an argument that is type-safe but did not compile against the invariant signatures that
 * 4.9 and the 4.10 candidate declared, so compiling this class is half of each test. The exception is
 * {@code StatementContext.Builder.parameters(List)}: a {@code List<String>} compiled there, but bound as a single
 * varargs element. The lambdas and method references that return a subtype's {@code Optional} also failed against
 * the {@code ? extends T} parameters alone, because a lambda's target is then the callback type for {@code T} itself.
 * Two checks are runtime-only and compiled before: {@code everyCallbackStillTreatsANullOptionalAsEmpty}, and the
 * {@code Found} operation, which declares the {@code Optional<CharSequence>} its type argument already allowed. Some
 * others are regression guards that compiled before and must still compile: the getter compositions in
 * {@code transactionCallbacksAcceptConsumersOfSupertypes}, and {@code exact} and {@code direct} in
 * {@code rowMapperLambdasAndMethodReferencesMayReturnASubtypesOptional}.
 */
class ApiVarianceTests {
	private final Database database;

	ApiVarianceTests() {
		JDBCDataSource source = new JDBCDataSource();
		source.setUrl("jdbc:hsqldb:mem:" + UUID.randomUUID());
		database = Database.with(source, DatabaseType.GENERIC).build();
		database.query("CREATE TABLE items (id INTEGER PRIMARY KEY, label VARCHAR(16))").execute();
	}

	@Test
	void bindingsAndBatchGroupsAcceptMapsOfAnyValueType() {
		Map<String, String> label = Map.of("label", "bound");
		database.query("INSERT INTO items VALUES (:id, :label)").bind("id", 1).bindAll(label).execute();

		List<Map<String, Integer>> ids = List.of(Map.of("id", 2), Map.of("id", 3));
		assertEquals(List.of(1L, 1L), database.query("INSERT INTO items (id) VALUES (:id)").executeBatch(ids));

		HashMap<String, Object> six = new HashMap<>(Map.of("id", 6, "label", "hash"));
		List<HashMap<String, Object>> hashMaps = List.of(six);
		assertEquals(List.of(1L), database.query("INSERT INTO items VALUES (:id, :label)").executeBatch(hashMaps));

		// Stream.toList() keeps the inferred element type, here Map<String, Serializable & Comparable<...>>
		assertEquals(List.of(1L, 1L), database.query("INSERT INTO items VALUES (:id, :label)")
				.executeBatch(IntStream.range(4, 6).mapToObj(i -> Map.of("id", i, "label", "stream")).toList()));

		assertEquals(List.of("bound", "stream", "stream", "hash"),
				database.query("SELECT label FROM items WHERE label IS NOT NULL ORDER BY id").fetchList(String.class));
	}

	@Test
	void rowMappersAndStreamFunctionsAcceptNarrowerAndWiderTypes() {
		database.query("INSERT INTO items VALUES (:id, :label)").executeBatch(List.of(Map.of("id", 1, "label", "a"), Map.of("id", 2, "label", "b")));
		RowMapper<String> labels = row -> row.as(String.class);
		Function<Stream<? extends CharSequence>, Long> count = Stream::count;
		Function<Object, String> describe = value -> value == null ? "null" : "stream";

		List<CharSequence> all = database.query("SELECT label FROM items ORDER BY id").fetchList(labels);
		Optional<CharSequence> first = database.query("SELECT label FROM items WHERE id = 1").fetchObject(labels);
		List<CharSequence> executed = database.query("SELECT label FROM items ORDER BY id").executeForList(labels);
		Optional<CharSequence> executedFirst = database.query("SELECT label FROM items WHERE id = 2").executeForObject(labels);
		Long mappedCount = database.query("SELECT label FROM items").fetchStream(labels, count);
		Long widenedCount = database.query("SELECT label FROM items").fetchStream(labels, (Stream<CharSequence> stream) -> stream.count());
		Long typedCount = database.query("SELECT label FROM items").fetchStream(String.class, count);
		String described = database.query("SELECT label FROM items").fetchStream(String.class, describe);

		assertEquals(List.of("a", "b"), all);
		assertEquals(Optional.of("a"), first);
		assertEquals(List.of("a", "b"), executed);
		assertEquals(Optional.of("b"), executedFirst);
		assertEquals(2L, mappedCount);
		assertEquals(2L, widenedCount);
		assertEquals(2L, typedCount);
		assertEquals("stream", described);
	}

	@Test
	void transactionCallbacksAcceptConsumersOfSupertypes() {
		List<Object> seen = new ArrayList<>();
		Consumer<Object> record = seen::add;
		Consumer<Object> removed = value -> fail("removed operation ran");
		TransactionOptions options = TransactionOptions.withReadOnly(false).completionObserver(record).build();

		database.transaction(options, () -> {
			Transaction transaction = database.currentTransaction().orElseThrow();
			transaction.addPostTransactionOperation(record);
			transaction.addPostTransactionOperation(removed);
			assertTrue(transaction.removePostTransactionOperation(removed));
			// The getters keep their plain types, so 4.9 code that composes the consumers still compiles
			List<Consumer<TransactionResult>> operations = transaction.getPostTransactionOperations();
			assertEquals(List.of(record), operations);
			Consumer<TransactionResult> combined = operations.stream().reduce(result -> {}, Consumer::andThen);
			assertNotNull(combined);
		});

		assertEquals(2, seen.size(), seen::toString);
		assertTrue(seen.stream().anyMatch(TransactionResult.class::isInstance), seen::toString);
		assertTrue(seen.stream().anyMatch(TransactionCompletion.class::isInstance), seen::toString);
		Optional<Consumer<TransactionCompletion>> observer = options.getCompletionObserver();
		assertEquals(Optional.of(record), observer);
		Consumer<TransactionCompletion> extended = observer.map(existing -> existing.andThen(completion -> {})).orElseThrow();
		assertNotNull(extended);
	}

	@Test
	void transactionAndRawConnectionOperationsMayProduceASubtype() {
		ReturningTransactionalOperation<String> label = () -> Optional.of("label");
		RawConnectionOperation<Connection, String> product = connection -> Optional.of(connection.getMetaData().getDatabaseProductName());
		RawConnectionOperation<Connection, String> catalog = connection -> Optional.ofNullable(connection.getCatalog());
		RetryPolicy once = RetryPolicy.ofMaxAttempts(1, RetryPolicy.Backoff.fixed(Duration.ZERO), failure -> false);

		Optional<CharSequence> transaction = database.transaction(label);
		Optional<CharSequence> configured = database.transaction(TransactionOptions.DEFAULT, label);
		TransactionOutcome<CharSequence> outcome = database.transactionWithOutcome(label);
		TransactionOutcome<CharSequence> configuredOutcome = database.transactionWithOutcome(TransactionOptions.DEFAULT, label);
		TransactionRetryResult<CharSequence> retried = database.transactionWithRetry(once, label);
		TransactionRetryResult<CharSequence> configuredRetry = database.transactionWithRetry(once, TransactionOptions.DEFAULT, label);
		Optional<CharSequence> nested = database.transaction(() -> {
			Transaction current = database.currentTransaction().orElseThrow();
			Optional<CharSequence> savepoint = current.withSavepoint(label);
			Optional<CharSequence> participated = database.participate(current, label);
			return Optional.of(savepoint.orElseThrow() + "/" + participated.orElseThrow());
		});
		Optional<CharSequence> raw = database.useRawConnection(product);
		Optional<Object> typedRaw = database.useRawConnection(Connection.class, catalog);

		for (Optional<CharSequence> value : List.of(transaction, configured, outcome.getAttemptedValue(),
				configuredOutcome.getAttemptedValue(), retried.getValue(), configuredRetry.getValue()))
			assertEquals(Optional.of("label"), value);
		assertEquals(Optional.of("label/label"), nested);
		assertEquals(Optional.of("HSQL Database Engine"), raw);
		assertTrue(typedRaw.isPresent());
	}

	@Test
	void mapperAndBinderListsAcceptListsOfSubtypes() {
		List<? extends CustomColumnMapper> mappers = List.of();
		List<? extends CustomParameterBinder> binders = List.of();
		Database custom = Database.with(new JDBCDataSource(), DatabaseType.GENERIC)
				.resultSetMapper(ResultSetMapper.withCustomColumnMappers(mappers).customColumnMappers(mappers).build())
				.preparedStatementBinder(PreparedStatementBinder.withCustomParameterBinders(binders))
				.build();
		assertNotNull(custom);
	}

	@Test
	void statementContextBindsAListAsItsParametersRatherThanAsOneVarargsElement() {
		List<String> values = new ArrayList<>(List.of("a", "b"));
		StatementContext<Object> context = StatementContext.with(Statement.of("id", "SELECT ?, ?"), database)
				.parameters(values).build();
		values.set(0, "changed");
		assertEquals(List.of("a", "b"), context.getParameters(), "the context keeps a snapshot");
	}

	@Test
	void rowMapperLambdasAndMethodReferencesMayReturnASubtypesOptional() throws SQLException {
		database.query("INSERT INTO items VALUES (:id, :label)").executeBatch(List.of(Map.of("id", 1, "label", "a"), Map.of("id", 2, "label", "b")));
		String all = "SELECT label FROM items ORDER BY id";
		String one = "SELECT label FROM items WHERE id = 1";

		List<CharSequence> listed = database.query(all).fetchList(row -> row.as(String.class));
		Optional<CharSequence> fetched = database.query(one).fetchObject(row -> row.as(String.class));
		List<CharSequence> executed = database.query(all).executeForList(row -> row.as(String.class));
		Optional<CharSequence> executedOne = database.query(one).executeForObject(row -> row.as(String.class));
		Long streamed = database.query(all).fetchStream(row -> row.as(String.class), (Stream<CharSequence> labels) -> labels.count());
		List<CharSequence> referenced = database.query(all).fetchList(ApiVarianceTests::label);
		List<CharSequence> branched = database.query(all).fetchList(row -> {
			if ("b".equals(row.resultSet().getString(1))) return Optional.empty();
			return row.as(String.class);
		});
		var inferred = database.query(all).fetchList(row -> row.as(String.class));
		List<String> exact = inferred;

		assertEquals(List.of("a", "b"), listed);
		assertEquals(Optional.of("a"), fetched);
		assertEquals(List.of("a", "b"), executed);
		assertEquals(Optional.of("a"), executedOne);
		assertEquals(2L, streamed);
		assertEquals(List.of("a", "b"), referenced);
		assertEquals(Arrays.asList("a", null), branched);
		assertEquals(List.of("a", "b"), exact);

		// A mapper can still be called directly. Its result is an Optional<? extends T>.
		RowMapper<CharSequence> labels = row -> row.as(String.class);
		List<String> direct = database.query(all).fetchList(row -> labels.map(row).map(CharSequence::toString));
		assertEquals(List.of("a", "b"), direct);
	}

	@Test
	void transactionAndRawConnectionLambdasMayReturnASubtypesOptional() {
		RetryPolicy once = RetryPolicy.ofMaxAttempts(1, RetryPolicy.Backoff.fixed(Duration.ZERO), failure -> false);

		Optional<CharSequence> transaction = database.transaction(() -> found());
		Optional<CharSequence> referenced = database.transaction(ApiVarianceTests::found);
		Optional<CharSequence> configured = database.transaction(TransactionOptions.DEFAULT, () -> found());
		TransactionOutcome<CharSequence> outcome = database.transactionWithOutcome(() -> found());
		TransactionOutcome<CharSequence> configuredOutcome = database.transactionWithOutcome(TransactionOptions.DEFAULT, () -> found());
		TransactionRetryResult<CharSequence> retried = database.transactionWithRetry(once, () -> found());
		TransactionRetryResult<CharSequence> configuredRetry = database.transactionWithRetry(once, TransactionOptions.DEFAULT, () -> found());
		Optional<CharSequence> nested = database.transaction(() -> {
			Transaction current = database.currentTransaction().orElseThrow();
			Optional<CharSequence> savepoint = current.withSavepoint(() -> found());
			Optional<CharSequence> participated = database.participate(current, () -> found());
			return Optional.of(savepoint.orElseThrow() + "/" + participated.orElseThrow());
		});
		Optional<CharSequence> raw = database.useRawConnection(connection -> found());
		Optional<CharSequence> typedRaw = database.useRawConnection(Connection.class, connection -> found());
		Optional<CharSequence> driverRaw = database.useRawConnection(JDBCConnection.class, connection -> found());

		for (Optional<CharSequence> value : List.of(transaction, referenced, configured, outcome.getAttemptedValue(),
				configuredOutcome.getAttemptedValue(), retried.getValue(), configuredRetry.getValue(), raw, typedRaw, driverRaw))
			assertEquals(Optional.of("found"), value);
		assertEquals(Optional.of("found/found"), nested);
	}

	@Test
	void callbackImplementationsMayDeclareTheirOwnOptionalType() {
		database.query("INSERT INTO items VALUES (1, 'a')").execute();

		final class Labels implements RowMapper<CharSequence> {
			@Override
			public Optional<String> map(Row row) throws SQLException {
				return row.as(String.class);
			}
		}
		final class Found implements ReturningTransactionalOperation<CharSequence> {
			@Override
			public Optional<CharSequence> perform() {
				return Optional.of("found");
			}
		}
		final class Catalog implements RawConnectionOperation<Connection, CharSequence> {
			@Override
			public Optional<String> perform(Connection connection) {
				return found();
			}
		}

		assertEquals(List.of("a"), database.query("SELECT label FROM items").fetchList(new Labels()));
		assertEquals(Optional.of("found"), database.transaction(new Found()));
		assertEquals(Optional.of("found"), database.useRawConnection(new Catalog()));
	}

	@Test
	void everyCallbackStillTreatsANullOptionalAsEmpty() {
		RetryPolicy once = RetryPolicy.ofMaxAttempts(1, RetryPolicy.Backoff.fixed(Duration.ZERO), failure -> false);
		ReturningTransactionalOperation<String> none = () -> null;

		assertEquals(Optional.empty(), database.transaction(none));
		assertEquals(Optional.empty(), database.transactionWithOutcome(none).getAttemptedValue());
		assertEquals(Optional.empty(), database.transactionWithRetry(once, none).getValue());
		database.transaction(() -> {
			Transaction current = database.currentTransaction().orElseThrow();
			assertEquals(Optional.empty(), current.withSavepoint(none));
			assertEquals(Optional.empty(), database.participate(current, none));
		});
		assertEquals(Optional.empty(), database.useRawConnection(connection -> null));
		assertEquals(Optional.empty(), database.useRawConnection(Connection.class, connection -> null));
		assertEquals(Optional.empty(), database.useRawConnection(JDBCConnection.class, connection -> null));
	}

	@Test
	void collectionParametersAcceptCollectionsOfSubtypes() {
		List<Integer> numbers = List.of(1, 2);
		Set<String> names = new LinkedHashSet<>(List.of("b", "a"));
		Map<String, Integer> counts = new LinkedHashMap<>(Map.of("one", 1));

		assertEquals(numbers, Parameters.listOf(Number.class, numbers).getValue().orElseThrow());
		assertEquals(names, Parameters.setOf(CharSequence.class, names).getValue().orElseThrow());
		assertEquals(counts, Parameters.mapOf(CharSequence.class, Number.class, counts).getValue().orElseThrow());
	}

	private static Optional<String> label(Row row) throws SQLException {
		return row.as(String.class);
	}

	private static Optional<String> found() {
		return Optional.of("found");
	}
}
