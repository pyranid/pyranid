/*
 * Copyright 2026 Revetware LLC.
 * Licensed under the Apache License, Version 2.0.
 */
package com.pyranid;

import org.hsqldb.jdbc.JDBCDataSource;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;

class IncrementalBatchTests {
	private final Database database;

	IncrementalBatchTests() {
		JDBCDataSource source = new JDBCDataSource();
		source.setUrl("jdbc:hsqldb:mem:" + UUID.randomUUID());
		database = Database.with(source, DatabaseType.GENERIC).build();
		database.query("CREATE TABLE items (id INTEGER PRIMARY KEY, label VARCHAR(16))").execute();
	}

	@Test
	void producerCanReuseAMapAndWaitForEachConsumer() {
		Map<String, Object> reusable = new HashMap<>();
		List<List<Long>> delivered = new ArrayList<>();
		AtomicInteger produced = new AtomicInteger();
		Iterable<Map<String, Object>> rows = () -> IntStream.range(0, 5).mapToObj(i -> {
			assertEquals(i / 2, delivered.size());
			reusable.put("id", i);
			produced.incrementAndGet();
			return reusable;
		}).iterator();
		database.query("INSERT INTO items VALUES (:id, :label)").bind("label", "shared")
				.batchChunkSize(2).executeBatchIncrementally(rows, counts -> {
					delivered.add(counts);
					assertThrows(UnsupportedOperationException.class, () -> counts.add(99L));
					assertEquals(produced.get(), database.query("SELECT COUNT(*) FROM items").fetchObject(Integer.class).orElseThrow());
				});
		assertEquals(List.of(List.of(1L, 1L), List.of(1L, 1L), List.of(1L)), delivered);
		assertEquals(List.of(0, 1, 2, 3, 4),
				database.query("SELECT id FROM items WHERE label='shared' ORDER BY id").fetchList(Integer.class));
	}

	@Test
	void defaultChunksBoundInputAndEmptySourceDoesNotExecute() {
		Query insert = database.query("INSERT INTO items (id) VALUES (:id)");
		Iterable<Map<String, Integer>> rows = () -> IntStream.range(0, 501).mapToObj(i -> Map.of("id", i)).iterator();
		List<Integer> sizes = new ArrayList<>();
		insert.executeBatchIncrementally(rows, counts -> sizes.add(counts.size()));
		assertEquals(List.of(500, 1), sizes);
		insert.customize((ctx, statement) -> fail("unexpected preparation"))
				.executeBatchIncrementally(List.of(), counts -> fail("unexpected chunk"));
	}

	@Test
	void laterInvalidInputLeavesEarlierAutocommitChunkAndSkipsLaterGroups() {
		var rows = List.of(Map.of("id", 1), Map.of("unknown", 2), Map.of("id", 3));
		List<List<Long>> counts = new ArrayList<>();
		assertThrows(IllegalArgumentException.class, () -> database.query("INSERT INTO items (id) VALUES (:id)")
				.batchChunkSize(1).executeBatchIncrementally(rows, counts::add));
		assertEquals(List.of(List.of(1L)), counts);
		assertEquals(List.of(1), database.query("SELECT id FROM items").fetchList(Integer.class));
	}

	@Test
	void consumerFailureRollsBackEarlierChunksInsideATransaction() {
		var rows = List.of(Map.of("id", 1), Map.of("id", 2), Map.of("id", 3));
		RuntimeException expected = new IllegalStateException("consumer failed");
		AtomicInteger deliveries = new AtomicInteger();
		RuntimeException failure = assertThrows(RuntimeException.class, () -> database.transaction(() -> {
			database.query("INSERT INTO items (id) VALUES (:id)").batchChunkSize(1)
					.executeBatchIncrementally(rows, counts -> {
						if (deliveries.incrementAndGet() == 2) throw expected;
					});
		}));
		assertSame(expected, failure);
		assertEquals(2, deliveries.get());
		assertTrue(database.query("SELECT id FROM items").fetchList(Integer.class).isEmpty());
	}
}
