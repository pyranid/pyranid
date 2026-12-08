/*
 * Copyright 2026 Revetware LLC.
 * Licensed under the Apache License, Version 2.0.
 */
package com.pyranid;

import org.hsqldb.jdbc.JDBCDataSource;
import org.junit.jupiter.api.Test;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.StringReader;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;
import java.util.stream.Stream;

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
	void lazySourcesCompileWithoutTypedLocalsAndAreIteratedOnce() {
		// Each of the next three calls fails to compile against Iterable<? extends Map<String, ? extends Object>>.
		Query insert = database.query("INSERT INTO items (id, label) VALUES (:id, :label)").bind("id", 8).batchChunkSize(2);
		List<Integer> sizes = new ArrayList<>();

		// A stream allows one iterator() call, so a second read of the source would throw
		Stream<Map<String, Object>> rows = IntStream.range(0, 3).mapToObj(i -> Map.of("id", i, "label", "stream"));
		insert.executeBatchIncrementally(rows::iterator, counts -> sizes.add(counts.size()));

		Iterator<Map<String, Object>> iterator = List.<Map<String, Object>>of(Map.of("id", 3, "label", "lambda")).iterator();
		insert.executeBatchIncrementally(() -> iterator, counts -> sizes.add(counts.size()));

		BufferedReader reader = new BufferedReader(new StringReader("4\n5\n6\n"));
		insert.executeBatchIncrementally(reader.lines().map(line -> Map.of("id", Integer.parseInt(line), "label", "lines"))::iterator,
				counts -> sizes.add(counts.size()));

		// This one compiled against the wildcard signature too; Iterable<M> would reject it
		List<Map<String, Object>> objects = List.of(Map.of("id", 7, "label", "objects"));
		List<Map<String, String>> strings = List.of(Map.of("label", "strings"));
		for (boolean useObjects : new boolean[]{true, false})
			insert.executeBatchIncrementally(useObjects ? objects : strings, counts -> sizes.add(counts.size()));

		assertEquals(List.of(2, 1, 1, 2, 1, 1, 1), sizes);
		assertEquals(List.of("stream", "stream", "stream", "lambda", "lines", "lines", "lines", "objects", "strings"),
				database.query("SELECT label FROM items ORDER BY id").fetchList(String.class));
		assertThrows(IllegalStateException.class, rows::iterator);
	}

	@Test
	void sourceFailureEscapesAndRollsBackEarlierChunksInsideATransaction() {
		// Chunks of 2: group 1 fails before any chunk, group 3 at the start of the second chunk, group 4 in its middle
		for (int failAt : new int[]{1, 3, 4})
			for (boolean fromNext : new boolean[]{false, true}) {
				String context = "failAt=" + failAt + " fromNext=" + fromNext;
				RuntimeException expected = new UncheckedIOException(new IOException("bad input"));
				List<List<Long>> counts = new ArrayList<>();
				Iterable<Map<String, Integer>> rows = failingSource(expected, fromNext, failAt);
				RuntimeException failure = assertThrows(RuntimeException.class, () -> database.transaction(() ->
						database.query("INSERT INTO items (id) VALUES (:id)").batchChunkSize(2)
								.executeBatchIncrementally(rows, counts::add)), context);
				assertSame(expected, failure, context);
				assertEquals(failAt == 1 ? List.of() : List.of(List.of(1L, 1L)), counts, context);
				assertEquals(List.of(), database.query("SELECT id FROM items").fetchList(Integer.class), context);
			}
	}

	@Test
	void sourceFailureLeavesEarlierAutocommitChunks() {
		for (int failAt : new int[]{1, 3, 4})
			for (boolean fromNext : new boolean[]{false, true}) {
				String context = "failAt=" + failAt + " fromNext=" + fromNext;
				database.query("DELETE FROM items").execute();
				RuntimeException expected = new UncheckedIOException(new IOException("bad input"));
				List<List<Long>> counts = new ArrayList<>();
				Iterable<Map<String, Integer>> rows = failingSource(expected, fromNext, failAt);
				RuntimeException failure = assertThrows(RuntimeException.class, () -> database.query("INSERT INTO items (id) VALUES (:id)")
						.batchChunkSize(2).executeBatchIncrementally(rows, counts::add), context);
				assertSame(expected, failure, context);
				assertEquals(failAt == 1 ? List.of() : List.of(List.of(1L, 1L)), counts, context);
				assertEquals(failAt == 1 ? List.of() : List.of(1, 2),
						database.query("SELECT id FROM items ORDER BY id").fetchList(Integer.class), context);
			}
	}

	@Test
	void executionFailureInALaterChunkRollsBackEarlierChunksInsideATransaction() {
		database.query("INSERT INTO items (id) VALUES (3)").execute();
		List<List<Long>> counts = new ArrayList<>();
		Stream<Map<String, Object>> rows = IntStream.rangeClosed(1, 4).mapToObj(i -> Map.of("id", i));
		assertThrows(DatabaseException.class, () -> database.transaction(() ->
				database.query("INSERT INTO items (id) VALUES (:id)").batchChunkSize(2)
						.executeBatchIncrementally(rows::iterator, counts::add)));
		assertEquals(List.of(List.of(1L, 1L)), counts);
		assertEquals(List.of(3), database.query("SELECT id FROM items").fetchList(Integer.class));
	}

	/** Fails on group failAt: Stream::iterator throws from hasNext(), a hand-written iterator from next(). */
	private static Iterable<Map<String, Integer>> failingSource(RuntimeException failure, boolean fromNext, int failAt) {
		if (!fromNext)
			return Stream.of(1, 2, 3, 4).map(i -> {
				if (i == failAt) throw failure;
				return Map.of("id", i);
			})::iterator;
		return () -> new Iterator<>() {
			private int produced;

			@Override
			public boolean hasNext() {
				return produced < 4;
			}

			@Override
			public Map<String, Integer> next() {
				if (++produced == failAt) throw failure;
				return Map.of("id", produced);
			}
		};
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
