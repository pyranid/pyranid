/*
 * Copyright 2026 Revetware LLC.
 * Licensed under the Apache License, Version 2.0.
 */
package com.pyranid;

import org.hsqldb.jdbc.JDBCDataSource;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.util.AbstractMap;
import java.util.AbstractSet;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedSet;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.atomic.AtomicReference;

import static java.util.Objects.requireNonNull;
import static org.junit.jupiter.api.Assertions.*;

/**
 * {@link Parameters#listOf}, {@link Parameters#setOf} and {@link Parameters#mapOf} copy their collection, so binders
 * receive an unmodifiable snapshot taken when the factory is called.
 */
class CollectionParameterSnapshotTests {
	@Test
	void listOfCopiesWithNullsAndOrderSoLaterChangesDoNotReachTheBinder() {
		List<Integer> numbers = new ArrayList<>(Arrays.asList(3, null, 1));
		TypedParameter parameter = Parameters.listOf(Number.class, numbers);
		numbers.set(0, 99);
		numbers.add(4);

		List<?> copy = (List<?>) parameter.getValue().orElseThrow();
		assertEquals(Arrays.asList(3, null, 1), copy);
		assertNotSame(numbers, copy);
		assertThrows(UnsupportedOperationException.class, () -> copy.remove(0));
		assertTypeArguments(parameter, List.class, Number.class);
	}

	@Test
	void setOfCopiesWithANullInIterationOrder() {
		Set<String> names = new LinkedHashSet<>(Arrays.asList("delta", null, "alpha", "charlie", "bravo"));
		TypedParameter parameter = Parameters.setOf(CharSequence.class, names);
		names.remove("alpha");
		names.add("echo");

		Set<?> copy = (Set<?>) parameter.getValue().orElseThrow();
		assertEquals(Arrays.asList("delta", null, "alpha", "charlie", "bravo"), new ArrayList<>(copy));
		assertNotSame(names, copy);
		assertThrows(UnsupportedOperationException.class, copy::clear);
		assertTypeArguments(parameter, Set.class, CharSequence.class);
	}

	@Test
	void setOfKeepsASortedSetsOrderButNotItsType() {
		SortedSet<String> names = new TreeSet<>(Comparator.reverseOrder());
		names.addAll(List.of("alpha", "charlie", "bravo"));

		Object copy = Parameters.setOf(String.class, names).getValue().orElseThrow();
		assertEquals(List.of("charlie", "bravo", "alpha"), new ArrayList<>((Set<?>) copy));
		assertFalse(copy instanceof SortedSet<?>);
	}

	@Test
	void mapOfCopiesWithNullKeysAndValuesInIterationOrder() {
		Map<String, Integer> counts = new LinkedHashMap<>();
		counts.put("zulu", 1);
		counts.put(null, 2);
		counts.put("alpha", null);
		counts.put("mike", 4);
		TypedParameter parameter = Parameters.mapOf(CharSequence.class, Number.class, counts);
		counts.put("zulu", 99);
		counts.remove("mike");

		Map<?, ?> copy = (Map<?, ?>) parameter.getValue().orElseThrow();
		assertEquals(Arrays.asList("zulu", null, "alpha", "mike"), new ArrayList<>(copy.keySet()));
		assertEquals(Arrays.asList(1, 2, null, 4), new ArrayList<>(copy.values()));
		assertNotSame(counts, copy);
		assertThrows(UnsupportedOperationException.class, () -> copy.remove("zulu"));
		assertTypeArguments(parameter, Map.class, CharSequence.class, Number.class);
	}

	@Test
	void setOfRefusesASetWhoseElementsAreEqualUnderEquals() {
		Set<String> identity = Collections.newSetFromMap(new IdentityHashMap<>());
		identity.add(new String("same"));
		identity.add(new String("same"));
		identity.add("other");

		IllegalArgumentException failure = assertThrows(IllegalArgumentException.class, () -> Parameters.setOf(String.class, identity));
		assertEquals(setRefusal(1, 3), failure.getMessage());
	}

	@Test
	void mapOfRefusesAMapWhoseKeysAreEqualUnderEquals() {
		Map<String, Integer> identity = new IdentityHashMap<>();
		identity.put(new String("same"), 1);
		identity.put(new String("same"), 2);

		IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
				() -> Parameters.mapOf(String.class, Integer.class, identity));
		assertEquals(mapRefusal(1, 2), failure.getMessage());

		// A duplicate key is refused whatever its value, null included.
		Map<String, @Nullable Integer> nullValues = new IdentityHashMap<>();
		nullValues.put(new String("same"), null);
		nullValues.put(new String("same"), null);
		assertThrows(IllegalArgumentException.class, () -> Parameters.mapOf(String.class, Integer.class, nullValues));
	}

	@Test
	void setOfAndMapOfCountWhatTheyCopyRatherThanWhatSizeReports() {
		// A concurrent collection under writes, or a cache view holding expired entries, can report another size.
		Set<String> overReported = new AbstractSet<>() {
			@Override public Iterator<String> iterator() { return List.of("a", "b").iterator(); }
			@Override public int size() { return 3; }
		};
		Set<String> underReported = new AbstractSet<>() {
			@Override public Iterator<String> iterator() { return List.of("a", "b", "c").iterator(); }
			@Override public int size() { return 1; }
		};
		Set<String> reportedEmpty = new AbstractSet<>() {
			@Override public Iterator<String> iterator() { return List.of("a", "b").iterator(); }
			@Override public int size() { return 0; }
		};
		Map<String, Integer> overReportedMap = new AbstractMap<>() {
			@Override public Set<Entry<String, Integer>> entrySet() { return Map.of("a", 1).entrySet(); }
			@Override public int size() { return 2; }
		};
		Map<String, Integer> underReportedMap = new AbstractMap<>() {
			@Override public Set<Entry<String, Integer>> entrySet() {
				return new AbstractSet<>() {
					@Override public Iterator<Entry<String, Integer>> iterator() { return List.of(Map.entry("a", 1), Map.entry("b", 2)).iterator(); }
					@Override public int size() { return 0; }
				};
			}
			@Override public int size() { return 0; }
		};

		assertEquals(List.of("a", "b"), new ArrayList<>((Set<?>) Parameters.setOf(String.class, overReported).getValue().orElseThrow()));
		assertEquals(List.of("a", "b", "c"), new ArrayList<>((Set<?>) Parameters.setOf(String.class, underReported).getValue().orElseThrow()));
		assertEquals(List.of("a", "b"), new ArrayList<>((Set<?>) Parameters.setOf(String.class, reportedEmpty).getValue().orElseThrow()));
		assertEquals(Map.of("a", 1), Parameters.mapOf(String.class, Integer.class, overReportedMap).getValue().orElseThrow());
		assertEquals(Map.of("a", 1, "b", 2), Parameters.mapOf(String.class, Integer.class, underReportedMap).getValue().orElseThrow());

		// The refusal reports the elements it iterated, not size().
		Set<String> duplicates = new AbstractSet<>() {
			@Override public Iterator<String> iterator() { return List.of(new String("a"), new String("a"), "b").iterator(); }
			@Override public int size() { return 5; }
		};
		Map<String, Integer> duplicateKeys = new AbstractMap<>() {
			@Override public Set<Entry<String, Integer>> entrySet() {
				return new AbstractSet<>() {
					@Override public Iterator<Entry<String, Integer>> iterator() {
						return List.of(Map.entry(new String("a"), 1), Map.entry(new String("a"), 2), Map.entry("b", 3)).iterator();
					}
					@Override public int size() { return 3; }
				};
			}
			@Override public int size() { return 5; }
		};
		assertEquals(setRefusal(1, 3), assertThrows(IllegalArgumentException.class, () -> Parameters.setOf(String.class, duplicates)).getMessage());
		assertEquals(mapRefusal(1, 3), assertThrows(IllegalArgumentException.class, () -> Parameters.mapOf(String.class, Integer.class, duplicateKeys)).getMessage());
	}

	@Test
	void setOfAndMapOfAcceptAConcurrentCollectionChangedDuringTheCopy() {
		// Hashing the last element removes another from the source during the call, as another thread could.
		ConcurrentSkipListSet<Object> names = new ConcurrentSkipListSet<>(Comparator.comparing(Object::toString));
		names.addAll(List.of("a", "m"));
		names.add(new Hook("z", () -> names.remove("a")));
		Set<?> copy = (Set<?>) Parameters.setOf(Object.class, names).getValue().orElseThrow();
		assertEquals(List.of("a", "m", "z"), copy.stream().map(Object::toString).toList());

		ConcurrentSkipListMap<Object, Integer> counts = new ConcurrentSkipListMap<>(Comparator.comparing(Object::toString));
		counts.put("a", 1);
		counts.put("m", 2);
		counts.put(new Hook("z", () -> counts.remove("a")), 3);
		Map<?, ?> mapCopy = (Map<?, ?>) Parameters.mapOf(Object.class, Integer.class, counts).getValue().orElseThrow();
		assertEquals(List.of("a", "m", "z"), mapCopy.keySet().stream().map(Object::toString).toList());
	}

	@Test
	void setOfAndMapOfDropNothingWhenTheyReadTheSameObjectTwice() {
		// A concurrent collection's iterator can return an element twice when another thread removes and re-adds it.
		String a = new String("a");
		Set<@Nullable String> repeats = new AbstractSet<>() {
			@Override public Iterator<@Nullable String> iterator() { return Arrays.asList(a, null, "b", a, null).iterator(); }
			@Override public int size() { return 5; }
		};
		Set<?> copy = (Set<?>) Parameters.setOf(String.class, repeats).getValue().orElseThrow();
		assertEquals(Arrays.asList("a", null, "b"), new ArrayList<>(copy));
		assertSame(a, copy.iterator().next());

		Map<?, ?> mapCopy = (Map<?, ?>) Parameters.mapOf(String.class, Integer.class,
				entries(Map.entry(a, 1000), Map.entry("b", 2), Map.entry(a, 1000))).getValue().orElseThrow();
		assertEquals(List.of(Map.entry("a", 1000), Map.entry("b", 2)), new ArrayList<>(mapCopy.entrySet()));
		assertSame(a, mapCopy.keySet().iterator().next());

		// The same key with a value that is not equal would drop that value.
		assertEquals(mapRefusal(1, 3), assertThrows(IllegalArgumentException.class, () -> Parameters.mapOf(String.class,
				Integer.class, entries(Map.entry(a, 1), Map.entry("b", 2), Map.entry(a, 3)))).getMessage());

		// An equal but different object is still a drop, after a repeat of the same object too.
		Set<String> mixed = new AbstractSet<>() {
			@Override public Iterator<String> iterator() { return List.of(a, a, new String("a")).iterator(); }
			@Override public int size() { return 3; }
		};
		assertEquals(setRefusal(1, 3), assertThrows(IllegalArgumentException.class, () -> Parameters.setOf(String.class, mixed)).getMessage());
	}

	@Test
	void mapOfReadsEachEntryWhileItIsIterated() {
		// Like commons-collections 3's Flat3Map, this map's iterator returns one entry object that each next() changes.
		List<Map.Entry<String, Integer>> entries = List.of(Map.entry("a", 1), Map.entry("b", 2), Map.entry("c", 3));
		Map<String, Integer> flyweight = new AbstractMap<>() {
			@Override public Set<Entry<String, Integer>> entrySet() {
				return new AbstractSet<>() {
					@Override public Iterator<Entry<String, Integer>> iterator() {
						Iterator<Map.Entry<String, Integer>> source = entries.iterator();
						return new Iterator<>() {
							private Map.@Nullable Entry<String, Integer> current;
							private final Entry<String, Integer> shared = new Entry<>() {
								@Override public String getKey() { return requireNonNull(current).getKey(); }
								@Override public Integer getValue() { return requireNonNull(current).getValue(); }
								@Override public Integer setValue(Integer value) { throw new UnsupportedOperationException(); }
							};
							@Override public boolean hasNext() { return source.hasNext(); }
							@Override public Entry<String, Integer> next() {
								current = source.next();
								return shared;
							}
						};
					}
					@Override public int size() { return entries.size(); }
				};
			}
		};

		Map<?, ?> copy = (Map<?, ?>) Parameters.mapOf(String.class, Integer.class, flyweight).getValue().orElseThrow();
		assertEquals(entries, new ArrayList<>(copy.entrySet()));
	}

	@Test
	void setOfAndMapOfCountEachDroppedObjectOnceInAnyOrder() {
		String a = new String("a");
		String equalToA = new String("a");
		String b = "b";
		assertEquals(setRefusal(1, 3), assertThrows(IllegalArgumentException.class,
				() -> Parameters.setOf(String.class, readsOf(a, equalToA, a))).getMessage());
		assertEquals(setRefusal(1, 4), assertThrows(IllegalArgumentException.class,
				() -> Parameters.setOf(String.class, readsOf(a, b, equalToA, b))).getMessage());
		assertEquals(setRefusal(1, 3), assertThrows(IllegalArgumentException.class,
				() -> Parameters.setOf(String.class, readsOf(a, equalToA, equalToA))).getMessage());
		assertEquals(mapRefusal(1, 4), assertThrows(IllegalArgumentException.class, () -> Parameters.mapOf(String.class,
				Integer.class, entries(Map.entry(a, 1), Map.entry(equalToA, 1), Map.entry(a, 1), Map.entry(a, 1)))).getMessage());
	}

	@Test
	void mapOfRefusesAnEqualButDifferentKeyWithoutComparingItsValues() {
		// Values are compared only for the same key object, so a lazy proxy as a value is not touched.
		Map<String, Object> identity = new IdentityHashMap<>();
		identity.put(new String("same"), new Untouchable());
		identity.put(new String("same"), new Untouchable());
		assertEquals(mapRefusal(1, 2), assertThrows(IllegalArgumentException.class,
				() -> Parameters.mapOf(String.class, Object.class, identity)).getMessage());
	}

	@Test
	void setOfAndMapOfHashEachElementOnce() {
		// A second hash could put a key whose hash changed in another bucket, so a duplicate would pass unseen.
		List<Counted> keys = List.of(new Counted("a"), new Counted("b"));
		Map<Counted, Integer> map = new IdentityHashMap<>();
		Set<Counted> set = Collections.newSetFromMap(new IdentityHashMap<>());
		for (Counted key : keys) {
			map.put(key, 1);
			set.add(key);
		}

		Parameters.mapOf(Counted.class, Integer.class, map);
		assertEquals(List.of(1, 1), keys.stream().map(key -> key.hashes).toList());
		Parameters.setOf(Counted.class, set);
		assertEquals(List.of(2, 2), keys.stream().map(key -> key.hashes).toList());
	}

	@Test
	void setOfAndMapOfCopyASynchronizedCollectionUnderItsLock() {
		// A synchronized wrapper must be iterated under its lock; another thread's writes otherwise break or truncate the copy.
		AtomicReference<Object> lock = new AtomicReference<>();
		List<Boolean> lockedWhileRead = new ArrayList<>();
		Set<String> names = Collections.synchronizedSet(new AbstractSet<>() {
			@Override public Iterator<String> iterator() {
				lockedWhileRead.add(Thread.holdsLock(lock.get()));
				return List.of("a", "b").iterator();
			}
			@Override public int size() { return 2; }
		});
		lock.set(names);
		assertEquals(List.of("a", "b"), new ArrayList<>((Set<?>) Parameters.setOf(String.class, names).getValue().orElseThrow()));

		Map<String, Integer> counts = Collections.synchronizedMap(new AbstractMap<>() {
			@Override public Set<Entry<String, Integer>> entrySet() {
				return new AbstractSet<>() {
					@Override public Iterator<Entry<String, Integer>> iterator() {
						lockedWhileRead.add(Thread.holdsLock(lock.get()));
						// A live entry, as HashMap and TreeMap return: its key and value must be read under the lock too
						return List.<Entry<String, Integer>>of(new AbstractMap.SimpleImmutableEntry<>("a", 1) {
							@Override public Integer getValue() {
								lockedWhileRead.add(Thread.holdsLock(lock.get()));
								return super.getValue();
							}
						}).iterator();
					}
					@Override public int size() { return 1; }
				};
			}
		});
		lock.set(counts);
		assertEquals(Map.of("a", 1), Parameters.mapOf(String.class, Integer.class, counts).getValue().orElseThrow());
		assertEquals(List.of(true, true, true), lockedWhileRead);
	}

	@Test
	void nullCollectionsStayTypedNulls() {
		assertTrue(Parameters.listOf(UUID.class, null).getValue().isEmpty());
		assertTrue(Parameters.setOf(UUID.class, null).getValue().isEmpty());
		assertTrue(Parameters.mapOf(String.class, UUID.class, null).getValue().isEmpty());
		assertTypeArguments(Parameters.setOf(UUID.class, null), Set.class, UUID.class);
		assertTypeArguments(Parameters.mapOf(String.class, UUID.class, null), Map.class, String.class, UUID.class);
	}

	@Test
	void theBinderReceivesTheSnapshot() {
		AtomicReference<Object> received = new AtomicReference<>();
		CustomParameterBinder binder = new CustomParameterBinder() {
			@NonNull
			@Override
			public BindingResult bind(@NonNull StatementContext<?> statementContext, @NonNull PreparedStatement preparedStatement,
																@NonNull Integer parameterIndex, @NonNull Object parameter) throws SQLException {
				received.set(parameter);
				preparedStatement.setString(parameterIndex, String.valueOf(parameter));
				return BindingResult.handled();
			}

			@NonNull
			@Override
			public BindingResult bindNull(@NonNull StatementContext<?> statementContext, @NonNull PreparedStatement preparedStatement,
																		@NonNull Integer parameterIndex, @NonNull TargetType targetType, @NonNull Integer sqlType) throws SQLException {
				received.set(targetType);
				preparedStatement.setNull(parameterIndex, Types.VARCHAR);
				return BindingResult.handled();
			}

			@NonNull
			@Override
			public Boolean appliesTo(@NonNull TargetType targetType) {
				return targetType.matchesParameterizedType(Set.class, CharSequence.class);
			}
		};
		JDBCDataSource dataSource = new JDBCDataSource();
		dataSource.setUrl("jdbc:hsqldb:mem:" + UUID.randomUUID());
		Database database = Database.with(dataSource, DatabaseType.GENERIC)
				.preparedStatementBinder(PreparedStatementBinder.withCustomParameterBinders(List.of(binder)))
				.build();
		database.query("CREATE TABLE t (v VARCHAR(64))").execute();

		Set<String> names = new LinkedHashSet<>(List.of("b", "a"));
		TypedParameter parameter = Parameters.setOf(CharSequence.class, names);
		names.add("c");
		database.query("INSERT INTO t VALUES (:v)").bind("v", parameter).execute();

		assertSame(parameter.getValue().orElseThrow(), received.get());
		assertEquals("[b, a]", database.query("SELECT v FROM t").fetchObject(String.class).orElseThrow());

		database.query("INSERT INTO t VALUES (:v)").bind("v", Parameters.setOf(CharSequence.class, null)).execute();
		assertInstanceOf(TargetType.class, received.get());
	}

	/** A set that returns exactly these reads, repeats included. */
	private static Set<String> readsOf(String... reads) {
		return new AbstractSet<>() {
			@Override public Iterator<String> iterator() { return List.of(reads).iterator(); }
			@Override public int size() { return reads.length; }
		};
	}

	/** A value whose equals must not be called. */
	private static final class Untouchable {
		@Override
		public boolean equals(Object other) {
			throw new IllegalStateException("equals called");
		}

		@Override
		public int hashCode() {
			throw new IllegalStateException("hashCode called");
		}
	}

	/** Counts its hashes. */
	private static final class Counted {
		private final String name;
		private int hashes;

		private Counted(String name) {
			this.name = name;
		}

		@Override
		public int hashCode() {
			++this.hashes;
			return this.name.hashCode();
		}

		@Override
		public boolean equals(Object other) {
			return other instanceof Counted counted && counted.name.equals(this.name);
		}
	}

	/** Runs its action once, the first time it is hashed. */
	private static final class Hook {
		private final String name;
		private @Nullable Runnable action;

		private Hook(String name, Runnable action) {
			this.name = name;
			this.action = action;
		}

		@Override
		public int hashCode() {
			Runnable pending = this.action;
			this.action = null;
			if (pending != null) pending.run();
			return this.name.hashCode();
		}

		@Override
		public boolean equals(Object other) {
			return other instanceof Hook hook && hook.name.equals(this.name);
		}

		@Override
		public String toString() {
			return this.name;
		}
	}

	/** A map whose entry set returns these entries, repeats included, as a concurrent map's iterator can. */
	@SafeVarargs
	private static Map<String, Integer> entries(Map.Entry<String, Integer>... entries) {
		return new AbstractMap<>() {
			@Override public Set<Entry<String, Integer>> entrySet() {
				return new AbstractSet<>() {
					@Override public Iterator<Entry<String, Integer>> iterator() { return List.of(entries).iterator(); }
					@Override public int size() { return entries.length; }
				};
			}
		};
	}

	private static String setRefusal(int dropped, int elements) {
		return "Parameters.setOf copies its set with equals and hashCode, which would drop " + dropped + " of the " + elements
				+ " elements it read: the set holds different objects that are equal under equals, or another thread changed it during the call";
	}

	private static String mapRefusal(int dropped, int entries) {
		return "Parameters.mapOf copies its map with equals and hashCode, which would drop " + dropped + " of the " + entries
				+ " entries it read: the map holds different keys that are equal under equals, returns a key twice with different values, "
				+ "or another thread changed it during the call";
	}

	private static void assertTypeArguments(TypedParameter parameter, Class<?> rawType, Type... arguments) {
		ParameterizedType type = assertInstanceOf(ParameterizedType.class, parameter.getExplicitType());
		assertEquals(rawType, type.getRawType());
		assertArrayEquals(arguments, type.getActualTypeArguments());
	}
}
