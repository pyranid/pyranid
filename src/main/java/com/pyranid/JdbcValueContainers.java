/*
 * Copyright 2026 Revetware LLC.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at https://www.apache.org/licenses/LICENSE-2.0
 */

package com.pyranid;

import org.jspecify.annotations.Nullable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;

/** Transform JDBC values inside SQL ARRAY, STRUCT and driver-provided Java containers without changing plain data. */
final class JdbcValueContainers {
	private JdbcValueContainers() {}

	static boolean isContainer(Object value) {
		return value instanceof Object[] || value instanceof Map<?, ?> || value instanceof Collection<?>;
	}

	static Object transform(Object container, Function<Object, @Nullable Object> transformLeaf) {
		var leaves = new IdentityHashMap<Object, Object>();
		inspect(container, new IdentityHashMap<>(), leaves, transformLeaf);
		if (leaves.isEmpty()) return container;
		return copy(container, leaves);
	}

	private static void inspect(@Nullable Object value, IdentityHashMap<Object, Boolean> visited,
			IdentityHashMap<Object, Object> leaves, Function<Object, @Nullable Object> transformLeaf) {
		if (value == null || visited.put(value, true) != null) return;
		Object replacement = transformLeaf.apply(value);
		if (replacement != value) {
			leaves.put(value, replacement);
			return;
		}
		if (value instanceof Object[] array) {
			for (Object item : array) inspect(item, visited, leaves, transformLeaf);
		} else if (value instanceof Map<?, ?> map) {
			map.forEach((key, item) -> {
				inspect(key, visited, leaves, transformLeaf);
				inspect(item, visited, leaves, transformLeaf);
			});
		} else if (value instanceof Collection<?> collection) {
			for (Object item : collection) inspect(item, visited, leaves, transformLeaf);
		}
	}

	private static @Nullable Object copy(@Nullable Object value, IdentityHashMap<Object, Object> replacements) {
		if (value == null) return null;
		if (replacements.containsKey(value)) return replacements.get(value);
		if (value instanceof Object[] array) {
			Class<?> component = arrayComponent(array, replacements, new IdentityHashMap<>());
			Object[] result = (Object[]) java.lang.reflect.Array.newInstance(component, array.length);
			replacements.put(value, result);
			for (int index = 0; index < array.length; index++) result[index] = copy(array[index], replacements);
			return result;
		}
		if (value instanceof Map<?, ?> map) {
			Map<Object, Object> result = new LinkedHashMap<>();
			replacements.put(value, result);
			map.forEach((key, item) -> result.put(copy(key, replacements), copy(item, replacements)));
			if (result.size() != map.size())
				throw new DatabaseException("JDBC map contains keys that become equal after conversion");
			return result;
		}
		if (value instanceof Collection<?> collection) {
			Collection<Object> result = value instanceof Set<?> ? new LinkedHashSet<>() : new ArrayList<>(collection.size());
			replacements.put(value, result);
			for (Object item : collection)
				if (!result.add(copy(item, replacements)))
					throw new DatabaseException("JDBC set contains elements that become equal after conversion");
			return result;
		}
		return value;
	}

	/** Keep compatible component types, including multi-dimensional JDBC interface arrays. */
	private static Class<?> arrayComponent(Object[] array, IdentityHashMap<Object, Object> replacements,
			IdentityHashMap<Object[], Boolean> path) {
		Class<?> component = array.getClass().getComponentType();
		if (component == Object.class || path.put(array, true) != null) return Object.class;
		try {
			for (Object item : array) {
				if (item == null) continue;
				Object replacement = replacements.get(item);
				Class<?> type;
				if (replacement != null) type = replacement.getClass();
				else if (item instanceof Object[] nested) type = arrayComponent(nested, replacements, path).arrayType();
				else if (item instanceof Map<?, ?>) type = LinkedHashMap.class;
				else if (item instanceof Set<?>) type = LinkedHashSet.class;
				else if (item instanceof Collection<?>) type = ArrayList.class;
				else type = item.getClass();
				if (!component.isAssignableFrom(type)) return Object.class;
			}
			return component;
		} finally {
			path.remove(array);
		}
	}
}
