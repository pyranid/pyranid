/*
 * Copyright 2026 Revetware LLC.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may obtain a copy at https://www.apache.org/licenses/LICENSE-2.0
 */
package com.pyranid;

import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

import javax.annotation.concurrent.NotThreadSafe;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.lang.annotation.Annotation;
import java.lang.reflect.AnnotatedArrayType;
import java.lang.reflect.AnnotatedParameterizedType;
import java.lang.reflect.AnnotatedType;
import java.lang.reflect.AnnotatedWildcardType;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.nio.file.Path;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.spi.ToolProvider;

import static org.junit.jupiter.api.Assertions.*;

class QueryApiAnnotationTests {
	@Test
	void queryProjectionRetryAndArrayApisUseReferenceTypesForValues() {
		for (Class<?> api : List.of(Query.class, Row.class, RowMapper.class, TransactionRetryResult.class,
				Parameters.class, SqlArrayParameter.class)) {
			for (Method method : api.getDeclaredMethods()) {
				if (!Modifier.isPublic(method.getModifiers()) || method.isSynthetic()) continue;
				if (method.getReturnType() != void.class)
					assertFalse(method.getReturnType().isPrimitive(), method::toString);
				for (Class<?> parameter : method.getParameterTypes())
					assertFalse(parameter.isPrimitive(), method::toString);
			}
		}
	}

	@Test
	void rowDeclaresItsConfinementInThePublicClassFile() throws Exception {
		// JSR-305 concurrency annotations have CLASS retention.
		var output = new StringWriter();
		var writer = new PrintWriter(output);
		String location = Path.of(Row.class.getProtectionDomain().getCodeSource().getLocation().toURI()).toString();
		int exitCode = ToolProvider.findFirst("javap").orElseThrow()
				.run(writer, writer, "-v", "-classpath", location, Row.class.getName());
		assertEquals(0, exitCode, output::toString);
		assertTrue(output.toString().lines().map(String::strip).anyMatch(NotThreadSafe.class.getName()::equals),
				"Missing @NotThreadSafe on Row");
	}

	@Test
	void projectionsDistinguishPresentValuesFromNullableRowsAndStreamResults() throws Exception {
		for (Method method : List.of(RowMapper.class.getMethod("map", Row.class), Row.class.getMethod("as", Class.class),
				Query.class.getMethod("fetchObject", RowMapper.class), Query.class.getMethod("executeForObject", RowMapper.class))) {
			AnnotatedType result = method.getAnnotatedReturnType();
			assertMarked(result, NonNull.class);
			assertMarked(argument(result, 0), NonNull.class);
		}
		for (String terminal : List.of("fetchList", "executeForList")) {
			AnnotatedType result = Query.class.getMethod(terminal, RowMapper.class).getAnnotatedReturnType();
			assertMarked(result, NonNull.class);
			assertMarked(argument(result, 0), Nullable.class);
		}
		Method fetch = Query.class.getMethod("fetchStream", RowMapper.class, Function.class);
		AnnotatedType consumer = fetch.getAnnotatedParameterTypes()[1];
		AnnotatedType stream = argument(consumer, 0);
		assertMarked(consumer, NonNull.class);
		assertMarked(stream, NonNull.class);
		assertMarked(argument(stream, 0), Nullable.class);
		assertMarked(upperBound(argument(consumer, 1)), Nullable.class);
		assertMarked(fetch.getAnnotatedReturnType(), Nullable.class);
	}

	@Test
	void incrementalBatchesAcceptNullableBindingsAndDeliverNonNullCounts() throws Exception {
		Method batch = Query.class.getMethod("executeBatchIncrementally", Iterable.class, Consumer.class);
		AnnotatedType[] parameters = batch.getAnnotatedParameterTypes();
		AnnotatedType group = upperBound(argument(parameters[0], 0));
		assertMarked(group, NonNull.class);
		assertMarked(argument(group, 0), NonNull.class);
		assertMarked(upperBound(argument(group, 1)), Nullable.class);

		AnnotatedType counts = ((AnnotatedWildcardType) argument(parameters[1], 0)).getAnnotatedLowerBounds()[0];
		assertMarked(counts, NonNull.class);
		assertMarked(argument(counts, 0), NonNull.class);
	}

	@Test
	void sqlArraysDistinguishNullContainersFromNullElements() throws Exception {
		Method listFactory = Parameters.class.getMethod("sqlArrayOf", String.class, List.class);
		assertMarked(listFactory.getTypeParameters()[0].getAnnotatedBounds()[0], Nullable.class);
		assertMarked(listFactory.getAnnotatedParameterTypes()[1], Nullable.class);
		assertMarked(argument(listFactory.getAnnotatedReturnType(), 0), NonNull.class);

		Method factory = Parameters.class.getMethod("sqlArrayOf", String.class, Class.class, List.class);
		AnnotatedType elements = factory.getAnnotatedParameterTypes()[2];
		assertMarked(elements, Nullable.class);
		assertMarked(upperBound(argument(elements, 0)), Nullable.class);

		AnnotatedType arrayResult = SqlArrayParameter.class.getMethod("getElements").getAnnotatedReturnType();
		var array = (AnnotatedArrayType) argument(arrayResult, 0);
		assertMarked(array, NonNull.class);
		assertMarked(array.getAnnotatedGenericComponentType(), Nullable.class);

		AnnotatedType optional = SqlArrayParameter.class.getMethod("getElementList").getAnnotatedReturnType();
		assertMarked(optional, NonNull.class);
		AnnotatedType list = argument(optional, 0);
		assertMarked(list, NonNull.class);
		assertMarked(argument(list, 0), Nullable.class);
	}

	private static AnnotatedType argument(AnnotatedType type, int index) {
		return ((AnnotatedParameterizedType) type).getAnnotatedActualTypeArguments()[index];
	}

	private static AnnotatedType upperBound(AnnotatedType type) {
		return ((AnnotatedWildcardType) type).getAnnotatedUpperBounds()[0];
	}

	private static void assertMarked(AnnotatedType type, Class<? extends Annotation> marker) {
		assertTrue(type.isAnnotationPresent(marker), () -> "Missing @" + marker.getSimpleName() + " on " + type);
	}
}
