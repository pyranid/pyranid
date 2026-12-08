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
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.TypeVariable;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.spi.ToolProvider;
import java.util.stream.Stream;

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
		for (Method method : List.of(Row.class.getMethod("as", Class.class),
				Query.class.getMethod("fetchObject", RowMapper.class), Query.class.getMethod("executeForObject", RowMapper.class))) {
			AnnotatedType result = method.getAnnotatedReturnType();
			assertMarked(result, NonNull.class);
			assertMarked(argument(result, 0), NonNull.class);
		}
		// A mapper returns Optional<? extends @NonNull T>, so a lambda may return a subtype's optional.
		AnnotatedType mapped = RowMapper.class.getMethod("map", Row.class).getAnnotatedReturnType();
		assertMarked(mapped, NonNull.class);
		assertMarked(upperBound(argument(mapped, 0)), NonNull.class);
		assertEquals(RowMapper.class.getTypeParameters()[0], upperBound(argument(mapped, 0)).getType());
		for (String terminal : List.of("fetchList", "executeForList")) {
			AnnotatedType result = Query.class.getMethod(terminal, RowMapper.class).getAnnotatedReturnType();
			assertMarked(result, NonNull.class);
			assertMarked(argument(result, 0), Nullable.class);
		}
		Method fetch = Query.class.getMethod("fetchStream", RowMapper.class, Function.class);
		AnnotatedType consumer = fetch.getAnnotatedParameterTypes()[1];
		AnnotatedType stream = lowerBound(argument(consumer, 0));
		assertMarked(consumer, NonNull.class);
		assertMarked(stream, NonNull.class);
		assertMarked(argument(stream, 0), Nullable.class);
		assertMarked(upperBound(argument(consumer, 1)), Nullable.class);
		assertMarked(fetch.getAnnotatedReturnType(), Nullable.class);
	}

	@Test
	void valueAcceptingParametersAreCovariantAndCallbacksContravariant() throws Exception {
		// Each wildcard lets a natural argument compile; ApiVarianceTests passes those arguments.
		for (String terminal : List.of("fetchObject", "fetchList", "executeForObject", "executeForList")) {
			Method method = Query.class.getMethod(terminal, RowMapper.class);
			assertEquals(method.getTypeParameters()[0], upperBound(argument(method.getAnnotatedParameterTypes()[0], 0)).getType(), terminal);
		}
		Method mapped = Query.class.getMethod("fetchStream", RowMapper.class, Function.class);
		assertEquals(mapped.getTypeParameters()[0], upperBound(argument(mapped.getAnnotatedParameterTypes()[0], 0)).getType());
		Method typed = Query.class.getMethod("fetchStream", Class.class, Function.class);
		AnnotatedType typedFunction = typed.getAnnotatedParameterTypes()[1];
		assertEquals(Stream.class, ((ParameterizedType) lowerBound(argument(typedFunction, 0)).getType()).getRawType());
		assertEquals(typed.getTypeParameters()[1], upperBound(argument(typedFunction, 1)).getType());

		AnnotatedType bindings = Query.class.getMethod("bindAll", Map.class).getAnnotatedParameterTypes()[0];
		assertMarked(bindings, NonNull.class);
		assertMarked(argument(bindings, 0), NonNull.class);
		assertMarked(upperBound(argument(bindings, 1)), Nullable.class);

		AnnotatedType groups = Query.class.getMethod("executeBatch", List.class).getAnnotatedParameterTypes()[0];
		AnnotatedType group = upperBound(argument(groups, 0));
		assertMarked(groups, NonNull.class);
		assertMarked(group, NonNull.class);
		assertMarked(argument(group, 0), NonNull.class);
		assertMarked(upperBound(argument(group, 1)), Nullable.class);

		assertEquals(TransactionCompletion.class, lowerBound(argument(TransactionOptions.Builder.class
				.getMethod("completionObserver", Consumer.class).getAnnotatedParameterTypes()[0], 0)).getType());
		for (String operation : List.of("addPostTransactionOperation", "removePostTransactionOperation"))
			assertEquals(TransactionResult.class, lowerBound(argument(Transaction.class
					.getMethod(operation, Consumer.class).getAnnotatedParameterTypes()[0], 0)).getType(), operation);
		assertEquals(CustomColumnMapper.class, upperBound(argument(ResultSetMapper.Builder.class
				.getMethod("customColumnMappers", List.class).getAnnotatedParameterTypes()[0], 0)).getType());
		assertEquals(CustomColumnMapper.class, upperBound(argument(ResultSetMapper.class
				.getMethod("withCustomColumnMappers", List.class).getAnnotatedParameterTypes()[0], 0)).getType());
		assertEquals(CustomParameterBinder.class, upperBound(argument(PreparedStatementBinder.class
				.getMethod("withCustomParameterBinders", List.class).getAnnotatedParameterTypes()[0], 0)).getType());
		assertEquals(Object.class, upperBound(argument(StatementContext.Builder.class
				.getMethod("parameters", List.class).getAnnotatedParameterTypes()[0], 0)).getType());

		// Operations that produce the result may produce a subtype
		List<Method> producers = List.of(
				Database.class.getMethod("transaction", ReturningTransactionalOperation.class),
				Database.class.getMethod("transaction", TransactionOptions.class, ReturningTransactionalOperation.class),
				Database.class.getMethod("transactionWithOutcome", ReturningTransactionalOperation.class),
				Database.class.getMethod("transactionWithOutcome", TransactionOptions.class, ReturningTransactionalOperation.class),
				Database.class.getMethod("transactionWithRetry", RetryPolicy.class, ReturningTransactionalOperation.class),
				Database.class.getMethod("transactionWithRetry", RetryPolicy.class, TransactionOptions.class, ReturningTransactionalOperation.class),
				Database.class.getMethod("participate", Transaction.class, ReturningTransactionalOperation.class),
				Transaction.class.getMethod("withSavepoint", ReturningTransactionalOperation.class));
		for (Method producer : producers) {
			AnnotatedType[] parameters = producer.getAnnotatedParameterTypes();
			assertEquals(producer.getTypeParameters()[0], upperBound(argument(parameters[parameters.length - 1], 0)).getType(), producer::toString);
		}
		Method raw = Database.class.getMethod("useRawConnection", RawConnectionOperation.class);
		assertEquals(raw.getTypeParameters()[0], upperBound(argument(raw.getAnnotatedParameterTypes()[0], 1)).getType());
		Method typedRaw = Database.class.getMethod("useRawConnection", Class.class, RawConnectionOperation.class);
		AnnotatedType typedOperation = typedRaw.getAnnotatedParameterTypes()[1];
		assertEquals(typedRaw.getTypeParameters()[0], lowerBound(argument(typedOperation, 0)).getType());
		assertEquals(typedRaw.getTypeParameters()[1], upperBound(argument(typedOperation, 1)).getType());

		// The context builder keeps its row type through the chain instead of returning raw types
		TypeVariable<?> rowType = StatementContext.Builder.class.getTypeParameters()[0];
		for (Method link : List.of(StatementContext.Builder.class.getMethod("parameters", List.class),
				StatementContext.Builder.class.getMethod("parameters", Object[].class),
				StatementContext.Builder.class.getMethod("parameterNames", List.class),
				StatementContext.Builder.class.getMethod("resultSetRowType", Class.class),
				StatementContext.Builder.class.getMethod("build"))) {
			ParameterizedType returned = assertInstanceOf(ParameterizedType.class, link.getGenericReturnType(), link::toString);
			assertEquals(rowType, returned.getActualTypeArguments()[0], link::toString);
		}

		// Getters return plain types (no wildcards), so callers can compose what they get back
		AnnotatedType observer = argument(TransactionOptions.class.getMethod("getCompletionObserver").getAnnotatedReturnType(), 0);
		assertEquals(TransactionCompletion.class, argument(observer, 0).getType());
		assertMarked(argument(observer, 0), NonNull.class);
		AnnotatedType operation = argument(Transaction.class.getMethod("getPostTransactionOperations").getAnnotatedReturnType(), 0);
		assertMarked(operation, NonNull.class);
		assertEquals(TransactionResult.class, argument(operation, 0).getType());
	}

	@Test
	void incrementalBatchesAcceptNullableBindingsAndDeliverNonNullCounts() throws Exception {
		Method batch = Query.class.getMethod("executeBatchIncrementally", Iterable.class, Consumer.class);
		TypeVariable<Method> groupType = batch.getTypeParameters()[0];
		AnnotatedType group = groupType.getAnnotatedBounds()[0];
		assertMarked(group, NonNull.class);
		assertMarked(argument(group, 0), NonNull.class);
		assertMarked(upperBound(argument(group, 1)), Nullable.class);

		AnnotatedType[] parameters = batch.getAnnotatedParameterTypes();
		assertMarked(parameters[0], NonNull.class);
		// Iterable<? extends M>, not Iterable<? extends Map<...>>, so that stream::iterator compiles
		assertEquals(groupType, upperBound(argument(parameters[0], 0)).getType());
		assertMarked(upperBound(argument(parameters[0], 0)), NonNull.class);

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

	private static AnnotatedType lowerBound(AnnotatedType type) {
		return ((AnnotatedWildcardType) type).getAnnotatedLowerBounds()[0];
	}

	private static void assertMarked(AnnotatedType type, Class<? extends Annotation> marker) {
		assertTrue(type.isAnnotationPresent(marker), () -> "Missing @" + marker.getSimpleName() + " on " + type);
	}
}
