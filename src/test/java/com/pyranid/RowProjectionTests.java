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
import org.junit.jupiter.api.Test;

import java.lang.ref.Reference;
import java.lang.ref.WeakReference;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import static org.junit.jupiter.api.Assertions.*;

class RowProjectionTests {
	public record Value(int n) {}

	private static Database database(ResultSetMapper mapper) {
		JDBCDataSource source = new JDBCDataSource();
		source.setUrl("jdbc:hsqldb:mem:projection");
		source.setUser("SA");
		return Database.with(source, DatabaseType.GENERIC).timeZone(ZoneOffset.UTC).resultSetMapper(mapper).build();
	}

	@Test
	void projectsGenericResultsAndPreservesPhysicalRowsAcrossTerminals() {
		Database db = database(null);
		String sql = "SELECT n FROM (VALUES (1), (2)) AS t(n) ORDER BY n";
		List<Map.Entry<String, Integer>> pairs = db.query(sql)
				.fetchList(row -> row.as(Value.class).map(value -> Map.entry("id", value.n())));
		assertEquals(List.of(Map.entry("id", 1), Map.entry("id", 2)), pairs);
		RowMapper<Integer> nullable = row -> row.resultSet().getInt(1) == 1 ? Optional.empty() : row.as(Integer.class);
		assertEquals(Arrays.asList(null, 2), db.query(sql).executeForList(nullable));
		assertEquals(Arrays.asList(null, 2), db.query(sql).fetchStream(nullable, stream -> stream.toList()));
		assertEquals(Optional.of(2), db.query("VALUES (2)").executeForObject(nullable));
		assertEquals(Optional.empty(), db.query("VALUES (1)").fetchObject(nullable));
		assertEquals(Optional.empty(), db.query("SELECT n FROM (VALUES (1)) AS t(n) WHERE n=0")
				.fetchObject(row -> { throw new AssertionError("no physical row"); }));
		assertThrows(DatabaseException.class, () -> db.query(sql).fetchObject(row -> Optional.empty()));
		DatabaseException invalid = assertThrows(DatabaseException.class,
				() -> db.query("VALUES (1)").id("plain-projection").fetchObject(row -> null));
		assertTrue(invalid.getMessage().contains("RowMapper.map returned a null Optional"));
		assertTrue(invalid.getMessage().contains("statementId=plain-projection, sql=VALUES (1)"));
	}

	@Test
	void delegatesWithConfiguredMapperAndReusesTypedContext() {
		List<StatementContext<?>> contexts = new ArrayList<>();
		ResultSetMapper custom = new ResultSetMapper() {
			@Override
			public <T> Optional<T> map(StatementContext<T> context, ResultSet resultSet, Class<T> type, InstanceProvider provider) throws SQLException {
				assertEquals(Optional.of(String.class), context.getResultSetRowType());
				assertEquals(List.of(1), context.getParameters());
				assertEquals(List.of("minimum"), context.getParameterNames());
				assertEquals(ZoneOffset.UTC, context.getTimeZone());
				contexts.add(context);
				return Optional.of(type.cast("number " + resultSet.getInt(1)));
			}
		};
		String sql = "SELECT n FROM (VALUES (1), (2)) AS t(n) WHERE n >= :minimum ORDER BY n";
		for (boolean override : new boolean[]{false, true}) {
			contexts.clear();
			Query query = database(override ? null : custom).query(sql).bind("minimum", 1);
			if (override) query.resultSetMapper(custom);
			assertEquals(List.of("number 1", "number 2"), query.fetchList(row -> {
				assertTrue(row.statementContext().getResultSetRowType().isEmpty());
				return row.as(String.class);
			}));
			assertSame(contexts.get(0), contexts.get(1));
		}
	}

	@Test
	void manualProjectionMaySkipColumnsAndDelegationEnforcesStrictMapping() {
		Database db = database(ResultSetMapper.withPlanCachingEnabled(true).failOnUnmappedColumns(true).build());
		String sql = "SELECT n, n AS extra FROM (VALUES (1)) AS t(n)";
		assertEquals(Optional.of(1), db.query(sql).fetchObject(row -> Optional.of(row.resultSet().getInt(1))));
		assertThrows(DatabaseException.class, () -> db.query(sql).fetchObject(row -> row.as(Value.class)));
	}

	@Test
	void appliesLobLimitsToDelegatedReadsAndClosesTheCallbackScope() {
		String sql = "SELECT CAST(X'010203' AS BLOB) FROM (VALUES (0))";
		Database db = database(null);
		assertArrayEquals(new byte[]{1, 2, 3}, db.query(sql).fetchObject(row -> row.as(byte[].class)).orElseThrow());
		ResultSetMapper bounded = ResultSetMapper.withPlanCachingEnabled(true).maxLobBytes(2L).build();
		AtomicReference<Row> saved = new AtomicReference<>();
		assertThrows(DatabaseException.class, () -> db.query(sql).resultSetMapper(bounded).fetchObject(row -> {
			saved.set(row);
			return row.as(byte[].class);
		}));
		assertThrows(IllegalStateException.class, () -> saved.get().resultSet());
	}

	private record Retained(Row row, StatementContext<?> context, WeakReference<?> owner, WeakReference<?> cursor) {}

	private Retained runProjection(boolean fail) {
		Object owner = new Object();
		AtomicReference<Retained> retained = new AtomicReference<>();
		RowMapper<String> mapper = row -> {
			retained.set(new Retained(row, row.statementContext(), new WeakReference<>(owner), new WeakReference<>(row.resultSet())));
			row.as(Integer.class);
			if (fail) throw new SQLException("failure after delegation");
			return Optional.of(owner.toString());
		};
		Query query = database(null).query("VALUES (1)");
		if (fail) assertThrows(DatabaseException.class, () -> query.fetchObject(mapper));
		else query.fetchObject(mapper);
		return retained.get();
	}

	@Test
	void retainedRowsAndDiagnosticContextsReleaseTheCallbackOwnerAndCursor() throws Exception {
		for (boolean fail : new boolean[]{false, true}) {
			Retained retained = runProjection(fail);
			for (int i = 0; i < 100 && (retained.owner().get() != null || retained.cursor().get() != null); i++) {
				System.gc();
				Thread.sleep(10);
			}
			assertNull(retained.owner().get());
			assertNull(retained.cursor().get());
			Reference.reachabilityFence(retained);
		}
	}

	@Test
	void mapperExceptionsShareStatementDiagnosticsAcrossAllTerminals() {
		Query query = database(null).query("VALUES (CAST(:input AS VARCHAR(80)))")
				.id("projection-check").bind("input", Parameters.secure("private-input"));
		List<Consumer<RowMapper<String>>> terminals = List.of(
				query::fetchObject, query::fetchList, query::executeForObject, query::executeForList,
				mapper -> query.fetchStream(mapper, stream -> stream.toList()));
		for (Consumer<RowMapper<String>> terminal : terminals) {
			DatabaseException missing = assertThrows(DatabaseException.class, () -> terminal.accept(row -> null));
			assertTrue(missing.getMessage().contains("RowMapper.map returned a null Optional"));
			assertTrue(missing.getMessage().contains("statementId=projection-check, sql="));
			assertFalse(missing.getMessage().contains("private-input"));
			assertInstanceOf(NullPointerException.class, missing.getCause());

			var original = new IllegalArgumentException("invalid private-input");
			DatabaseException failure = assertThrows(DatabaseException.class,
					() -> terminal.accept(row -> { throw original; }));
			assertSame(original, failure.getCause());
			assertTrue(failure.getMessage().contains("statementId=projection-check"));
			assertFalse(failure.getMessage().contains("private-input"));
			assertSame(failure, assertThrows(DatabaseException.class,
					() -> terminal.accept(row -> { throw failure; })));

			var error = new AssertionError("mapping error");
			assertSame(error, assertThrows(AssertionError.class, () -> terminal.accept(row -> { throw error; })));
		}
	}

	@Test
	void streamConsumerAndClassBasedMapperKeepTheirRuntimeExceptionIdentity() {
		var failure = new IllegalStateException("callback failure");
		assertSame(failure, assertThrows(IllegalStateException.class, () -> database(null).query("VALUES (1)")
				.fetchStream(row -> row.as(Integer.class), stream -> {
					stream.toList();
					throw failure;
				})));
		ResultSetMapper mapper = new ResultSetMapper() {
			@Override
			public <T> Optional<T> map(StatementContext<T> context, ResultSet rows, Class<T> type, InstanceProvider provider) {
				throw failure;
			}
		};
		assertSame(failure, assertThrows(IllegalStateException.class, () -> database(mapper).query("VALUES (1)")
				.fetchStream(Integer.class, stream -> stream.toList())));
	}

	@Test
	void invalidatesRowsOnSuccessFailureAndOffThreadUse() {
		AtomicReference<Row> saved = new AtomicReference<>();
		Database db = database(null);
		assertEquals(Optional.of(1), db.query("VALUES (1)").fetchObject(row -> {
			saved.set(row);
			CompletableFuture.runAsync(() -> assertThrows(IllegalStateException.class, row::resultSet)).join();
			return row.as(Integer.class);
		}));
		assertThrows(IllegalStateException.class, () -> saved.get().statementContext());
		AssertionError failure = new AssertionError("stop mapping");
		assertSame(failure, assertThrows(AssertionError.class, () -> db.query("VALUES (1)").fetchList(row -> {
			saved.set(row);
			throw failure;
		})));
		assertThrows(IllegalStateException.class, () -> saved.get().as(Integer.class));
		for (boolean stream : new boolean[]{true, false}) {
			RowMapper<Integer> failing = row -> { throw new SQLException("read failed", "22000"); };
			DatabaseException error = assertThrows(DatabaseException.class, () -> {
				if (stream) db.query("VALUES (1)").fetchStream(failing, values -> values.toList());
				else db.query("VALUES (1)").fetchObject(failing);
			});
			assertEquals(Optional.of("22000"), error.getSqlState());
		}
	}
}
