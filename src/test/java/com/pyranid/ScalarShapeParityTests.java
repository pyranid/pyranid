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

import java.math.BigInteger;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class ScalarShapeParityTests {
	public record Day(LocalDate v) {}
	public record Time(LocalTime v) {}
	public record Moment(LocalDateTime v) {}
	public record Point(Instant v) {}
	public record OffsetMoment(OffsetDateTime v) {}
	public record Id(Long v) {}
	public record BigId(BigInteger v) {}

	private static Database database() {
		JDBCDataSource source = new JDBCDataSource();
		source.setUrl("jdbc:hsqldb:mem:shape");
		source.setUser("SA");
		return Database.with(source, DatabaseType.GENERIC).timeZone(ZoneOffset.UTC).build();
	}

	@Test
	void rejectsInvalidTextAndUsesConfiguredZoneForOffsetText() {
		Database db = database();
		String text = "SELECT CAST(:v AS VARCHAR(64)) AS v FROM (VALUES (0))";
		for (Class<?> type : List.of(LocalDate.class, Day.class))
			assertThrows(DatabaseException.class, () -> db.query(text).bind("v", "2025-02-29").fetchObject(type));
		for (Class<?> type : List.of(LocalTime.class, Time.class))
			assertThrows(DatabaseException.class, () -> db.query(text).bind("v", "24:30:00").fetchObject(type));
		for (Class<?> type : List.of(LocalDateTime.class, Moment.class, Instant.class, Point.class))
			assertThrows(DatabaseException.class, () -> db.query(text).bind("v", "2025-02-30 15:00:00").fetchObject(type));
		for (Class<?> type : List.of(Instant.class, Point.class))
			assertThrows(DatabaseException.class, () -> db.query(text).bind("v", "2025-05-10T24:00:00Z").fetchObject(type));
		assertEquals(Instant.MAX, db.query(text).bind("v", Instant.MAX.toString()).fetchObject(Instant.class).orElseThrow());
		String withOffset = "2026-01-01T00:15:00+02:00";
		LocalDateTime expected = LocalDateTime.parse("2025-12-31T22:15:00");
		assertEquals(expected, db.query(text).bind("v", withOffset).fetchObject(LocalDateTime.class).orElseThrow());
		assertEquals(expected, db.query(text).bind("v", withOffset).fetchObject(Moment.class).orElseThrow().v());
		assertEquals(LocalDateTime.parse("2026-01-02T03:04:05.123456789"),
				db.query(text).bind("v", "2026-1-2 3:4:5.123456789").fetchObject(Moment.class).orElseThrow().v());
	}

	@Test
	void regionQualifiedTextPreservesTheOffsetAtADaylightSavingOverlap() {
		Database db = database();
		String text = "SELECT CAST(:v AS VARCHAR(64)) AS v FROM (VALUES (0))";
		for (String offset : List.of("-04:00", "-05:00")) {
			OffsetDateTime expected = OffsetDateTime.parse("2026-11-01T01:30:45.123456789" + offset);
			Query query = db.query(text).bind("v", expected + "[America/New_York]");
			assertEquals(expected, query.fetchObject(OffsetDateTime.class).orElseThrow());
			assertEquals(expected, query.fetchObject(OffsetMoment.class).orElseThrow().v());
			assertEquals(expected.toInstant(), query.fetchObject(Instant.class).orElseThrow());
			assertEquals(expected.toInstant(), query.fetchObject(Point.class).orElseThrow().v());
			LocalDateTime wallTime = expected.withOffsetSameInstant(ZoneOffset.UTC).toLocalDateTime();
			assertEquals(wallTime, query.fetchObject(LocalDateTime.class).orElseThrow());
			assertEquals(wallTime, query.fetchObject(Moment.class).orElseThrow().v());
			assertEquals(expected + "[America/New_York]", query.fetchObject(ZonedDateTime.class).orElseThrow().toString());
		}
		for (String invalid : List.of("2026-11-01T24:00:00-04:00[America/New_York]",
				"2026-11-01T01:59:60-04:00[America/New_York]", "2026-02-30T01:30:00-05:00[America/New_York]",
				"2026-11-01T01:30:00-04:00[No/Such_Zone]")) {
			for (Class<?> type : List.of(Instant.class, Point.class, OffsetDateTime.class, OffsetMoment.class, LocalDateTime.class, Moment.class))
				assertThrows(DatabaseException.class, () -> db.query(text).bind("v", invalid).fetchObject(type), invalid);
		}
	}

	@Test
	void usesExactIeeeValueForIntegralConversions() {
		Database db = database();
		String sql = "SELECT CAST(:v AS DOUBLE) AS v FROM (VALUES (0))";
		for (long n : new long[]{1_000_000_000_000_000_128L, Long.MIN_VALUE}) {
			assertEquals(n, db.query(sql).bind("v", (double) n).fetchObject(Long.class).orElseThrow());
			assertEquals(n, db.query(sql).bind("v", (double) n).fetchObject(Id.class).orElseThrow().v());
			assertEquals(BigInteger.valueOf(n), db.query(sql).bind("v", (double) n).fetchObject(BigInteger.class).orElseThrow());
			assertEquals(BigInteger.valueOf(n), db.query(sql).bind("v", (double) n).fetchObject(BigId.class).orElseThrow().v());
		}
		assertThrows(DatabaseException.class, () -> db.query(sql).bind("v", 0x1.0p63).fetchObject(Long.class));
		assertThrows(DatabaseException.class, () -> db.query(sql).bind("v", -0.5).fetchObject(Id.class));
	}

	@Test
	void listOnlyArrayFactoryAlwaysReturnsAnObjectArray() {
		SqlArrayParameter<?> numbers = Parameters.sqlArrayOf("NUMERIC", List.<Number>of(1, 2));
		Object[] elements = numbers.getElements().orElseThrow();
		assertEquals(Object[].class, elements.getClass());
		elements[0] = 2.5;
		assertEquals(List.of(1, 2), numbers.getElementList().orElseThrow());
		for (List<String> list : List.of(List.<String>of(), Arrays.asList(null, "a"), Arrays.<String>asList(null, null))) {
			SqlArrayParameter<?> parameter = Parameters.sqlArrayOf("VARCHAR", list);
			assertEquals(Object[].class, parameter.getElements().orElseThrow().getClass());
			assertEquals(list, parameter.getElementList().orElseThrow());
		}
		assertTrue(Parameters.sqlArrayOf("VARCHAR", (List<String>) null).getElementList().isEmpty());
	}

	@Test
	void arrayInspectionPreservesRuntimeTypeNullsAndCopies() {
		SqlArrayParameter<Number> mixed = Parameters.sqlArrayOf("NUMERIC", Number.class, Arrays.asList(1, null, 2.5));
		Number[] elements = mixed.getElements().orElseThrow();
		assertEquals(Number[].class, elements.getClass());
		elements[0] = -1;
		assertEquals(Arrays.asList(1, null, 2.5), mixed.getElementList().orElseThrow());
		assertThrows(UnsupportedOperationException.class, () -> mixed.getElementList().orElseThrow().set(0, 7));
		assertEquals(String[].class, Parameters.sqlArrayOf("VARCHAR", String.class, List.of()).getElements().orElseThrow().getClass());
		assertEquals(Arrays.asList("a", null), Parameters.sqlArrayOf("VARCHAR", Arrays.asList("a", null)).getElementList().orElseThrow());
		assertTrue(Parameters.sqlArrayOf("VARCHAR", String.class, null).getElementList().isEmpty());
	}
}
