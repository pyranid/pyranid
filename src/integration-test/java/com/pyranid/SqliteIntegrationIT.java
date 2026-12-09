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
import org.junit.jupiter.api.io.TempDir;
import org.sqlite.SQLiteConfig;
import org.sqlite.SQLiteDataSource;
import org.sqlite.date.FastDateFormat;

import javax.sql.DataSource;
import java.math.BigDecimal;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.Types;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.time.OffsetTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Date;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TimeZone;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Pattern;

/**
 * @author <a href="https://www.revetkn.com">Mark Allen</a>
 * @since 4.2.0
 */
// The default Xerial connection rejects changing its read-only setting after opening.
@PortableContractCoverageFloor(20)
public class SqliteIntegrationIT extends AbstractPortableJdbcIntegrationTests {
	public record DecimalTextRow(BigDecimal amount) {}

	public record InstantRow(Instant value) {}

	public static class InstantBean {
		private Instant value;
		public Instant getValue() { return this.value; }
		public void setValue(Instant value) { this.value = value; }
	}

	public record OffsetRow(OffsetDateTime value) {}

	public static class OffsetBean {
		private OffsetDateTime value;
		public OffsetDateTime getValue() { return this.value; }
		public void setValue(OffsetDateTime value) { this.value = value; }
	}

	public record LocalTimestampRow(LocalDateTime value) {}

	public static class LocalTimestampBean {
		private LocalDateTime value;
		public LocalDateTime getValue() { return this.value; }
		public void setValue(LocalDateTime value) { this.value = value; }
	}

	public record LocalDateRow(LocalDate value) {}

	public static class LocalDateBean {
		private LocalDate value;
		public LocalDate getValue() { return this.value; }
		public void setValue(LocalDate value) { this.value = value; }
	}

	public record SqlDateRow(java.sql.Date value) {}

	public static class SqlDateBean {
		private java.sql.Date value;
		public java.sql.Date getValue() { return this.value; }
		public void setValue(java.sql.Date value) { this.value = value; }
	}

	public record TimestampRow(Timestamp value) {}

	public static class TimestampBean {
		private Timestamp value;
		public Timestamp getValue() { return this.value; }
		public void setValue(Timestamp value) { this.value = value; }
	}

	public record ZonedRow(ZonedDateTime value) {}

	public static class ZonedBean {
		private ZonedDateTime value;
		public ZonedDateTime getValue() { return this.value; }
		public void setValue(ZonedDateTime value) { this.value = value; }
	}

	public record DateRow(Date value) {}

	public static class DateBean {
		private Date value;
		public Date getValue() { return this.value; }
		public void setValue(Date value) { this.value = value; }
	}

	@TempDir
	private Path tempDir;

	public record CityState(String city, String state) {}

	@Test
	void detachedMapperReadsTheCurrentColumnOrderWhenSqliteReusesAStatement() throws SQLException {
		Database db = database();
		ResultSetMapper mapper = ResultSetMapper.withDefaultConfiguration();
		InstanceProvider instances = new InstanceProvider() {};
		String firstSql = "SELECT 'Albany' AS city, 'NY' AS state";
		String secondSql = "SELECT 'MA' AS state, 'Boston' AS city";
		try (Connection connection = dataSource().getConnection(); var statement = connection.createStatement()) {
			var firstContext = StatementContext.<CityState>with(Statement.of("first", firstSql), db).build();
			try (ResultSet rows = statement.executeQuery(firstSql)) {
				Assertions.assertTrue(rows.next());
				Assertions.assertEquals(new CityState("Albany", "NY"), mapper.map(firstContext, rows, CityState.class, instances).orElseThrow());
			}
			var secondContext = StatementContext.<CityState>with(Statement.of("second", secondSql), db).build();
			try (ResultSet rows = statement.executeQuery(secondSql)) {
				Assertions.assertTrue(rows.next());
				Assertions.assertEquals(new CityState("Boston", "MA"), mapper.map(secondContext, rows, CityState.class, instances).orElseThrow());
			}
		}
	}

	@Test
	public void testLineCommentsEndAtLineFeedOrEndOfInput() {
		Database db = database();
		for (String lineEnding : List.of("\n", "\r\n")) {
			String sql = "SELECT 10 -- comment\r :ignored" + lineEnding + " + :delta";
			Assertions.assertEquals(13, db.query(sql).bind("delta", 3).fetchObject(Integer.class).orElseThrow());
		}
		Assertions.assertEquals(3, db.query("SELECT :delta -- comment\r :ignored")
				.bind("delta", 3).fetchObject(Integer.class).orElseThrow());
	}

	@Test
	public void testBracketIdentifiersDoNotBecomeNamedParameters() {
		Database db = database();
		Assertions.assertEquals(1, db.query("SELECT 1 [a:b]").fetchObject(Integer.class).orElseThrow());
		Assertions.assertEquals(1, db.query("SELECT [a:b] FROM (SELECT 1 AS [a:b]) WHERE [a:b] = :value")
				.bind("value", 1).fetchObject(Integer.class).orElseThrow());
		Assertions.assertEquals(1, db.query("SELECT CASE WHEN [a:b] = :value THEN 1 ELSE 0 END FROM (SELECT 1 AS [a:b])")
				.bind("value", 1).fetchObject(Integer.class).orElseThrow());
	}

	@Test
	void scalarBlobLimitUsesEachRowsStorageClass() {
		for (boolean cached : List.of(true, false)) {
			Database db = Database.with(dataSource(), DatabaseType.SQLITE)
					.resultSetMapper(ResultSetMapper.withPlanCachingEnabled(cached).maxLobBytes(1L).detachLobValues(true).build())
					.build();
			for (String order : List.of("ASC", "DESC")) {
				String sql = "WITH rows(id, v) AS (VALUES (1, NULL), (2, x'0102')) SELECT v FROM rows ORDER BY id " + order;
				for (Class<?> target : List.of(byte[].class, Object.class)) {
					var failure = Assertions.assertThrows(DatabaseException.class, () -> db.query(sql).fetchList(target),
							"target=" + target + ", order=" + order + ", cached=" + cached);
					Assertions.assertTrue(failure.getMessage().contains("exceeds configured materialization limit of 1 bytes"));
				}
			}
		}
	}

	@Test
	void scalarTextAndBlobKeepTheirRepresentationsInEitherOrder() {
		for (boolean cached : List.of(true, false)) {
			Database db = Database.with(dataSource(), DatabaseType.SQLITE)
					.resultSetMapper(ResultSetMapper.withPlanCachingEnabled(cached).maxLobBytes(1L).detachLobValues(true).build())
					.build();
			for (String order : List.of("ASC", "DESC")) {
				String sql = "WITH rows(id, v) AS (VALUES (1, 'ab'), (2, x'01')) SELECT v FROM rows ORDER BY id " + order;
				int textIndex = order.equals("ASC") ? 0 : 1;
				int blobIndex = 1 - textIndex;
				List<byte[]> bytes = db.query(sql).fetchList(byte[].class);
				Assertions.assertEquals(2, bytes.size());
				Assertions.assertArrayEquals(new byte[]{'a', 'b'}, bytes.get(textIndex));
				Assertions.assertArrayEquals(new byte[]{1}, bytes.get(blobIndex));
				List<Object> objects = db.query(sql).fetchList(Object.class);
				Assertions.assertEquals(2, objects.size());
				Assertions.assertEquals("ab", objects.get(textIndex));
				Assertions.assertArrayEquals(new byte[]{1}, (byte[]) objects.get(blobIndex));
			}
		}
	}

	@Test
	void switchingRowProjectionStillRechecksBlobTypeOnTheNextRow() {
		record TextValue(String value) {}
		record BinaryValue(byte[] value) {}
		Database db = Database.with(dataSource(), DatabaseType.SQLITE)
				.resultSetMapper(ResultSetMapper.withPlanCachingEnabled(true).maxLobBytes(1L).build()).build();
		// Prime a binary plan for the first row's NULL type so a stale signature would reuse it.
		Assertions.assertNull(db.query("SELECT NULL AS value").fetchObject(BinaryValue.class).orElseThrow().value());
		String sql = "WITH data(seq, value) AS (VALUES (1, NULL), (2, x'0102')) SELECT value FROM data ORDER BY seq";
		var failure = Assertions.assertThrows(DatabaseException.class, () -> db.query(sql).fetchList(row -> {
			if (row.resultSet().getObject(1) == null) return row.as(TextValue.class).map(Object.class::cast);
			return row.as(BinaryValue.class).map(Object.class::cast);
		}));
		Assertions.assertTrue(failure.getMessage().contains("exceeds configured materialization limit"));
	}

	@Test
	void numericRecordStillUsesTheDeclaredTemporalReaderWhenStorageChanges() {
		record Amount(Double value) {}
		Database db = database();
		db.query("CREATE TABLE numeric_temporal (id INTEGER PRIMARY KEY, value DATETIME)").execute();
		db.query("INSERT INTO numeric_temporal VALUES (1, 1.5), (2, 1700000000000)").execute();
		Assertions.assertEquals(1.5, db.query("SELECT value FROM numeric_temporal WHERE id = 1")
				.fetchObject(Amount.class).orElseThrow().value());
		// SQLite exposes the real as a number but the integer as a timestamp.
		String query = "SELECT value FROM numeric_temporal ORDER BY id";
		Assertions.assertThrows(DatabaseException.class, () -> db.query(query).fetchList(Amount.class));
	}

	@Test
	public void testSqliteReturningMapsMultipleGeneratedRows() {
		Database db = database();
		String table = "pyranid_sqlite_returning_keys";
		recreateTable(db, table, "CREATE TABLE " + table + " ("
				+ "id INTEGER PRIMARY KEY AUTOINCREMENT, "
				+ "name TEXT NOT NULL"
				+ ")");

		List<Long> ids = db.query("INSERT INTO " + table + " (name) VALUES (:firstName), (:secondName) RETURNING id")
				.bind("firstName", "Ada")
				.bind("secondName", "Grace")
				.executeForList(Long.class);

		Assertions.assertEquals(2, ids.size());
		Assertions.assertTrue(ids.get(0) > 0L);
		Assertions.assertTrue(ids.get(1) > ids.get(0));
		Assertions.assertEquals(List.of("Ada", "Grace"), db.query("SELECT name FROM " + table + " WHERE id IN (:ids) ORDER BY id")
				.bind("ids", Parameters.inList(ids))
				.fetchList(String.class));
	}

	@Test
	public void testReturningRowProjections() {
		Database db = database();
		recreateTable(db, "returning_projection", "CREATE TABLE returning_projection (n INTEGER PRIMARY KEY)");
		RowMapper<Long> projected = row -> row.as(Long.class).map(n -> n + 10);
		Assertions.assertEquals(11L, db.query("INSERT INTO returning_projection VALUES (1) RETURNING n")
				.executeForObject(projected).orElseThrow());
		List<Long> updated = db.query("INSERT INTO returning_projection VALUES (2), (3) RETURNING n")
				.executeForList(projected);
		Assertions.assertEquals(List.of(12L, 13L), updated.stream().sorted().toList());
	}

	@Test
	public void testSqliteUuidTextRoundTrip() {
		Database db = database();
		String table = "pyranid_sqlite_uuid_items";
		UUID id = UUID.fromString("f81d4fae-7dec-11d0-a765-00a0c91e6bf6");
		recreateTable(db, table, "CREATE TABLE " + table + " ("
				+ "id TEXT PRIMARY KEY, "
				+ "name TEXT NOT NULL"
				+ ")");

		db.query("INSERT INTO " + table + " (id, name) VALUES (:id, :name)")
				.bind("id", id)
				.bind("name", "text uuid")
				.execute();

		Assertions.assertEquals(id, db.query("SELECT id FROM " + table)
				.fetchObject(UUID.class)
				.orElseThrow());
		Assertions.assertEquals(id.toString(), db.query("SELECT id FROM " + table)
				.fetchObject(String.class)
				.orElseThrow());
	}

	@Test
	public void testSqliteDecimalTextPreservesBigDecimalPrecision() {
		Database db = database();
		String table = "pyranid_sqlite_decimal_text_items";
		BigDecimal amount = new BigDecimal("12345678901234567890.123456789012345678");
		recreateTable(db, table, "CREATE TABLE " + table + " ("
				+ "id INTEGER PRIMARY KEY AUTOINCREMENT, "
				+ "amount TEXT NOT NULL"
				+ ")");

		db.query("INSERT INTO " + table + " (amount) VALUES (:amount)")
				.bind("amount", amount.toPlainString())
				.execute();

		Assertions.assertEquals(0, amount.compareTo(db.query("SELECT amount FROM " + table)
				.fetchObject(BigDecimal.class)
				.orElseThrow()));
		Assertions.assertEquals(0, amount.compareTo(db.query("SELECT amount FROM " + table)
				.fetchObject(DecimalTextRow.class)
				.orElseThrow()
				.amount()));
		Assertions.assertEquals(amount.toPlainString(), db.query("SELECT amount FROM " + table)
				.fetchObject(String.class)
				.orElseThrow());
	}


	@Test
	public void testSqliteInstantsRoundTripAcrossTemporalRowShapes() {
		for (boolean cached : new boolean[]{false, true}) {
			for (ZoneId zone : List.of(ZoneOffset.UTC, ZoneId.of("Asia/Tokyo"))) {
				Database db = temporalDatabase(zone, cached);
				recreateTemporalTable(db);
				int id = 0;
				for (Instant value : List.of(Instant.parse("2024-03-10T13:30:00Z"),
						Instant.parse("2024-03-10T13:30:12.123456789Z"))) {
					insertTemporal(db, ++id, value);
					assertTemporalTargets(db, id, value, value.atOffset(ZoneOffset.UTC),
							value.atZone(zone).toLocalDateTime(), zone, true);
				}
			}
		}
	}

	@Test
	public void testSqliteOffsetTimestampsPreserveExplicitOffsetsAndLateDstOverlap() {
		ZoneId zone = ZoneId.of("America/New_York");
		for (boolean cached : new boolean[]{false, true}) {
			Database db = temporalDatabase(zone, cached);
			recreateTemporalTable(db);
			int id = 0;
			for (OffsetDateTime value : List.of(
					OffsetDateTime.parse("2024-03-10T13:30:12.123456789+05:45"),
					OffsetDateTime.parse("2024-11-03T01:30:00.123456789-05:00"),
					OffsetDateTime.parse("2024-11-03T06:30:00.123456789Z"))) {
				// Seed explicit-offset text to verify legacy/external storage. New temporal writes normalize to UTC.
				insertTemporal(db, ++id, value.toString());
				assertTemporalTargets(db, id, value.toInstant(), value,
						value.atZoneSameInstant(zone).toLocalDateTime(), zone, true);
			}
		}
	}

	@Test
	public void testSqliteTimestampTextPreservesLongFractionsAndConfiguredLocalTime() {
		ZoneId zone = ZoneId.of("Asia/Tokyo");
		for (boolean cached : new boolean[]{false, true}) {
			Database db = temporalDatabase(zone, cached);
			recreateTemporalTable(db);
			int id = 0;
			for (String text : List.of("2024-03-10", "2024-03-10 13:30:00", "2024-03-10 13:30:00.1",
					"2024-03-10 13:30:00.123", "2024-03-10 13:30:00.123456",
					"2024-03-10 13:30:00.123456789", "2024-03-10T13:30:00.123456789")) {
				LocalDateTime local = text.length() == 10 ? LocalDate.parse(text).atStartOfDay()
						: LocalDateTime.parse(text.replace(' ', 'T'));
				OffsetDateTime expected = local.atZone(zone).toOffsetDateTime();
				insertTemporal(db, ++id, text);
				assertTemporalTargets(db, id, expected.toInstant(), expected, local, zone, false);
			}
		}
	}

	@Test
	public void testSqliteTimestampNullsStayNullAcrossTemporalRowShapes() {
		for (boolean cached : new boolean[]{false, true}) {
			Database db = temporalDatabase(ZoneOffset.UTC, cached);
			recreateTemporalTable(db);
			insertTemporal(db, 1, Instant.parse("2024-03-10T13:30:12.123456789Z"));
			insertTemporal(db, 2, null);
			for (int id : new int[]{1, 2}) {
				if (id == 1) {
					Instant value = Instant.parse("2024-03-10T13:30:12.123456789Z");
					assertTemporalTargets(db, id, value, value.atOffset(ZoneOffset.UTC),
							LocalDateTime.ofInstant(value, ZoneOffset.UTC), ZoneOffset.UTC, true);
					continue;
				}
				Assertions.assertTrue(temporalQuery(db, id).fetchObject(Instant.class).isEmpty());
				Assertions.assertNull(temporalQuery(db, id).fetchObject(InstantRow.class).orElseThrow().value());
				Assertions.assertNull(temporalQuery(db, id).fetchObject(InstantBean.class).orElseThrow().getValue());
				Assertions.assertTrue(temporalQuery(db, id).fetchObject(OffsetDateTime.class).isEmpty());
				Assertions.assertNull(temporalQuery(db, id).fetchObject(OffsetRow.class).orElseThrow().value());
				Assertions.assertNull(temporalQuery(db, id).fetchObject(OffsetBean.class).orElseThrow().getValue());
				Assertions.assertTrue(temporalQuery(db, id).fetchObject(LocalDateTime.class).isEmpty());
				Assertions.assertNull(temporalQuery(db, id).fetchObject(LocalTimestampRow.class).orElseThrow().value());
				Assertions.assertNull(temporalQuery(db, id).fetchObject(LocalTimestampBean.class).orElseThrow().getValue());
				Assertions.assertTrue(temporalQuery(db, id).fetchObject(LocalDate.class).isEmpty());
				Assertions.assertNull(temporalQuery(db, id).fetchObject(LocalDateRow.class).orElseThrow().value());
				Assertions.assertNull(temporalQuery(db, id).fetchObject(LocalDateBean.class).orElseThrow().getValue());
				Assertions.assertTrue(temporalQuery(db, id).fetchObject(java.sql.Date.class).isEmpty());
				Assertions.assertNull(temporalQuery(db, id).fetchObject(SqlDateRow.class).orElseThrow().value());
				Assertions.assertNull(temporalQuery(db, id).fetchObject(SqlDateBean.class).orElseThrow().getValue());
				Assertions.assertTrue(temporalQuery(db, id).fetchObject(Timestamp.class).isEmpty());
				Assertions.assertNull(temporalQuery(db, id).fetchObject(TimestampRow.class).orElseThrow().value());
				Assertions.assertNull(temporalQuery(db, id).fetchObject(TimestampBean.class).orElseThrow().getValue());
				Assertions.assertTrue(temporalQuery(db, id).fetchObject(ZonedDateTime.class).isEmpty());
				Assertions.assertNull(temporalQuery(db, id).fetchObject(ZonedRow.class).orElseThrow().value());
				Assertions.assertNull(temporalQuery(db, id).fetchObject(ZonedBean.class).orElseThrow().getValue());
				Assertions.assertTrue(temporalQuery(db, id).fetchObject(Date.class).isEmpty());
				Assertions.assertNull(temporalQuery(db, id).fetchObject(DateRow.class).orElseThrow().value());
				Assertions.assertNull(temporalQuery(db, id).fetchObject(DateBean.class).orElseThrow().getValue());
			}
		}
	}

	@Test
	public void testSqliteTimestampRejectsInvalidCalendarValuesAndTrailingText() {
		for (boolean cached : new boolean[]{false, true}) {
			Database db = temporalDatabase(ZoneOffset.UTC, cached);
			recreateTemporalTable(db);
			int id = 0;
			for (String text : List.of("2024-02-30", "2024-02-30 12:34:56.123", "2024-02-30T12:34:56.123Z",
					"2024-03-10 24:00:00.000", "2024-03-10 13:30:00.1234567890",
					"2024-03-10 13:30:00.123 trailing", "2024-03-10T13:30Z trailing")) {
				int valueId = ++id;
				insertTemporal(db, valueId, text);
				for (Class<?> target : List.of(Instant.class, OffsetDateTime.class, LocalDateTime.class,
						LocalDate.class, java.sql.Date.class, Timestamp.class, ZonedDateTime.class, Date.class,
						InstantRow.class, OffsetRow.class, LocalTimestampRow.class, LocalDateRow.class,
						SqlDateRow.class, TimestampRow.class, ZonedRow.class, DateRow.class,
						InstantBean.class, OffsetBean.class, LocalTimestampBean.class, LocalDateBean.class,
						SqlDateBean.class, TimestampBean.class, ZonedBean.class, DateBean.class)) {
					Assertions.assertThrows(DatabaseException.class,
							() -> temporalQuery(db, valueId).fetchObject(target), text + " -> " + target.getSimpleName());
				}
			}
		}
	}

	@Test
	public void testSqliteDateOnlyAndNumericTimestampControlsKeepDriverSemantics() {
		ZoneId zone = ZoneId.systemDefault();
		for (boolean cached : new boolean[]{false, true}) {
			Database db = temporalDatabase(zone, cached);
			recreateTemporalTable(db);
			Instant value = Instant.parse("2020-01-02T03:04:05.123Z");
			insertTemporal(db, 1, value.toEpochMilli());
			assertTemporalTargets(db, 1, value, value.atZone(zone).toOffsetDateTime(),
					value.atZone(zone).toLocalDateTime(), zone, false);
			recreateTable(db, "pyranid_sqlite_dates", "CREATE TABLE pyranid_sqlite_dates (value DATE)");
			LocalDate date = LocalDate.of(2024, 3, 10);
			db.query("INSERT INTO pyranid_sqlite_dates VALUES (:date)").bind("date", date).execute();
			Assertions.assertEquals(date, db.query("SELECT value FROM pyranid_sqlite_dates").fetchObject(LocalDate.class).orElseThrow());
			Assertions.assertEquals(date, db.query("SELECT value FROM pyranid_sqlite_dates").fetchObject(LocalDateRow.class).orElseThrow().value());
			Assertions.assertEquals(date, db.query("SELECT value FROM pyranid_sqlite_dates").fetchObject(LocalDateBean.class).orElseThrow().getValue());
			Assertions.assertEquals(java.sql.Date.valueOf(date), db.query("SELECT value FROM pyranid_sqlite_dates").fetchObject(java.sql.Date.class).orElseThrow());
			Assertions.assertEquals(java.sql.Date.valueOf(date), db.query("SELECT value FROM pyranid_sqlite_dates").fetchObject(SqlDateRow.class).orElseThrow().value());
			Assertions.assertEquals(java.sql.Date.valueOf(date), db.query("SELECT value FROM pyranid_sqlite_dates").fetchObject(SqlDateBean.class).orElseThrow().getValue());
		}
	}

	@Test
	public void testSharedMapperCachesKeepTimestampReadersDialectAware() {
		ZoneId zone = ZoneId.of("America/New_York");
		LocalDateTime local = LocalDateTime.parse("2020-01-02T03:04:05.123456789");
		OffsetDateTime overlap = OffsetDateTime.parse("2024-11-03T01:30:00.123456789-05:00");
		for (boolean sqliteFirst : new boolean[]{false, true}) {
			ResultSetMapper shared = ResultSetMapper.withPlanCachingEnabled(true).build();
			JDBCDataSource source = new JDBCDataSource();
			source.setUrl("jdbc:hsqldb:mem:shared_temporal_" + UUID.randomUUID());
			source.setUser("sa");
			source.setPassword("");
			Database hsql = Database.with(source, DatabaseType.GENERIC)
					.timeZone(zone).resultSetMapper(shared).build();
			hsql.query("CREATE TABLE pyranid_sqlite_temporals (id INTEGER PRIMARY KEY, value TIMESTAMP(9))").execute();
			insertTemporal(hsql, 1, local);
			Database sqlite = Database.with(dataSource(), DatabaseType.SQLITE)
					.timeZone(zone).resultSetMapper(shared).build();
			recreateTemporalTable(sqlite);
			insertTemporal(sqlite, 1, overlap.toString());
			for (boolean useSqlite : new boolean[]{sqliteFirst, !sqliteFirst, sqliteFirst}) {
				if (useSqlite)
					assertTemporalTargets(sqlite, 1, overlap.toInstant(), overlap,
							overlap.atZoneSameInstant(zone).toLocalDateTime(), zone, true);
				else
					assertTemporalTargets(hsql, 1, local.atZone(zone).toInstant(),
							local.atZone(zone).toOffsetDateTime(), local, zone, false);
			}
		}
	}

	@Test
	public void testSqliteCustomDateFormatsRetainDriverSemanticsThroughWrappedConnections() throws Exception {
		ZoneId zone = ZoneId.of("Asia/Tokyo");
		LocalDateTime local = LocalDateTime.of(2024, 11, 3, 13, 30, 0, 123_000_000);
		for (String format : List.of("MM/dd/yyyy HH:mm:ss.SSS", "yyyy-dd-MM HH:mm:ss.SSS",
				"yyyy-dd-MM'T'HH:mm:ss.SSS")) {
			for (boolean wrapped : new boolean[]{false, true}) {
				for (boolean cached : new boolean[]{false, true}) {
					SQLiteConfig config = new SQLiteConfig();
					config.setDateClass("TEXT");
					config.setDateStringFormat(format);
					SQLiteDataSource nativeSource = new SQLiteDataSource(config);
					nativeSource.setUrl("jdbc:sqlite:" + this.tempDir.resolve("custom-" + UUID.randomUUID() + ".db"));
					AtomicInteger unwraps = new AtomicInteger();
					DataSource source = wrapped ? SqliteDateFormatFixtures.wrapped(nativeSource, unwraps) : nativeSource;
					Database db = Database.with(source, DatabaseType.SQLITE).timeZone(zone)
							.resultSetMapper(ResultSetMapper.withPlanCachingEnabled(cached).build()).build();
					recreateTemporalTable(db);
					// JDBC's legacy setter deliberately writes the configured format, unlike ISO java.time binding.
					try (Connection connection = nativeSource.getConnection();
							 PreparedStatement statement = connection.prepareStatement("INSERT INTO pyranid_sqlite_temporals VALUES (1, ?)")) {
						statement.setTimestamp(1, Timestamp.valueOf(local));
						statement.executeUpdate();
					}
					Assertions.assertEquals(local.format(DateTimeFormatter.ofPattern(format)),
							temporalQuery(db, 1).fetchObject(String.class).orElseThrow());
					// Both space and T custom formats can look like ISO: ISO parsing would silently swap month/day.
					assertTemporalTargets(db, 1, local.atZone(zone).toInstant(), local.atZone(zone).toOffsetDateTime(),
							local, zone, false);
					// SQLite reports a TEXT column, and expressions over a TIMESTAMP column, as character columns.
					recreateTable(db, "pyranid_sqlite_temporal_text", "CREATE TABLE pyranid_sqlite_temporal_text (value TEXT)");
					try (Connection connection = nativeSource.getConnection();
							 PreparedStatement statement = connection.prepareStatement("INSERT INTO pyranid_sqlite_temporal_text VALUES (?)")) {
						statement.setTimestamp(1, Timestamp.valueOf(local));
						statement.executeUpdate();
					}
					for (String sql : List.of("SELECT value FROM pyranid_sqlite_temporal_text",
							"SELECT MAX(value) FROM pyranid_sqlite_temporals", "SELECT COALESCE(value, '') FROM pyranid_sqlite_temporals",
							"SELECT CASE WHEN id = 1 THEN value END FROM pyranid_sqlite_temporals")) {
						assertScalarTemporalTargets(db, sql, local, zone);
						// A time scalar of timestamp text keeps the driver's reading too.
						Assertions.assertEquals(driverReading(nativeSource, sql, LocalTime.class),
								db.query(sql).fetchObject(LocalTime.class).orElseThrow(), sql);
					}
					if (wrapped) Assertions.assertTrue(unwraps.get() > 0, "format lookup must unwrap the borrowed connection");
				}
			}
		}
	}

	@Test
	public void testSqliteReadsItsOwnTimestampWritesUnderCustomDateFormats() {
		// Through the driver, formats that prefix-match the ISO text read nine fractional digits as milliseconds, or
		// drop the fraction and the Z. Formats that cannot parse it fail for instant text ending in Z, and Xerial's
		// LocalDateTime.parse fallback reads local text correctly. A longer year writes over at most the last five
		// characters before yyyy, so the last two formats cannot write the form either.
		for (String format : List.of("yyyy-MM-dd'T'HH:mm:ss.SSSXXX", "yyyy-MM-dd'T'HH:mm:ss.SSS", "yyyy-MM-dd'T'HH:mm:ss",
				"yyyy-dd-MM HH:mm:ss.SSS", "yyyy/MM/dd HH:mm:ss", "yyyy-MM-dd'T'HH:mm:ss.SSSZZ", "dd-MMM-yyyy",
				"EEE MMM dd HH:mm:ss zzz yyyy"))
			assertSqliteReadsItsOwnTimestampWrites(format);
	}

	@Test
	public void testSqliteReadsItsOwnTimestampWritesUnderLocalizedMonthNames() {
		// Chinese short names for October to December are "10" to "12", so the driver's lenient parse accepts the ISO
		// text under these formats: day 2026 of month 11 of year 29, a date in year 35.
		Locale original = Locale.getDefault();
		Locale originalDisplay = Locale.getDefault(Locale.Category.DISPLAY);
		Locale originalFormat = Locale.getDefault(Locale.Category.FORMAT);
		try {
			Locale.setDefault(Locale.forLanguageTag("zh-CN"));
			for (String format : List.of("dd-MMM-yyyy", "d-MMMM-yyyy"))
				assertSqliteReadsItsOwnTimestampWrites(format);
		} finally {
			Locale.setDefault(original);
			Locale.setDefault(Locale.Category.DISPLAY, originalDisplay);
			Locale.setDefault(Locale.Category.FORMAT, originalFormat);
		}
	}

	@Test
	public void testSqliteTimeTargetsRejectItsOwnTimestampWritesUnderCustomDateFormats() {
		// With a fixed offset, the driver would give OffsetTime the clock time of a misread timestamp.
		for (String format : List.of("yyyy-MM-dd'T'HH:mm:ss.SSSXXX", "yyyy-MM-dd'T'HH:mm:ss.SSS", "yyyy-MM-dd'T'HH:mm:ss")) {
			Database db = Database.with(customDateFormatSource(format), DatabaseType.SQLITE).timeZone(ZoneOffset.UTC).build();
			recreateTemporalTable(db);
			insertTemporal(db, 1, Instant.parse("2026-11-29T10:15:30.123456789Z"));
			insertTemporal(db, 2, LocalDateTime.parse("2026-11-29T10:15:30.123456789"));
			for (int id : new int[]{1, 2})
				for (String sql : List.of("SELECT value FROM pyranid_sqlite_temporals WHERE id = " + id,
						"SELECT MAX(value) FROM pyranid_sqlite_temporals WHERE id = " + id))
					for (Class<?> target : List.of(OffsetTime.class, LocalTime.class, java.sql.Time.class))
						Assertions.assertThrows(DatabaseException.class, () -> db.query(sql).fetchObject(target),
								format + ": " + sql + " -> " + target.getSimpleName());
		}
	}

	private void assertSqliteReadsItsOwnTimestampWrites(String format) {
		ZoneId zone = ZoneId.of("Asia/Tokyo");
		Instant instant = Instant.parse("2026-11-29T10:15:30.123456789Z");
		LocalDateTime local = LocalDateTime.parse("2026-11-29T10:15:30.123456789");
		for (boolean cached : new boolean[]{false, true}) {
			Database db = Database.with(customDateFormatSource(format), DatabaseType.SQLITE).timeZone(zone)
					.resultSetMapper(ResultSetMapper.withPlanCachingEnabled(cached).build()).build();
			recreateTemporalTable(db);
			insertTemporal(db, 1, instant);
			insertTemporal(db, 2, local);
			Assertions.assertEquals("2026-11-29T10:15:30.123456789Z", temporalQuery(db, 1).fetchObject(String.class).orElseThrow());
			assertTemporalTargets(db, 1, instant, instant.atOffset(ZoneOffset.UTC), instant.atZone(zone).toLocalDateTime(), zone, true);
			assertTemporalTargets(db, 2, local.atZone(zone).toInstant(), local.atZone(zone).toOffsetDateTime(), local, zone, false);
			// A column and its aggregate read the same value as every date and timestamp target. Time targets
			// reject timestamp text.
			for (int id : new int[]{1, 2}) {
				Instant expected = id == 1 ? instant : local.atZone(zone).toInstant();
				for (String sql : List.of("SELECT value FROM pyranid_sqlite_temporals WHERE id = " + id,
						"SELECT MAX(value) FROM pyranid_sqlite_temporals WHERE id = " + id)) {
					String label = format + ": " + sql;
					LocalDateTime expectedLocal = expected.atZone(zone).toLocalDateTime();
					Assertions.assertEquals(expected, db.query(sql).fetchObject(Instant.class).orElseThrow(), label);
					Assertions.assertEquals(expected, db.query(sql).fetchObject(OffsetDateTime.class).orElseThrow().toInstant(), label);
					Assertions.assertEquals(expected, db.query(sql).fetchObject(ZonedDateTime.class).orElseThrow().toInstant(), label);
					Assertions.assertEquals(expectedLocal, db.query(sql).fetchObject(LocalDateTime.class).orElseThrow(), label);
					Assertions.assertEquals(expectedLocal.toLocalDate(), db.query(sql).fetchObject(LocalDate.class).orElseThrow(), label);
					Assertions.assertEquals(java.sql.Date.valueOf(expectedLocal.toLocalDate()),
							db.query(sql).fetchObject(java.sql.Date.class).orElseThrow(), label);
					Assertions.assertEquals(Timestamp.from(expected), db.query(sql).fetchObject(Timestamp.class).orElseThrow(), label);
					Assertions.assertEquals(Date.from(expected), db.query(sql).fetchObject(Date.class).orElseThrow(), label);
					for (Class<?> timeTarget : List.of(LocalTime.class, java.sql.Time.class))
						Assertions.assertThrows(DatabaseException.class, () -> db.query(sql).fetchObject(timeTarget),
								label + " -> " + timeTarget.getSimpleName());
				}
			}
			// A value read back finds its row.
			Instant readBack = temporalQuery(db, 1).fetchObject(Instant.class).orElseThrow();
			Assertions.assertEquals(1L, db.query("SELECT COUNT(*) FROM pyranid_sqlite_temporals WHERE value = :value")
					.bind("value", readBack).fetchObject(Long.class).orElseThrow(), format);
		}
	}

	@Test
	public void testSqliteRefusesAmbiguousTimestampBindings() {
		String format = "yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSS";
		Database db = Database.with(SqliteDateFormatFixtures.wrapped(customDateFormatSource(format), new AtomicInteger()),
				DatabaseType.SQLITE).build();
		recreateTemporalTable(db);
		String insert = "INSERT INTO pyranid_sqlite_temporals VALUES (:id, :value)";
		Instant instant = Instant.parse("2026-11-29T10:15:30.123456789Z");
		LocalTimestampRow record = new LocalTimestampRow(LocalDateTime.ofInstant(instant, ZoneOffset.UTC));
		OffsetBean bean = new OffsetBean();
		bean.setValue(instant.atOffset(ZoneOffset.ofHours(3)));
		for (Object value : List.of(instant, record.value(), bean.getValue(), instant.atZone(ZoneId.of("Asia/Tokyo")),
				Timestamp.from(instant), Date.from(instant))) {
			DatabaseException failure = Assertions.assertThrows(DatabaseException.class,
					() -> db.query(insert).bind("id", 1).bind("value", value).execute());
			assertAmbiguousTimestampParameter(failure, format);
		}

		List<Map<String, Object>> rows = List.of(Map.of("id", 1, "value", "safe"), Map.of("id", 2, "value", instant));
		assertAmbiguousTimestampParameter(Assertions.assertThrows(DatabaseException.class,
				() -> db.query(insert).executeBatch(rows)), format);
		assertAmbiguousTimestampParameter(Assertions.assertThrows(DatabaseException.class,
				() -> db.query(insert).executeBatchIncrementally(rows, counts -> Assertions.fail("unexpected chunk"))), format);
		Assertions.assertEquals(0L, db.query("SELECT COUNT(*) FROM pyranid_sqlite_temporals").fetchObject(Long.class).orElseThrow());

		// These parameters do not write Pyranid's nine-digit timestamp representation.
		insertTemporal(db, 1, LocalDate.of(2026, 11, 29));
		insertTemporal(db, 2, LocalTime.of(10, 15, 30));
		db.query(insert).bind("id", 3).bind("value", null).execute();
		Assertions.assertEquals(3L, db.query("SELECT COUNT(*) FROM pyranid_sqlite_temporals").fetchObject(Long.class).orElseThrow());
	}

	private static void assertAmbiguousTimestampParameter(DatabaseException failure, String format) {
		Assertions.assertTrue(failure.getMessage().contains("parameter 2 (:value)"), failure::getMessage);
		Assertions.assertTrue(failure.getMessage().contains(format), failure::getMessage);
	}

	@Test
	public void testConservativeSqliteFormatCheckAlsoCoversLocalStrategyAndUnnamedParameters() throws Exception {
		// This zone-name pattern can match the structural test even when the current zone name is distinguishable.
		String format = "yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSSz";
		SQLiteDataSource source = customDateFormatSource(format);
		Database db = Database.with(source, DatabaseType.SQLITE)
				.ambiguousTimestampBindingStrategy(AmbiguousTimestampBindingStrategy.TIMESTAMP_WITHOUT_TIME_ZONE).build();
		Instant value = Instant.EPOCH;
		DatabaseException named = Assertions.assertThrows(DatabaseException.class,
				() -> db.query("SELECT :v").bind("v", value).fetchObject(String.class));
		Assertions.assertTrue(named.getMessage().contains("parameter 1 (:v)"), named::getMessage);
		Assertions.assertTrue(named.getMessage().contains(format), named::getMessage);
		// Explicit calls to the public binder may supply a context with no diagnostic parameter names.
		StatementContext<?> context = StatementContext.with(Statement.of("manual", "SELECT ?"), db).build();
		try (Connection connection = source.getConnection(); PreparedStatement statement = connection.prepareStatement("SELECT ?")) {
			DatabaseException unnamed = Assertions.assertThrows(DatabaseException.class,
					() -> PreparedStatementBinder.withDefaultConfiguration().bindParameter(context, statement, 1, value));
			Assertions.assertTrue(unnamed.getMessage().contains("parameter 1 because"), unnamed::getMessage);
			Assertions.assertTrue(unnamed.getMessage().contains(format), unnamed::getMessage);
		}
	}

	@Test
	public void testSqliteTimestampBindingLooksUpFormatOncePerStatement() {
		AtomicInteger unwraps = new AtomicInteger();
		Database db = Database.with(SqliteDateFormatFixtures.wrapped(customDateFormatSource("yyyy/MM/dd HH:mm:ss"), unwraps),
				DatabaseType.SQLITE).build();
		db.query("CREATE TABLE samples (a TEXT, b TEXT)").execute();
		String insert = "INSERT INTO samples VALUES (:a, :b)";
		Instant instant = Instant.parse("2026-11-29T10:15:30.123456789Z");
		unwraps.set(0);
		db.query(insert).bind("a", instant).bind("b", instant).execute();
		Assertions.assertEquals(1, unwraps.getAndSet(0));
		Map<String, Instant> row = Map.of("a", instant, "b", instant);
		db.query(insert).batchChunkSize(1).executeBatch(List.of(row, row, row));
		Assertions.assertEquals(1, unwraps.getAndSet(0));
		db.query(insert).bind("a", "text").bind("b", "text").execute();
		Assertions.assertEquals(0, unwraps.get());
	}

	@Test
	public void testSqliteCustomDateFormatsThatCanWriteIsoTextKeepDriverSemantics() throws Exception {
		// Each format pads milliseconds to nine digits, so Xerial's text can take the form of Pyranid's own writes. For
		// this value an unpadded hour and the day of year are two digits wide, and ZZ writes Z in a zone whose ID is UTC.
		ZoneId zone = ZoneId.systemDefault();
		LocalDateTime written = LocalDateTime.of(2024, 1, 15, 10, 45, 56, 123_000_000);
		Calendar utc = Calendar.getInstance(TimeZone.getTimeZone("UTC"));
		for (String format : List.of("yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSS", "yyyy-MM-dd'T'h:mm:ss.SSSSSSSSS",
				"yyyy-MM-D'T'HH:mm:ss.SSSSSSSSS", "yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSSZZ")) {
			boolean zoned = format.endsWith("ZZ");
			SQLiteDataSource source = customDateFormatSource(format);
			Database db = Database.with(source, DatabaseType.SQLITE).timeZone(zone).build();
			recreateTemporalTable(db);
			recreateTable(db, "pyranid_sqlite_temporal_text", "CREATE TABLE pyranid_sqlite_temporal_text (value TEXT)");
			// With a UTC calendar, Xerial writes the UTC clock time.
			for (String insert : List.of("INSERT INTO pyranid_sqlite_temporals VALUES (1, ?)", "INSERT INTO pyranid_sqlite_temporal_text VALUES (?)")) {
				try (Connection connection = source.getConnection();
						 PreparedStatement statement = connection.prepareStatement(insert)) {
					statement.setTimestamp(1, Timestamp.from(written.toInstant(ZoneOffset.UTC)), utc);
					statement.executeUpdate();
				}
			}
			Assertions.assertEquals(zoned ? "2024-01-15T10:45:56.000000123Z" : "2024-01-15T10:45:56.000000123",
					temporalQuery(db, 1).fetchObject(String.class).orElseThrow(), format);
			// Without a zone, the driver reads the clock time in the JVM zone. The database zone here is the JVM zone.
			Instant instant = zoned ? written.toInstant(ZoneOffset.UTC) : written.atZone(zone).toInstant();
			LocalDateTime local = instant.atZone(zone).toLocalDateTime();
			assertTemporalTargets(db, 1, instant, instant.atZone(zone).toOffsetDateTime(), local, zone, false);
			for (String sql : List.of("SELECT value FROM pyranid_sqlite_temporal_text", "SELECT MAX(value) FROM pyranid_sqlite_temporals"))
				assertScalarTemporalTargets(db, sql, local, zone);
		}
	}

	@Test
	public void testSqliteDefaultDateFormatReadsCharacterScalarsStrictly() {
		// Xerial reports its default format whether or not one is configured. Either way, scalar java.time reads of a
		// TEXT column or an expression keep the strict ISO rules.
		for (String format : new String[]{null, "yyyy-MM-dd HH:mm:ss.SSS"}) {
			SQLiteConfig config = new SQLiteConfig();
			if (format != null) config.setDateStringFormat(format);
			SQLiteDataSource source = new SQLiteDataSource(config);
			source.setUrl("jdbc:sqlite:" + this.tempDir.resolve("default-" + UUID.randomUUID() + ".db"));
			Database db = Database.with(source, DatabaseType.SQLITE).timeZone(ZoneOffset.UTC).build();
			recreateTemporalTable(db);
			recreateTable(db, "pyranid_sqlite_temporal_text", "CREATE TABLE pyranid_sqlite_temporal_text (id INTEGER PRIMARY KEY, value TEXT)");
			List<String> texts = List.of("2024-02-30 12:34:56.123", "2024-03-10 13:30:00.123 trailing",
					"2024-03-10 13:30:00.123456789", "2024-11-03 22:30:00.123+05:00");
			for (int id = 1; id <= texts.size(); id++) {
				insertTemporal(db, id, texts.get(id - 1));
				db.query("INSERT INTO pyranid_sqlite_temporal_text VALUES (:id, :value)").bind("id", id).bind("value", texts.get(id - 1)).execute();
			}
			for (String sql : List.of("SELECT value FROM pyranid_sqlite_temporal_text WHERE id = :id",
					"SELECT MAX(value) FROM pyranid_sqlite_temporals WHERE id = :id",
					"SELECT COALESCE(value, '') FROM pyranid_sqlite_temporals WHERE id = :id")) {
				for (int id : new int[]{1, 2})
					for (Class<?> target : List.of(LocalDate.class, LocalTime.class, LocalDateTime.class, Instant.class,
							OffsetDateTime.class, ZonedDateTime.class))
						Assertions.assertThrows(DatabaseException.class, () -> db.query(sql).bind("id", id).fetchObject(target),
								format + ": " + sql + " " + id + " -> " + target.getSimpleName());
				// The driver would read nine fractional digits as milliseconds, rolling the date over.
				Assertions.assertEquals(LocalDate.of(2024, 3, 10), db.query(sql).bind("id", 3).fetchObject(LocalDate.class).orElseThrow(), sql);
				Assertions.assertThrows(DatabaseException.class, () -> db.query(sql).bind("id", 3).fetchObject(LocalTime.class), sql);
				Assertions.assertEquals(ZoneOffset.ofHours(5),
						db.query(sql).bind("id", 4).fetchObject(ZonedDateTime.class).orElseThrow().getZone(), sql);
			}
		}
	}

	@Test
	public void testSharedMapperLooksUpEachResultsSqliteDateFormat() throws Exception {
		// One mapper remembers one cursor's format. Each new result looks up its own connection's format.
		ResultSetMapper shared = ResultSetMapper.withPlanCachingEnabled(true).build();
		SQLiteDataSource slashSource = customDateFormatSource("yyyy/MM/dd HH:mm:ss");
		Database slash = Database.with(slashSource, DatabaseType.SQLITE).timeZone(ZoneOffset.UTC).resultSetMapper(shared).build();
		Database standard = Database.with(dataSource(), DatabaseType.SQLITE).timeZone(ZoneOffset.UTC).resultSetMapper(shared).build();
		LocalDateTime local = LocalDateTime.of(2024, 11, 3, 13, 30);
		for (Database db : List.of(slash, standard))
			recreateTable(db, "pyranid_sqlite_temporal_text", "CREATE TABLE pyranid_sqlite_temporal_text (value TEXT)");
		try (Connection connection = slashSource.getConnection();
				 PreparedStatement statement = connection.prepareStatement("INSERT INTO pyranid_sqlite_temporal_text VALUES (?)")) {
			statement.setTimestamp(1, Timestamp.valueOf(local));
			statement.executeUpdate();
		}
		standard.query("INSERT INTO pyranid_sqlite_temporal_text VALUES (:value)").bind("value", "2024-02-30 12:34:56.123").execute();
		for (int round = 0; round < 2; round++) {
			Assertions.assertEquals(local, slash.query("SELECT value FROM pyranid_sqlite_temporal_text")
					.fetchObject(LocalDateTime.class).orElseThrow());
			Assertions.assertEquals(local.toLocalDate(), slash.query("SELECT value FROM pyranid_sqlite_temporal_text")
					.fetchObject(LocalDate.class).orElseThrow());
			// These targets read the format the mapper looked up for the result, so a stale format would show here.
			for (Class<?> target : List.of(LocalDateTime.class, LocalDate.class, LocalTime.class))
				Assertions.assertThrows(DatabaseException.class, () -> standard.query("SELECT value FROM pyranid_sqlite_temporal_text")
						.fetchObject(target), target.getSimpleName());
		}
	}

	@Test
	public void testXerialWritesPyranidsTimestampFormOnlyUnderFormatsFoundAbleTo() {
		// Pyranid reads its own timestamp text as ISO-8601 only under a format it finds unable to write that form.
		// Check that finding against Xerial's own printer, over generated formats, instants, zones and locales.
		Pattern bound = Pattern.compile("[+-]?\\d{4,}-\\d{2}-\\d{2}T\\d{2}:\\d{2}:\\d{2}\\.\\d{9}Z?");
		List<String> fields = List.of("yyyy", "yy", "y", "yyyyy", "M", "MM", "MMM", "d", "dd", "D", "DD", "DDD", "H", "HH",
				"h", "hh", "k", "K", "m", "mm", "s", "ss", "S", "SS", "SSS", "SSSSSS", "SSSSSSSSS", "X", "XX", "XXX", "Z", "ZZ",
				"ZZZ", "z", "a", "E", "w", "W", "F", "G", "-", "'T'", ":", ".", " ", "/", "'Z'", "'000000'", "'0'", "''", "+",
				"'xx'", "yyyyyy");
		List<Date> instants = new ArrayList<>();
		for (String instant : List.of("2024-11-23T13:45:56.789Z", "2024-01-02T03:04:05.006Z", "2024-02-14T22:45:56.045Z",
				"2024-11-23T10:45:56.789Z", "2024-01-15T00:00:00.000Z", "2024-12-31T23:59:59.999Z", "+12345-06-07T08:09:10.011Z",
				"0099-05-05T05:05:05.005Z", "+12345678-11-29T22:45:56.789Z", "+123456789-12-23T13:45:56.789Z"))
			instants.add(Date.from(Instant.parse(instant)));
		Random random = new Random(20261205L);
		for (int i = 0; i < 24; i++) instants.add(new Date(random.nextLong(-62135596800000L, 400000000000000L)));
		List<TimeZone> zones = List.of(TimeZone.getTimeZone("UTC"), TimeZone.getTimeZone("Etc/UTC"),
				TimeZone.getTimeZone("America/New_York"), TimeZone.getTimeZone("Asia/Kolkata"));
		// Dzongkha's short name for December is "12", and Estonian's short name for Tuesday is "T".
		List<Locale> locales = List.of(Locale.ROOT, Locale.forLanguageTag("ar-EG"), Locale.forLanguageTag("dz"),
				Locale.forLanguageTag("et"));
		// Formats that write the form for some of these instants, then mutations of Pyranid's own pattern.
		Set<String> formats = new LinkedHashSet<>(List.of("yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSSZZ", "yyyy-dd-MM'T'HH:mm:ss.SSSSSSSSSZZ",
				"yyyy-MM-dd'T'h:mm:ss.SSSSSSSSSX", "yyyy-MM-dd'T'h:mm:s.SSSSSSSSS", "yyyy-MM-D'T'HH:mm:ss.SSSSSSSSS",
				"yyyy-MM-DD'T'HH:mm:s.SSSSSSSSS", "yyyy-M-dd'T'h:mm:ss.SSSSSSSSS", "yyyyy-MM-dd'T'HH:mm:ss.SSSS'x'yyyy",
				"yyyy-MM-dd'T'HH:mm:ss.SSS'000000'", "yyyy-MM-dd'T'kk:mm:ss.SSSSSSSSSXX", "yyyy-MMM-dd'T'HH:mm:ss.SSSSSSSSS",
				"yyyy-MM-ddEHH:mm:ss.SSSSSSSSS", "'xxxx'yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSS", "'xxxx'yyyyy-MM-dd'T'HH:mm:ss.SSSSSSSSS",
				"Xyyyy-MM-dd'T'HH:mm:ss.SSSSSSSSS", "ZZZyyyy-MM-dd'T'HH:mm:ss.SSSSSSSSS", "EEEyyyy-MM-dd'T'HH:mm:ss.SSSSSSSSS"));
		while (formats.size() < 1500) {
			List<String> parts = new ArrayList<>(List.of("yyyy", "-", "MM", "-", "dd", "'T'", "HH", ":", "mm", ":", "ss", ".", "SSSSSSSSS"));
			for (int edits = 1 + random.nextInt(2); edits > 0; edits--) {
				int at = random.nextInt(parts.size());
				String part = fields.get(random.nextInt(fields.size()));
				switch (random.nextInt(3)) {
					case 0 -> parts.set(at, part);
					case 1 -> parts.add(at, part);
					default -> parts.remove(at);
				}
			}
			formats.add(String.join("", parts));
		}
		int written = 0;
		for (String format : formats) {
			boolean writes = false;
			for (TimeZone zone : zones)
				for (Locale locale : locales) {
					FastDateFormat printer;
					try {
						printer = FastDateFormat.getInstance(format, zone, locale);
					} catch (IllegalArgumentException rejected) {
						continue;
					}
					for (Date instant : instants) {
						String text;
						try {
							text = printer.format(instant);
						} catch (RuntimeException unprintable) {
							continue;
						}
						writes |= bound.matcher(text).matches();
					}
				}
			if (writes) {
				written++;
				Assertions.assertTrue(SqliteTimestampText.mayBeWrittenUnder(format), format);
			}
		}
		Assertions.assertTrue(written >= 50 && written <= formats.size() - 50, "sweep must cover both outcomes: " + written);
	}

	@Test
	public void testSqliteStrictScalarTextReadsLookUpTheDateFormatOncePerResult() throws Exception {
		LocalDateTime local = LocalDateTime.parse("2026-11-29T10:15:30.123456789");
		for (String format : new String[]{null, "yyyy/MM/dd HH:mm:ss"}) {
			SQLiteConfig config = new SQLiteConfig();
			if (format != null) {
				config.setDateClass("TEXT");
				config.setDateStringFormat(format);
			}
			SQLiteDataSource nativeSource = new SQLiteDataSource(config);
			nativeSource.setUrl("jdbc:sqlite:" + this.tempDir.resolve("lookups-" + UUID.randomUUID() + ".db"));
			AtomicInteger unwraps = new AtomicInteger();
			Database db = Database.with(SqliteDateFormatFixtures.wrapped(nativeSource, unwraps), DatabaseType.SQLITE).build();
			recreateTable(db, "pyranid_sqlite_temporal_text", "CREATE TABLE pyranid_sqlite_temporal_text (id INTEGER PRIMARY KEY, value TEXT)");
			for (int id = 1; id <= 20; id++)
				db.query("INSERT INTO pyranid_sqlite_temporal_text VALUES (:id, :value)").bind("id", id).bind("value", local.plusDays(id)).execute();
			unwraps.set(0);
			Assertions.assertEquals(local.plusDays(1), db.query("SELECT value FROM pyranid_sqlite_temporal_text WHERE id = 1")
					.fetchObject(LocalDateTime.class).orElseThrow());
			int oneRow = unwraps.getAndSet(0);
			Assertions.assertTrue(oneRow > 0, "the strict text path must check for a custom format");
			Assertions.assertEquals(20, db.query("SELECT value FROM pyranid_sqlite_temporal_text ORDER BY id")
					.fetchList(LocalDateTime.class).size());
			Assertions.assertEquals(oneRow, unwraps.get(), "twenty rows must share one format lookup");
			if (format == null) continue;
			// Text in the custom format takes the driver path, which, as in 4.9, looks the format up again for each row.
			recreateTable(db, "pyranid_sqlite_driver_text", "CREATE TABLE pyranid_sqlite_driver_text (id INTEGER PRIMARY KEY, value TEXT)");
			List<LocalDateTime> expected = new ArrayList<>();
			try (Connection connection = nativeSource.getConnection();
					 PreparedStatement statement = connection.prepareStatement("INSERT INTO pyranid_sqlite_driver_text VALUES (?, ?)")) {
				for (int id = 1; id <= 20; id++) {
					expected.add(LocalDateTime.of(2024, 11, 3, 13, 30).plusDays(id));
					statement.setInt(1, id);
					statement.setTimestamp(2, Timestamp.valueOf(expected.get(id - 1)));
					statement.executeUpdate();
				}
			}
			unwraps.set(0);
			Assertions.assertEquals(expected, db.query("SELECT value FROM pyranid_sqlite_driver_text ORDER BY id")
					.fetchList(LocalDateTime.class));
			Assertions.assertTrue(unwraps.get() <= 21 * oneRow, "twenty driver-path rows: " + unwraps.get());
		}
	}

	@Test
	public void testSqliteDateFormatReflectionPreservesTargetFailuresWithoutClosingBorrowedConnection() throws Exception {
		try (SqliteDateFormatFixtures.FailingConfigConnection connection = new SqliteDateFormatFixtures.FailingConfigConnection()) {
			try {
				Assertions.assertEquals("yyyy-MM-dd HH:mm:ss.SSS",
						SqliteDialect.configuredDateStringFormat(SqliteDateFormatFixtures.borrowedResultSet(connection)));
				for (Throwable failure : new Throwable[]{new SQLException("rollback", "40001"),
						new IllegalStateException("config failed"), new AssertionError("fatal"),
						new SQLFeatureNotSupportedException("cancelled", new InterruptedException("cancelled"))}) {
					connection.failure = failure;
					Assertions.assertSame(failure, Assertions.assertThrows(Throwable.class,
							() -> SqliteDialect.configuredDateStringFormat(SqliteDateFormatFixtures.borrowedResultSet(connection))));
					Assertions.assertFalse(connection.isClosed());
				}
				connection.failure = new UnsupportedOperationException("optional config unavailable");
				Assertions.assertNull(SqliteDialect.configuredDateStringFormat(SqliteDateFormatFixtures.borrowedResultSet(connection)));
				connection.failure.addSuppressed(new SQLException("rollback", "40001"));
				Assertions.assertSame(connection.failure, Assertions.assertThrows(UnsupportedOperationException.class,
						() -> SqliteDialect.configuredDateStringFormat(SqliteDateFormatFixtures.borrowedResultSet(connection))));
				Assertions.assertFalse(connection.isClosed());
			} finally {
				connection.failure = null;
			}
		}
	}

	private Database temporalDatabase(ZoneId zone, boolean cached) {
		return Database.with(dataSource(), DatabaseType.SQLITE).timeZone(zone)
				.resultSetMapper(ResultSetMapper.withPlanCachingEnabled(cached).build()).build();
	}

	private void recreateTemporalTable(Database db) {
		recreateTable(db, "pyranid_sqlite_temporals", "CREATE TABLE pyranid_sqlite_temporals (id INTEGER PRIMARY KEY, value TIMESTAMP)");
	}

	private void insertTemporal(Database db, int id, Object value) {
		db.query("INSERT INTO pyranid_sqlite_temporals VALUES (:id, :value)").bind("id", id).bind("value", value).execute();
	}

	private Query temporalQuery(Database db, int id) {
		return db.query("SELECT value FROM pyranid_sqlite_temporals WHERE id = :id").bind("id", id);
	}

	@Test
	void mapReadersFollowTheCurrentStorageClassThroughDirectAndWrappedCursors() {
		DataSource source = dataSource();
		Database setup = Database.with(source, DatabaseType.SQLITE).build();
		setup.query("CREATE TABLE map_storage (id INTEGER PRIMARY KEY, stamp DATETIME, v)").execute();
		setup.query("""
				INSERT INTO map_storage VALUES
					(1, '2026-03-04 05:06:07', 1), (2, x'11', 2.5), (3, NULL, 'text'),
					(4, '2026-03-04 05:06:07', x'12'), (5, '2026-03-04 05:06:07', NULL)
				""").execute();

		for (DataSource dataSource : List.of(source, SqliteDateFormatFixtures.wrapped(source, new AtomicInteger()))) {
			Database db = Database.with(dataSource, DatabaseType.SQLITE)
					.resultSetMapper(ResultSetMapper.withPlanCachingEnabled(true).detachLobValues(true).maxLobBytes(1L).build())
					.build();
			List<Map<String, Object>> rows = db.query("SELECT stamp, v FROM map_storage ORDER BY id").fetchList(Query.mapRowType());
			LocalDateTime stamp = LocalDateTime.of(2026, 3, 4, 5, 6, 7);
			Assertions.assertEquals(Map.of("stamp", stamp, "v", 1), rows.get(0));
			Assertions.assertArrayEquals(new byte[]{0x11}, (byte[]) rows.get(1).get("stamp"));
			Assertions.assertEquals(2.5, rows.get(1).get("v"));
			Assertions.assertNull(rows.get(2).get("stamp"));
			Assertions.assertEquals("text", rows.get(2).get("v"));
			Assertions.assertEquals(stamp, rows.get(3).get("stamp"));
			Assertions.assertArrayEquals(new byte[]{0x12}, (byte[]) rows.get(3).get("v"));
			Assertions.assertTrue(rows.get(4).containsKey("v"));
			Assertions.assertNull(rows.get(4).get("v"));

			var limit = Assertions.assertThrows(DatabaseException.class,
					() -> db.query("SELECT 1 AS v UNION ALL SELECT x'0102'").fetchList(Query.mapRowType()));
			Assertions.assertTrue(limit.getMessage().contains("exceeds configured materialization limit"));
			var duplicate = Assertions.assertThrows(DatabaseException.class,
					() -> db.query("SELECT stamp AS V, v FROM map_storage").fetchList(Query.mapRowType()));
			Assertions.assertTrue(duplicate.getMessage().contains("Duplicate column label 'v' (normalized from 'V' and 'v')"));
			var firstColumnFailure = Assertions.assertThrows(DatabaseException.class,
					() -> db.query("SELECT x'0102' AS V, 2 AS v").fetchList(Query.mapRowType()));
			Assertions.assertTrue(firstColumnFailure.getMessage().contains("exceeds configured materialization limit"));
		}
	}

	@Test
	void mapReadersPreserveIntegerWidthsAndDistinguishNullFromBlob() {
		DataSource source = dataSource();
		String query = """
				WITH data(id, n, v) AS (VALUES (1, 2147483647, NULL), (2, 2147483648, x'0102'))
				SELECT n, v FROM data ORDER BY id
				""";
		for (boolean cached : List.of(true, false)) {
			Database db = Database.with(source, DatabaseType.SQLITE)
					.resultSetMapper(ResultSetMapper.withPlanCachingEnabled(cached).detachLobValues(true).maxLobBytes(2L).build())
					.build();
			Database limited = Database.with(source, DatabaseType.SQLITE)
					.resultSetMapper(ResultSetMapper.withPlanCachingEnabled(cached).detachLobValues(true).maxLobBytes(1L).build())
					.build();
			for (boolean nullFirst : List.of(true, false)) {
				String sql = query + (nullFirst ? "ASC" : "DESC");
				List<Map<String, Object>> rows = db.query(sql).fetchList(Query.mapRowType());
				Assertions.assertEquals(2, rows.size());
				Map<String, Object> small = rows.get(nullFirst ? 0 : 1);
				Map<String, Object> large = rows.get(nullFirst ? 1 : 0);
				Assertions.assertEquals(Integer.MAX_VALUE, small.get("n"));
				Assertions.assertTrue(small.containsKey("v"));
				Assertions.assertNull(small.get("v"));
				Assertions.assertEquals(2147483648L, large.get("n"));
				Assertions.assertArrayEquals(new byte[]{1, 2}, Assertions.assertInstanceOf(byte[].class, large.get("v")));
				var failure = Assertions.assertThrows(DatabaseException.class, () -> limited.query(sql).fetchList(Query.mapRowType()));
				Assertions.assertTrue(failure.getMessage().contains("exceeds configured materialization limit"));
			}
		}
	}

	@Test
	void mapReadersAndLabelsFollowChangesToNativeMetadata() throws SQLException {
		DataSource source = dataSource();
		Database setup = Database.with(source, DatabaseType.SQLITE).build();
		String timestamp = "2026-03-04T05:06:07Z";
		setup.query("CREATE TABLE map_declarations (plain TEXT, zoned TIMESTAMPTZ)").execute();
		setup.query("INSERT INTO map_declarations VALUES (:v, :v)").bind("v", timestamp).execute();
		try (Connection connection = source.getConnection(); var statement = connection.createStatement();
				 ResultSet declarations = statement.executeQuery("SELECT zoned AS Zoned_Value FROM map_declarations")) {
			Assertions.assertTrue(declarations.next());
			ResultSetMetaData zoned = declarations.getMetaData();
			Assertions.assertEquals(Types.VARCHAR, zoned.getColumnType(1));
			Assertions.assertEquals("TIMESTAMPTZ", zoned.getColumnTypeName(1));
			// Simulate a metadata decorator that changes the declaration for the next row of one cursor.
			var delegate = new DefaultResultSetMapper(ResultSetMapper.withPlanCachingEnabled(true));
			var mapper = new DefaultResultSetMapper(ResultSetMapper.withPlanCachingEnabled(true)) {
				int row;

				@Override
				protected <T> Map<String, Object> mapResultSetToMap(StatementContext<T> context, ResultSet rows,
						ResultSetMetaData metadata) throws SQLException {
					Assertions.assertEquals(Types.VARCHAR, metadata.getColumnType(1));
					return delegate.mapResultSetToMap(context, rows, ++this.row == 2 ? zoned : metadata);
				}
			};
			Database db = Database.with(source, DatabaseType.SQLITE).resultSetMapper(mapper).build();
			List<Map<String, Object>> rows = db.query("SELECT plain AS v FROM map_declarations UNION ALL SELECT plain FROM map_declarations")
					.fetchList(Query.mapRowType());
			Assertions.assertEquals(Map.of("v", timestamp), rows.get(0));
			Assertions.assertEquals(Map.of("zoned_value", OffsetDateTime.parse(timestamp)), rows.get(1));
		}
	}

	@Test
	void mapLabelsFollowTheMapperUsedForEachRow() {
		var root = new DefaultResultSetMapper(ResultSetMapper.withNormalizationLocale(Locale.ROOT));
		var turkish = new DefaultResultSetMapper(ResultSetMapper.withNormalizationLocale(Locale.forLanguageTag("tr")));
		var alternating = new DefaultResultSetMapper(ResultSetMapper.withPlanCachingEnabled(true)) {
			int row;

			@Override
			protected <T> Map<String, Object> mapResultSetToMap(StatementContext<T> context, ResultSet rows,
					ResultSetMetaData metadata) throws SQLException {
				return (++this.row % 2 == 1 ? root : turkish).mapResultSetToMap(context, rows, metadata);
			}
		};
		var source = dataSource();
		String sql = "SELECT 1 AS \"\u0130\" UNION ALL SELECT 2 UNION ALL SELECT 3";
		var db = Database.with(source, DatabaseType.SQLITE).resultSetMapper(alternating).build();
		Assertions.assertEquals(List.of(Map.of("i\u0307", 1), Map.of("i", 2), Map.of("i\u0307", 3)),
				db.query(sql).fetchList(Query.mapRowType()));

		var custom = new DefaultResultSetMapper(ResultSetMapper.withPlanCachingEnabled(true)) {
			int calls;

			@Override
			protected String normalizeColumnLabel(String label) {
				return label + ++this.calls;
			}
		};
		var customDb = Database.with(source, DatabaseType.SQLITE).resultSetMapper(custom).build();
		Assertions.assertEquals(List.of(Map.of("\u01301", 1), Map.of("\u01302", 2), Map.of("\u01303", 3)),
				customDb.query(sql).fetchList(Query.mapRowType()));
	}

	private SQLiteDataSource customDateFormatSource(String format) {
		SQLiteConfig config = new SQLiteConfig();
		config.setDateClass("TEXT");
		config.setDateStringFormat(format);
		SQLiteDataSource source = new SQLiteDataSource(config);
		source.setUrl("jdbc:sqlite:" + this.tempDir.resolve("custom-" + UUID.randomUUID() + ".db"));
		return source;
	}

	private static <T> T driverReading(DataSource source, String sql, Class<T> type) throws SQLException {
		try (Connection connection = source.getConnection();
				 PreparedStatement statement = connection.prepareStatement(sql);
				 ResultSet resultSet = statement.executeQuery()) {
			Assertions.assertTrue(resultSet.next(), sql);
			return resultSet.getObject(1, type);
		}
	}

	private void assertScalarTemporalTargets(Database db, String sql, LocalDateTime local, ZoneId zone) {
		Instant instant = local.atZone(zone).toInstant();
		Assertions.assertEquals(local, db.query(sql).fetchObject(LocalDateTime.class).orElseThrow(), sql);
		Assertions.assertEquals(local.toLocalDate(), db.query(sql).fetchObject(LocalDate.class).orElseThrow(), sql);
		Assertions.assertEquals(instant, db.query(sql).fetchObject(Instant.class).orElseThrow(), sql);
		Assertions.assertEquals(instant.atZone(zone).toOffsetDateTime(), db.query(sql).fetchObject(OffsetDateTime.class).orElseThrow(), sql);
		Assertions.assertEquals(instant.atZone(zone), db.query(sql).fetchObject(ZonedDateTime.class).orElseThrow(), sql);
		Assertions.assertEquals(Timestamp.from(instant), db.query(sql).fetchObject(Timestamp.class).orElseThrow(), sql);
	}

	private void assertTemporalTargets(Database db, int id, Instant instant, OffsetDateTime offset,
			LocalDateTime local, ZoneId zone, boolean offsetBearing) {
		Assertions.assertEquals(instant, temporalQuery(db, id).fetchObject(Instant.class).orElseThrow());
		Assertions.assertEquals(instant, temporalQuery(db, id).fetchObject(InstantRow.class).orElseThrow().value());
		Assertions.assertEquals(instant, temporalQuery(db, id).fetchObject(InstantBean.class).orElseThrow().getValue());
		Assertions.assertEquals(offset, temporalQuery(db, id).fetchObject(OffsetDateTime.class).orElseThrow());
		Assertions.assertEquals(offset, temporalQuery(db, id).fetchObject(OffsetRow.class).orElseThrow().value());
		Assertions.assertEquals(offset, temporalQuery(db, id).fetchObject(OffsetBean.class).orElseThrow().getValue());
		Assertions.assertEquals(local, temporalQuery(db, id).fetchObject(LocalDateTime.class).orElseThrow());
		Assertions.assertEquals(local, temporalQuery(db, id).fetchObject(LocalTimestampRow.class).orElseThrow().value());
		Assertions.assertEquals(local, temporalQuery(db, id).fetchObject(LocalTimestampBean.class).orElseThrow().getValue());
		Assertions.assertEquals(local.toLocalDate(), temporalQuery(db, id).fetchObject(LocalDate.class).orElseThrow());
		Assertions.assertEquals(local.toLocalDate(), temporalQuery(db, id).fetchObject(LocalDateRow.class).orElseThrow().value());
		Assertions.assertEquals(local.toLocalDate(), temporalQuery(db, id).fetchObject(LocalDateBean.class).orElseThrow().getValue());
		Assertions.assertEquals(java.sql.Date.valueOf(local.toLocalDate()), temporalQuery(db, id).fetchObject(java.sql.Date.class).orElseThrow());
		Assertions.assertEquals(java.sql.Date.valueOf(local.toLocalDate()), temporalQuery(db, id).fetchObject(SqlDateRow.class).orElseThrow().value());
		Assertions.assertEquals(java.sql.Date.valueOf(local.toLocalDate()), temporalQuery(db, id).fetchObject(SqlDateBean.class).orElseThrow().getValue());
		Assertions.assertEquals(offsetBearing ? Timestamp.from(instant) : Timestamp.from(local.atZone(db.getTimeZone()).toInstant()), temporalQuery(db, id).fetchObject(Timestamp.class).orElseThrow());
		Assertions.assertEquals(offsetBearing ? Timestamp.from(instant) : Timestamp.from(local.atZone(db.getTimeZone()).toInstant()), temporalQuery(db, id).fetchObject(TimestampRow.class).orElseThrow().value());
		Assertions.assertEquals(offsetBearing ? Timestamp.from(instant) : Timestamp.from(local.atZone(db.getTimeZone()).toInstant()), temporalQuery(db, id).fetchObject(TimestampBean.class).orElseThrow().getValue());
		Assertions.assertEquals(instant.atZone(zone), temporalQuery(db, id).fetchObject(ZonedDateTime.class).orElseThrow());
		Assertions.assertEquals(instant.atZone(zone), temporalQuery(db, id).fetchObject(ZonedRow.class).orElseThrow().value());
		Assertions.assertEquals(instant.atZone(zone), temporalQuery(db, id).fetchObject(ZonedBean.class).orElseThrow().getValue());
		Assertions.assertEquals(Date.from(instant), temporalQuery(db, id).fetchObject(Date.class).orElseThrow());
		Assertions.assertEquals(Date.from(instant), temporalQuery(db, id).fetchObject(DateRow.class).orElseThrow().value());
		Assertions.assertEquals(Date.from(instant), temporalQuery(db, id).fetchObject(DateBean.class).orElseThrow().getValue());
	}

	@NonNull
	@Override
	protected DataSource dataSource() {
		return new DriverManagerDataSource("jdbc:sqlite:" + this.tempDir.resolve("pyranid.db"), null, null);
	}

	@NonNull
	@Override
	protected DatabaseType expectedDatabaseType() {
		return DatabaseType.SQLITE;
	}

	@NonNull
	@Override
	protected DialectProfile dialectProfile() {
		return new DialectProfile() {
			@NonNull
			@Override
			String autoIncrementPrimaryKey(@NonNull String columnName) {
				return columnName + " INTEGER PRIMARY KEY AUTOINCREMENT";
			}
		};
	}

	@NonNull
	@Override
	protected CapabilityFlags capabilityFlags() {
		return CapabilityFlags.builder()
				.supportsReadOnlyTransactions(false)
				.build();
	}

	public record StorageRow(Object stamp, byte[] payload) {}

	public static final class StorageBean {
		private Object stamp;
		private byte[] payload;
		public Object getStamp() { return this.stamp; }
		public void setStamp(Object stamp) { this.stamp = stamp; }
		public byte[] getPayload() { return this.payload; }
		public void setPayload(byte[] payload) { this.payload = payload; }
	}

	@Test
	void recordAndBeanReadersFollowEachRowsStorageClasses() {
		DataSource source = dataSource();
		Database setup = Database.with(source, DatabaseType.SQLITE).build();
		setup.query("CREATE TABLE row_storage (id INTEGER PRIMARY KEY, stamp DATETIME, payload)").execute();
		setup.query("INSERT INTO row_storage VALUES (1, '2026-03-04 05:06:07', NULL), (2, x'11', x'12')").execute();
		LocalDateTime stamp = LocalDateTime.of(2026, 3, 4, 5, 6, 7);
		for (boolean cached : List.of(true, false)) {
			Database db = Database.with(source, DatabaseType.SQLITE)
					.resultSetMapper(ResultSetMapper.withPlanCachingEnabled(cached).maxLobBytes(1L).build()).build();
			for (boolean textFirst : List.of(true, false)) {
				String order = textFirst ? " ASC" : " DESC";
				Query query = db.query("SELECT stamp, payload FROM row_storage ORDER BY id" + order);
				List<StorageRow> records = query.fetchList(StorageRow.class);
				List<StorageRow> beans = query.fetchList(StorageBean.class).stream()
						.map(bean -> new StorageRow(bean.getStamp(), bean.getPayload())).toList();
				for (List<StorageRow> rows : List.of(records, beans)) {
					StorageRow text = rows.get(textFirst ? 0 : 1);
					StorageRow blob = rows.get(textFirst ? 1 : 0);
					Assertions.assertEquals(stamp, text.stamp());
					Assertions.assertNull(text.payload());
					Assertions.assertArrayEquals(new byte[]{0x11}, Assertions.assertInstanceOf(byte[].class, blob.stamp()));
					Assertions.assertArrayEquals(new byte[]{0x12}, blob.payload());
				}

				Query oversized = db.query("SELECT CASE WHEN id = 2 THEN x'0102' END AS payload FROM row_storage ORDER BY id" + order);
				for (Class<?> type : List.of(StorageRow.class, StorageBean.class)) {
					DatabaseException limit = Assertions.assertThrows(DatabaseException.class, () -> oversized.fetchList(type));
					Assertions.assertTrue(limit.getMessage().contains("exceeds configured materialization limit"));
				}
			}
		}
	}
}
