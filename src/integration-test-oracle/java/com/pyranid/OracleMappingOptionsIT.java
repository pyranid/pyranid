/*
 * Copyright 2015-2022 Transmogrify LLC, 2022-2026 Revetware LLC.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may obtain a copy at https://www.apache.org/licenses/LICENSE-2.0
 */
package com.pyranid;

import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.oracle.OracleContainer;
import org.testcontainers.utility.DockerImageName;

import java.math.BigDecimal;
import java.sql.Array;
import java.sql.Blob;
import java.sql.Clob;
import java.sql.Connection;
import java.sql.NClob;
import java.sql.SQLData;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLInput;
import java.sql.SQLOutput;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
public class OracleMappingOptionsIT {
	@Container private static final OracleContainer ORACLE = new OracleContainer(DockerImageName.parse(
			System.getProperty("oracle.integration.image", "gvenzl/oracle-free:23-slim-faststart"))
			.asCompatibleSubstituteFor("gvenzl/oracle-free")).withUsername("pyranid").withPassword("pyranid");
	public record ObjectRow(Object value) {}
	public record Id(Integer id) {}

	public static final class MappedDocument implements SQLData {
		private static final String SQL_TYPE = "PYRANID.PYRANID_MAPPED_DOCUMENT";
		private static final AtomicInteger reads = new AtomicInteger();
		private Clob body;

		@Override public String getSQLTypeName() { return SQL_TYPE; }
		@Override public void readSQL(SQLInput input, String type) throws SQLException {
			reads.incrementAndGet();
			this.body = input.readClob();
		}
		@Override public void writeSQL(SQLOutput output) throws SQLException { output.writeClob(this.body); }
		public Clob getBody() { return this.body; }
	}

	@Test
	void registeredSqlDataRunsOnlyForAnExplicitDriverConnection() throws SQLException {
		Database setup = database(true, false, 16L, 16L);
		dropTypes(setup, "pyranid_mapped_document");
		try {
			setup.query("CREATE TYPE pyranid_mapped_document AS OBJECT (content_text CLOB)").execute();
			var source = new oracle.jdbc.pool.OracleDataSource() {
				@Override public Connection getConnection() throws SQLException {
					Connection connection = super.getConnection();
					var types = new HashMap<>(connection.getTypeMap());
					types.put(MappedDocument.SQL_TYPE, MappedDocument.class);
					connection.setTypeMap(types);
					return connection;
				}
			};
			source.setURL(ORACLE.getJdbcUrl());
			source.setUser(ORACLE.getUsername());
			source.setPassword(ORACLE.getPassword());
			Database database = Database.with(source, DatabaseType.ORACLE).build();
			String sql = "SELECT pyranid_mapped_document(TO_CLOB('hello')) FROM dual";
			MappedDocument.reads.set(0);
			assertEquals(1, database.query("SELECT 1 FROM dual").fetchObject(Integer.class).orElseThrow());
			assertTrue(database.query(sql + " WHERE 1 = 0").fetchObject(Object.class).isEmpty());
			assertEquals(1, database.query("SELECT 1 FROM dual").<Integer>fetchObject(
					row -> Optional.of(row.resultSet().getInt(1))).orElseThrow());
			assertThrows(DatabaseException.class, () -> database.query(sql).fetchObject(Object.class));
			assertEquals(0, MappedDocument.reads.get());
			assertThrows(DatabaseException.class, () -> database.useRawConnection(connection -> {
				try (var statement = connection.prepareStatement(sql); var rows = statement.executeQuery()) {
					assertTrue(rows.next());
					return Optional.of(rows.getObject(1));
				}
			}));
			assertEquals(0, MappedDocument.reads.get());
			String body = database.useRawConnection(oracle.jdbc.OracleConnection.class, connection -> {
				try (var statement = connection.prepareStatement(sql); var rows = statement.executeQuery()) {
					assertTrue(rows.next());
					Clob clob = assertInstanceOf(MappedDocument.class, rows.getObject(1)).getBody();
					try { return Optional.of(clob.getSubString(1L, 5)); }
					finally { clob.free(); }
				}
			}).orElseThrow();
			assertEquals("hello", body);
			assertEquals(1, MappedDocument.reads.get());
		} finally {
			dropTypes(setup, "pyranid_mapped_document");
		}
	}

	@Test
	void mappedLocatorsRetainStandardDataAccessWithoutTheDriverConnection() {
		Database database = database(true, false, 1L, 1L);
		database.transaction(() -> {
			String text = "SELECT TO_CLOB('hello') AS value FROM dual";
			for (Object value : List.of(database.query(text).fetchObject(Clob.class).orElseThrow(),
					database.query(text).fetchObject(ObjectRow.class).orElseThrow().value(),
					database.query(text).fetchObject(Query.mapRowType()).orElseThrow().get("value"))) {
				Clob clob = assertInstanceOf(Clob.class, value);
				try {
					assertFalse(clob instanceof oracle.jdbc.OracleClob);
					assertEquals("hello", clob.getSubString(1, 5));
				} finally { clob.free(); }
			}
			Blob blob = database.query("SELECT TO_BLOB(HEXTORAW('0102')) AS value FROM dual")
					.fetchObject(Blob.class).orElseThrow();
			try {
				assertFalse(blob instanceof oracle.jdbc.OracleBlob);
				assertArrayEquals(new byte[]{1, 2}, blob.getBytes(1, 2));
			} finally { blob.free(); }
			NClob nclob = database.query("SELECT TO_NCLOB('hello') AS value FROM dual")
					.fetchObject(NClob.class).orElseThrow();
			try {
				assertFalse(nclob instanceof oracle.jdbc.OracleClob);
				assertEquals("hello", nclob.getSubString(1, 5));
			} finally { nclob.free(); }
		});
	}

	@Test
	void oracleBlobClobAndNclobNativeResultsDetachAndEnforceLimitsAcrossRowShapes() {
		for (boolean cached : new boolean[]{false, true}) {
			Database database = database(cached, true, 5L, 4L);
			Database small = database(cached, true, 4L, 3L);
			Database legacy = database(cached, false, 1L, 1L);
			for (String expression : List.of("TO_CLOB('hello')", "TO_NCLOB('hello')")) {
				String sql = "SELECT " + expression + " AS value FROM dual";
				assertEquals("hello", database.query(sql).fetchObject(Object.class).orElseThrow());
				assertEquals("hello", database.query(sql).fetchObject(ObjectRow.class).orElseThrow().value());
				assertEquals("hello", database.query(sql).fetchObject(Query.mapRowType()).orElseThrow().get("value"));
				assertEquals(List.of("hello"), database.query(sql).fetchStream(Object.class, rows -> rows.toList()));
				assertInstanceOf(java.sql.Clob.class, legacy.query(sql).fetchObject(Object.class).orElseThrow());
				for (Class<?> target : List.of(Object.class, ObjectRow.class, Map.class))
					assertThrows(DatabaseException.class, () -> small.query(sql).fetchObject(target));
			}
			String binary = "SELECT TO_BLOB(HEXTORAW('0001FEFF')) AS value FROM dual";
			byte[] expected = {0, 1, (byte) 0xfe, (byte) 0xff};
			assertArrayEquals(expected, (byte[]) database.query(binary).fetchObject(Object.class).orElseThrow());
			assertArrayEquals(expected, (byte[]) database.query(binary).fetchObject(ObjectRow.class).orElseThrow().value());
			assertArrayEquals(expected, (byte[]) database.query(binary).fetchObject(Query.mapRowType()).orElseThrow().get("value"));
			assertInstanceOf(java.sql.Blob.class, legacy.query(binary).fetchObject(Object.class).orElseThrow());
			assertThrows(DatabaseException.class, () -> small.query(binary).fetchObject(Object.class));
			assertNull(database.query("SELECT TO_CLOB(NULL) AS value FROM dual").fetchObject(ObjectRow.class).orElseThrow().value());
			assertEquals(new Id(1), database.query("SELECT 1 AS id FROM dual").fetchObject(Id.class).orElseThrow());
			assertThrows(DatabaseException.class, () -> database.query("SELECT 1 AS id, 2 AS ignored FROM dual").fetchObject(Id.class));
		}
	}

	public static final class MappedPoint implements SQLData {
		private static final AtomicInteger reads = new AtomicInteger();

		@Override public String getSQLTypeName() { return "PYRANID.PYRANID_TYPE_MAP_POINT"; }
		@Override public void readSQL(SQLInput input, String type) throws SQLException {
			reads.incrementAndGet();
			input.readBigDecimal();
			input.readBigDecimal();
		}
		@Override public void writeSQL(SQLOutput output) { throw new UnsupportedOperationException(); }
	}

	public static final class XmlFactory implements oracle.jdbc.OracleDataFactory {
		private static final AtomicInteger creates = new AtomicInteger();

		@Override public oracle.jdbc.OracleData create(Object value, int type) {
			creates.incrementAndGet();
			return null;
		}
	}

	public record IdNotes(Integer id, String notes) {}

	private static String rootMessage(Throwable failure) {
		while (failure.getCause() != null) failure = failure.getCause();
		assertInstanceOf(SQLFeatureNotSupportedException.class, failure);
		return failure.getMessage();
	}

	@Test
	void registeredSqlDataLeavesTypesItCannotConvertReadable() throws SQLException {
		Database setup = database(true, false, 16L, 16L);
		String[] types = {"pyranid_type_map_point_lists", "pyranid_type_map_number_lists", "pyranid_type_map_numbers",
				"pyranid_type_map_points", "pyranid_type_map_point"};
		dropTypes(setup, types);
		try {
			setup.query("CREATE TYPE pyranid_type_map_point AS OBJECT (x NUMBER, y NUMBER)").execute();
			setup.query("CREATE TYPE pyranid_type_map_points AS TABLE OF pyranid_type_map_point").execute();
			setup.query("CREATE TYPE pyranid_type_map_numbers AS VARRAY(10) OF NUMBER").execute();
			setup.query("CREATE TYPE pyranid_type_map_number_lists AS TABLE OF pyranid_type_map_numbers").execute();
			setup.query("CREATE TYPE pyranid_type_map_point_lists AS TABLE OF pyranid_type_map_points").execute();
			var source = new oracle.jdbc.pool.OracleDataSource() {
				@Override public Connection getConnection() throws SQLException {
					Connection connection = super.getConnection();
					var types = new HashMap<>(connection.getTypeMap());
					// ojdbc also applies a key without its schema to a type in the user's schema.
					types.put("PYRANID_TYPE_MAP_POINT", MappedPoint.class);
					// ojdbc reports XMLTYPE as SQLXML and applies a map entry for it.
					types.put("SYS.XMLTYPE", XmlFactory.class);
					connection.setTypeMap(types);
					return connection;
				}
			};
			source.setURL(ORACLE.getJdbcUrl());
			source.setUser(ORACLE.getUsername());
			source.setPassword(ORACLE.getPassword());
			Database database = Database.with(source, DatabaseType.ORACLE).build();
			MappedPoint.reads.set(0);
			XmlFactory.creates.set(0);
			String sql = "SELECT 1 id, TO_CLOB('hello') notes, TO_BLOB(HEXTORAW('0102')) data,"
					+ " TIMESTAMP '2026-01-02 03:04:05 +02:00' stamp, TO_BINARY_DOUBLE(1.5) ratio,"
					+ " INTERVAL '1 02:03:04' DAY TO SECOND span, pyranid_type_map_numbers(3, 4) numbers FROM dual";
			// CLOB, BLOB, TIMESTAMP WITH TIME ZONE, BINARY_DOUBLE, INTERVAL and a NUMBER collection (R1-01).
			assertEquals(new IdNotes(1, "hello"), database.query(sql).fetchObject(IdNotes.class).orElseThrow());
			assertEquals(OffsetDateTime.of(2026, 1, 2, 3, 4, 5, 0, ZoneOffset.ofHours(2)),
					database.query("SELECT stamp FROM (" + sql + ")").fetchObject(OffsetDateTime.class).orElseThrow());
			assertEquals(1.5, database.query("SELECT ratio FROM (" + sql + ")").fetchObject(Double.class).orElseThrow());
			assertArrayEquals(new byte[]{1, 2}, database.query("SELECT data FROM (" + sql + ")").fetchObject(byte[].class).orElseThrow());
			assertArrayEquals(new Integer[]{3, 4}, database.query("SELECT numbers FROM (" + sql + ")").fetchObject(Integer[].class).orElseThrow());
			assertEquals(7, database.query(sql).fetchObject(Query.mapRowType()).orElseThrow().size());
			assertEquals(List.of(true, List.of(new BigDecimal(3), new BigDecimal(4))), database.query(sql).<List<Object>>fetchObject(row -> {
				var rows = row.resultSet();
				return Optional.of(List.of(rows.getObject("notes") instanceof Clob, List.of((Object[]) rows.getArray("numbers").getArray())));
			}).orElseThrow());

			// The mapped type, and arrays of it, still need a typed raw connection.
			String points = "SELECT pyranid_type_map_point(1, 2) point, pyranid_type_map_points(pyranid_type_map_point(1, 2)) points FROM dual";
			assertEquals("Configured JDBC type conversions require a typed raw connection for column 1 (POINT: STRUCT PYRANID.PYRANID_TYPE_MAP_POINT)",
					rootMessage(assertThrows(DatabaseException.class, () -> database.query(points).fetchObject(Query.mapRowType()))));
			String elements = "Configured JDBC type conversions require a typed raw connection for SQL ARRAY elements (STRUCT PYRANID.PYRANID_TYPE_MAP_POINT)";
			String onlyPoints = "SELECT pyranid_type_map_points(pyranid_type_map_point(1, 2)) points FROM dual";
			assertEquals(elements, rootMessage(assertThrows(DatabaseException.class, () -> database.query(onlyPoints).fetchObject(Object[].class))));
			assertEquals(elements, rootMessage(assertThrows(DatabaseException.class, () -> database.query(onlyPoints)
					.fetchObject(row -> Optional.of(row.resultSet().getArray(1).getArray())))));
			// A returned locator would read its elements with an empty type map, so it is refused rather than returning
			// structs where the driver would return MappedPoint.
			DatabaseException locator = assertThrows(DatabaseException.class, () -> database.transaction(() ->
					database.query(onlyPoints).fetchObject(Object.class)));
			assertTrue(locator.getMessage().startsWith("Unable to map JDBC ResultSet row to class java.lang.Object [statementId="),
					locator.getMessage());
			assertEquals(elements, rootMessage(locator));
			assertEquals(0, MappedPoint.reads.get());

			// Nested collections: each inner collection is checked when it is read.
			String numberLists = "SELECT pyranid_type_map_number_lists(pyranid_type_map_numbers(3, 4)) lists FROM dual";
			assertArrayEquals(new Integer[][]{{3, 4}}, database.query(numberLists).fetchObject(Integer[][].class).orElseThrow());
			assertEquals(List.of(new BigDecimal(3), new BigDecimal(4)), database.query(numberLists).<List<Object>>fetchObject(row -> {
				Array inner = (Array) ((Object[]) row.resultSet().getArray(1).getArray())[0];
				return Optional.of(List.of((Object[]) inner.getArray()));
			}).orElseThrow());
			String pointLists = "SELECT pyranid_type_map_point_lists(pyranid_type_map_points(pyranid_type_map_point(1, 2))) lists FROM dual";
			assertEquals(elements, rootMessage(assertThrows(DatabaseException.class, () -> database.query(pointLists).fetchObject(Object[][].class))));
			assertEquals(elements, rootMessage(assertThrows(DatabaseException.class, () -> database.query(pointLists).fetchObject(row -> {
				Array inner = (Array) ((Object[]) row.resultSet().getArray(1).getArray())[0];
				return Optional.of(inner.getArray());
			}))));
			// A returned locator cannot check nested elements when they are read later, so it refuses nested collections.
			assertEquals("Configured JDBC type conversions require a typed raw connection for SQL ARRAY elements (ARRAY PYRANID.PYRANID_TYPE_MAP_NUMBERS)"
							+ " of a returned java.sql.Array, which reads nested arrays without the type map; read the column as a nested Java array such as Object[][]",
					rootMessage(assertThrows(DatabaseException.class, () -> database.transaction(() -> database.query(numberLists).fetchObject(Object.class)))));
			assertEquals(0, MappedPoint.reads.get());

			// ojdbc cannot name the user-defined columns of an implicit result, so they are refused by their JDBC type alone.
			String implicit = "DECLARE c SYS_REFCURSOR; BEGIN OPEN c FOR SELECT 1 id, pyranid_type_map_point(1, 2) point,"
					+ " pyranid_type_map_numbers(3, 4) numbers, XMLTYPE('<a>1</a>') x FROM dual; DBMS_SQL.RETURN_RESULT(c); END;";
			for (int column : new int[]{2, 3, 4}) {
				String refusal = switch (column) {
					case 2 -> "column 2 (POINT: STRUCT)";
					case 3 -> "column 3 (NUMBERS: ARRAY)";
					default -> "column 4 (X: SQLXML)";
				};
				assertEquals("Configured JDBC type conversions require a typed raw connection for " + refusal,
						rootMessage(assertThrows(DatabaseException.class, () -> database.useRawConnection(connection -> {
							try (var statement = connection.createStatement()) {
								statement.execute(implicit);
								assertTrue(statement.getMoreResults());
								try (var rows = statement.getResultSet()) {
									assertTrue(rows.next());
									assertEquals(1, rows.getInt(1));
									return Optional.ofNullable(rows.getObject(column));
								}
							}
						}))));
			}
			assertEquals(0, MappedPoint.reads.get());
			assertEquals(0, XmlFactory.creates.get());

			Object read = database.useRawConnection(oracle.jdbc.OracleConnection.class, connection -> {
				try (var statement = connection.prepareStatement(onlyPoints); var rows = statement.executeQuery()) {
					assertTrue(rows.next());
					return Optional.of(((Object[]) rows.getArray(1).getArray())[0]);
				}
			}).orElseThrow();
			assertInstanceOf(MappedPoint.class, read);
			assertEquals(1, MappedPoint.reads.get());
		} finally {
			dropTypes(setup, types);
		}
	}

	// Each drop ignores only a missing type, so an earlier aborted run cannot block the next one.
	private static void dropTypes(Database database, String... types) {
		for (String type : types)
			database.query("BEGIN EXECUTE IMMEDIATE 'DROP TYPE " + type + " FORCE';"
					+ " EXCEPTION WHEN OTHERS THEN IF SQLCODE != -4043 THEN RAISE; END IF; END;").execute();
	}

	private static Database database(boolean cached, boolean detached, long characters, long bytes) {
		var source = new AbstractPortableJdbcIntegrationTests.DriverManagerDataSource(ORACLE.getJdbcUrl(), ORACLE.getUsername(), ORACLE.getPassword());
		return Database.with(source, DatabaseType.ORACLE).resultSetMapper(ResultSetMapper.withPlanCachingEnabled(cached)
				.failOnUnmappedColumns(true).detachLobValues(detached).maxLobCharacters(characters).maxLobBytes(bytes).build()).build();
	}
}
