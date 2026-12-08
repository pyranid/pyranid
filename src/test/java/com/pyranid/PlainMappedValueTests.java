/*
 * Copyright 2026 Revetware LLC.
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may obtain a copy of the License at https://www.apache.org/licenses/LICENSE-2.0
 */
package com.pyranid;

import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class PlainMappedValueTests {
	private static class Data {}
	private static final class DriverData extends Data {
		public Connection getConnection() { throw new AssertionError("Classification must not call the driver"); }
	}

	@Test
	void classifiesScalarsAndArraysThatCanOnlyContainPlainValues() {
		for (Class<?> type : List.of(Integer.class, Data.class, Long[].class, String[].class,
				Integer[][].class, UUID[].class, byte[][].class))
			assertTrue(GuardedJdbcValue.isPlainClass(type), type.getTypeName());
		for (Class<?> type : List.of(Object[].class, Data[].class, Object[][].class, DriverData[].class,
				java.sql.Array[].class, DriverData.class, List.class, Map.class))
			assertFalse(GuardedJdbcValue.isPlainClass(type), type.getTypeName());
	}

	@Test
	void flatContainersKeepTheirIdentityAndNullElements() {
		for (Object value : List.of(new Integer[]{1, null}, new Object[]{"x", null}, Arrays.asList(null, 1),
				Map.of("id", UUID.randomUUID()), new byte[][]{{1, 2}, null}))
			assertSame(value, GuardedJdbcValue.mappedValue(value, false));
	}

	@Test
	void checksRuntimeSubtypesMapKeysAndValuesAndNestedOrCyclicContainers() {
		var driver = new DriverData();
		List<Object> cycle = new ArrayList<>();
		cycle.add(cycle);
		cycle.add(driver);
		for (Object value : List.of(driver, new DriverData[]{driver}, new Data[]{driver}, new Object[][]{{driver}},
				Arrays.asList(null, driver), Map.of(driver, "key"), Map.of("value", driver), cycle))
			assertThrows(DatabaseException.class, () -> GuardedJdbcValue.mappedValue(value, false));
	}
}
