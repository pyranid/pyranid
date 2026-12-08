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

import org.junit.jupiter.api.Test;

import java.lang.reflect.Array;

import static org.junit.jupiter.api.Assertions.*;

class OptionalDriverValueClassificationTests {
	public static final class OptionalDriverApi {}
	public static final class DriverValue {
		public OptionalDriverApi driverExtension() { return null; }
	}

	// A driver value can be instantiated even when an optional dependency in a method signature is absent.
	private static final class IsolatedDriver extends ClassLoader {
		IsolatedDriver() { super(null); }
		Class<?> loadValue(byte[] bytes) { return defineClass(null, bytes, 0, bytes.length); }
	}

	@Test
	void detachedMappingAndEmptyArraysCanReturnValuesWithoutLoadingAnOptionalDriverApi() throws Exception {
		Class<?> type;
		try (var input = DriverValue.class.getResourceAsStream("OptionalDriverValueClassificationTests$DriverValue.class")) {
			assertNotNull(input);
			type = new IsolatedDriver().loadValue(input.readAllBytes());
		}
		Object value = type.getConstructor().newInstance();
		assertThrows(NoClassDefFoundError.class, type::getMethods);

		try (var resources = new MappingResources(null, null)) {
			assertSame(value, resources.mappedValue(value));
		}
		for (int length : new int[]{0, 1}) {
			Object array = Array.newInstance(type, length);
			assertSame(array, GuardedJdbcValue.mappedValue(array, false));
		}
		Object populated = Array.newInstance(type, 1);
		Array.set(populated, 0, value);
		assertThrows(NoClassDefFoundError.class, () -> GuardedJdbcValue.mappedValue(populated, false));
	}
}
