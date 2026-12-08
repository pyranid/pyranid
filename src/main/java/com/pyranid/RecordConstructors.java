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

import java.lang.reflect.Constructor;
import java.lang.reflect.RecordComponent;
import java.util.Arrays;
import java.util.List;

final class RecordConstructors {
	static final ClassValue<Constructor<?>> CANONICAL = new ClassValue<>() {
		@Override
		protected Constructor<?> computeValue(Class<?> recordType) {
			Class<?>[] componentTypes = Arrays.stream(recordType.getRecordComponents())
					.map(RecordComponent::getType)
					.toArray(Class<?>[]::new);
			try {
				return recordType.getDeclaredConstructor(componentTypes);
			} catch (NoSuchMethodException e) {
				throw instantiationFailure(recordType, e);
			}
		}
	};

	private RecordConstructors() {}

	static DatabaseException instantiationFailure(Class<?> recordType, Exception cause) {
		List<String> components = Arrays.stream(recordType.getRecordComponents())
				.map(component -> component.getName() + ":" + component.getType().getTypeName())
				.toList();
		return DatabaseException.wrapSafely(String.format("Unable to instantiate Record type %s with components %s",
				recordType.getName(), components), cause, DatabaseDialect.forExceptionCause(cause));
	}
}
