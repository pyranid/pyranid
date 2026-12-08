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

import org.jspecify.annotations.NonNull;

import java.util.Optional;

/**
 * Represents a transactional operation capable of returning a value.
 * <p>
 * See {@link TransactionalOperation} for a variant with a {@code void} return type.
 * <p>
 * Since 4.10.0, {@link #perform()} returns {@code Optional<? extends T>}, so a lambda may return a subtype's optional
 * where the caller expects {@code T}: {@code Optional<Vehicle> vehicle = database.transaction(() -> findCar())}, where
 * {@code findCar()} returns {@code Optional<Car>}. An implementing class may keep declaring {@code Optional<T>}. One that
 * returns another operation's result, such as a decorator, gets {@code Optional<? extends T>} from it: return
 * {@code delegate.perform().map(value -> value)}, which also compiles against earlier versions, or declare
 * {@code Optional<? extends T>}.
 *
 * @author <a href="https://www.revetkn.com">Mark Allen</a>
 * @since 1.0.0
 */
@FunctionalInterface
public interface ReturningTransactionalOperation<T> {
	/**
	 * Executes a transactional operation.
	 *
	 * @return the result of operation execution, which may be of a subtype of {@code T}
	 * @throws Exception if an error occurs while executing the transactional operation
	 */
	@NonNull
	Optional<? extends T> perform() throws Exception;
}