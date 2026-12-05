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

import javax.annotation.concurrent.NotThreadSafe;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Optional;

/**
 * A single-thread view of the current JDBC row, valid only within its {@link RowMapper} callback.
 * Reading the same column multiple times through delegated mapping or JDBC access depends on the driver.
 *
 * @since 4.10.0
 */
@NotThreadSafe
public sealed interface Row permits DefaultRow {
	/**
	 * Maps this row with the effective query or database mapper and instance provider.
	 * Each call follows the delegate's usual resource ownership and materialization limits.
	 *
	 * @param type target class
	 * @param <S> delegated result type
	 * @return the mapped row
	 * @throws SQLException if a JDBC read fails
	 * @since 4.10.0
	 */
	@NonNull <S> Optional<@NonNull S> as(@NonNull Class<S> type) throws SQLException;

	/**
	 * Gets a guarded JDBC view positioned on this row. The view and its JDBC children expire when this
	 * callback returns. Pyranid advances and closes the outer cursor. A mapper may read and close a
	 * nested cursor obtained from a column while this row is active.
	 *
	 * @return the current result set
	 * @since 4.10.0
	 */
	@NonNull ResultSet resultSet();

	/**
	 * {@return the executing statement context, with an empty class token for a lambda projection}
	 * @since 4.10.0
	 */
	@NonNull StatementContext<?> statementContext();
}
