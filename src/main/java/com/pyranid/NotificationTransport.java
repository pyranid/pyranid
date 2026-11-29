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

import java.sql.SQLException;
import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;

/**
 * Internal transport for one physical database notification session.
 */
interface NotificationTransport {
	/**
	 * Registers notification channels, reporting only failures raised by the server-side registration statement.
	 * Failures from statement creation or cleanup are deliberately excluded from {@code statementFailureObserver}.
	 */
	void listen(@NonNull Set<@NonNull String> channels,
			@NonNull Consumer<? super SQLException> statementFailureObserver) throws SQLException;

	/** Removes inherited registrations, reporting only failures from executing the generated SQL. */
	void unlistenAll(@NonNull Consumer<? super SQLException> statementFailureObserver) throws SQLException;

	void unlistenAllForCleanup() throws SQLException;

	@NonNull
	List<@NonNull Notification> receive(@NonNull Duration waitSlice) throws SQLException;

	@NonNull
	List<@NonNull Notification> drain() throws SQLException;

	boolean isConnectionUncertain();
}
