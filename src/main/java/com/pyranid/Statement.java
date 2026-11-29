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
import org.jspecify.annotations.Nullable;

import javax.annotation.concurrent.ThreadSafe;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

/**
 * Represents a SQL statement and an identifier for it.
 *
 * @author <a href="https://www.revetkn.com">Mark Allen</a>
 * @since 2.0.0
 */
@ThreadSafe
public final class Statement {
	@NonNull
	private final Object id;
	@NonNull
	private final String sql;
	@Nullable
	private final List<@Nullable String> parameterNames;

	private Statement(@NonNull Object id,
										@NonNull String sql,
										@Nullable List<@Nullable String> parameterNames) {
		requireNonNull(id);
		requireNonNull(sql);

		this.id = id;
		this.sql = sql;
		this.parameterNames = parameterNames == null ? null
				: Collections.unmodifiableList(new ArrayList<>(parameterNames));
	}

	/**
	 * Factory method for providing {@link Statement} instances.
	 *
	 * @param id  the statment's identifier
	 * @param sql the SQL being identified
	 * @return a statement instance
	 */
	@NonNull
	public static Statement of(@NonNull Object id,
														 @NonNull String sql) {
		requireNonNull(id);
		requireNonNull(sql);

		return new Statement(id, sql, null);
	}

	/** Named-slot metadata belongs to an execution, never to the parsed-SQL cache or public value identity. */
	@NonNull
	static Statement named(@NonNull Object id, @NonNull String sql,
			@NonNull List<@Nullable String> parameterNames) {
		return new Statement(id, sql, requireNonNull(parameterNames));
	}

	@Nullable
	List<@Nullable String> parameterNames() {
		return this.parameterNames;
	}

	@Override
	public int hashCode() {
		return Objects.hash(getId(), getSql());
	}

	@Override
	public boolean equals(@Nullable Object object) {
		if (this == object)
			return true;

		if (!(object instanceof Statement))
			return false;

		Statement statement = (Statement) object;

		return Objects.equals(statement.getId(), getId())
				&& Objects.equals(statement.getSql(), getSql());
	}

	@Override
	@NonNull
	public String toString() {
		// Strip out newlines for more compact SQL representation
		return format("%s{id=%s, sql=%s}", getClass().getSimpleName(),
				getId(), getSql().replaceAll("\n+", " ").trim());
	}

	@NonNull
	public Object getId() {
		return this.id;
	}

	@NonNull
	public String getSql() {
		return this.sql;
	}
}
