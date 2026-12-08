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

import javax.annotation.concurrent.NotThreadSafe;
import javax.annotation.concurrent.ThreadSafe;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.stream.Collectors;

import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

/**
 * Data that represents a SQL statement.
 *
 * @author <a href="https://www.revetkn.com">Mark Allen</a>
 * @since 2.0.0
 */
@ThreadSafe
public final class StatementContext<T> {
	// Opaque execution-local optimization. The mapper's holder uses weak identities only; it is not context value state.
	@Nullable
	private volatile Object schemaSignatureMemo;
	@NonNull
	private final Statement statement;
	@NonNull
	private final List<@Nullable Object> parameters;
	@NonNull
	private final List<@Nullable String> parameterNames;
	@Nullable
	private final Class<T> resultSetRowType;
	@NonNull
	private final DatabaseType databaseType;
	@NonNull
	private final DatabaseDialect databaseDialect;
	@NonNull
	private final ZoneId timeZone;
	@NonNull
	private final AmbiguousTimestampBindingStrategy ambiguousTimestampBindingStrategy;
	@NonNull
	private final ParameterRedactor parameterRedactor;
	private final boolean batchParameterGroups;
	@Nullable
	private final SpiOverrides spiOverrides;
	@NonNull
	private final Queue<@NonNull AutoCloseable> cleanupOperations;

	/**
	 * Per-query overrides of the {@link Database}-wide mapping/binding SPIs, carried on the context so
	 * execution internals can resolve them without additional plumbing. Deliberately excluded from
	 * {@link #equals(Object)}/{@link #hashCode()}/{@link #toString()} - overrides are functional
	 * identity, not value identity.
	 */
	record SpiOverrides(@Nullable ResultSetMapper resultSetMapper, @Nullable PreparedStatementBinder preparedStatementBinder,
			@Nullable RowProjection<?> projection) {
		SpiOverrides(@Nullable ResultSetMapper mapper, @Nullable PreparedStatementBinder binder) {
			this(mapper, binder, null);
		}
	}

	StatementContext(@NonNull Builder builder) {
		requireNonNull(builder);

		this.statement = builder.statement;
		this.parameters = builder.parameters == null
				? List.of()
				: Collections.unmodifiableList(new ArrayList<>(builder.parameters));
		List<String> names = builder.parameterNames == null ? builder.statement.parameterNames() : builder.parameterNames;
		int parameterCount = this.parameters.size();
		if (builder.batchParameterGroups)
			parameterCount = this.parameters.isEmpty() || !(this.parameters.get(0) instanceof List<?> group) ? 0 : group.size();
		if (names != null) {
			boolean matches = names.size() == parameterCount;
			if (builder.batchParameterGroups)
				for (Object parameterGroup : this.parameters)
					if (!(parameterGroup instanceof List<?> group) || group.size() != names.size())
						matches = false;
			if (!matches) {
				if (builder.parameterNames != null)
					throw new IllegalArgumentException("Parameter names must match the expanded JDBC parameter count of every parameter group");
				// A caller may reuse a captured Statement to build a different/manual diagnostic context.
				// Optional inherited metadata must not make that formerly legal operation fail.
				names = null;
			}
		}
		this.parameterNames = names == null ? Collections.nCopies(parameterCount, null)
				: Collections.unmodifiableList(new ArrayList<>(names));
		this.resultSetRowType = builder.resultSetRowType;
		this.databaseType = builder.databaseType;
		this.databaseDialect = builder.databaseDialect;
		this.timeZone = builder.timeZone;
		this.ambiguousTimestampBindingStrategy = builder.ambiguousTimestampBindingStrategy;
		this.parameterRedactor = builder.parameterRedactor;
		this.batchParameterGroups = builder.batchParameterGroups;
		this.spiOverrides = builder.spiOverrides;
		this.cleanupOperations = new ConcurrentLinkedQueue<>();
	}

	private StatementContext(StatementContext<?> source, Class<T> resultSetRowType) {
		this.statement = source.statement;
		this.parameters = source.parameters;
		this.parameterNames = source.parameterNames;
		this.resultSetRowType = resultSetRowType;
		this.databaseType = source.databaseType;
		this.databaseDialect = source.databaseDialect;
		this.timeZone = source.timeZone;
		this.ambiguousTimestampBindingStrategy = source.ambiguousTimestampBindingStrategy;
		this.parameterRedactor = source.parameterRedactor;
		this.batchParameterGroups = source.batchParameterGroups;
		this.spiOverrides = new SpiOverrides(source.getResultSetMapperOverride(), source.getPreparedStatementBinderOverride());
		this.cleanupOperations = source.cleanupOperations;
	}

	<S> StatementContext<S> withRowType(Class<S> type) {
		return new StatementContext<>(this, type);
	}

	@SuppressWarnings("unchecked") // Each callback terminal installs the projection of its inferred result type.
	@Nullable RowProjection<T> rowProjection() {
		return this.spiOverrides == null ? null : (RowProjection<T>) this.spiOverrides.projection();
	}

	String rowMappingFailureMessage() {
		return this.resultSetRowType == null ? "Unable to project JDBC ResultSet row"
				: "Unable to map JDBC ResultSet row to " + this.resultSetRowType;
	}

	@Nullable
	ResultSetMapper getResultSetMapperOverride() {
		return this.spiOverrides == null ? null : this.spiOverrides.resultSetMapper();
	}

	@Nullable
	PreparedStatementBinder getPreparedStatementBinderOverride() {
		return this.spiOverrides == null ? null : this.spiOverrides.preparedStatementBinder();
	}

	@Override
	public int hashCode() {
		return Objects.hash(getStatement(), getParameters(), getParameterNames(), getResultSetRowType(), getDatabaseType(), getTimeZone(), getAmbiguousTimestampBindingStrategy());
	}

	@Override
	public boolean equals(@Nullable Object object) {
		if (this == object)
			return true;

		if (!(object instanceof StatementContext))
			return false;

		StatementContext statementContext = (StatementContext) object;

		return Objects.equals(statementContext.getStatement(), getStatement())
				&& Objects.equals(statementContext.getParameters(), getParameters())
				&& Objects.equals(statementContext.getParameterNames(), getParameterNames())
				&& Objects.equals(statementContext.getResultSetRowType(), getResultSetRowType())
				&& Objects.equals(statementContext.getDatabaseType(), getDatabaseType())
				&& Objects.equals(statementContext.getTimeZone(), getTimeZone())
				&& Objects.equals(statementContext.getAmbiguousTimestampBindingStrategy(), getAmbiguousTimestampBindingStrategy());
	}

	@Override
	@NonNull
	public String toString() {
		List<String> components = new ArrayList<>(3);

		components.add(format("statement=%s", getStatement()));

		if (getParameters().size() > 0)
			components.add(format("parameters=%s", getRedactedParameters()));

		Class<T> resultSetRowType = getResultSetRowType().orElse(null);

		if (resultSetRowType != null)
			components.add(format("resultSetRowType=%s", resultSetRowType));

		components.add(format("databaseType=%s", getDatabaseType().name()));
		components.add(format("timeZone=%s", getTimeZone().getId()));
		components.add(format("ambiguousTimestampBindingStrategy=%s", getAmbiguousTimestampBindingStrategy().name()));

		return format("%s{%s}", getClass().getSimpleName(), components.stream().collect(Collectors.joining(", ")));
	}

	@NonNull
	public Statement getStatement() {
		return this.statement;
	}

	@NonNull
	public List<@Nullable Object> getParameters() {
		return this.parameters;
	}

	/**
	 * Gets original query binding names, without a leading colon, in expanded JDBC slot order. Repeated bindings and IN-list
	 * elements repeat their name; unknown names are {@code null}. The returned list is immutable.
	 * <p>
	 * For non-batch operations this aligns with {@link #getParameters()}. Batch parameters are grouped
	 * there, while this list describes the slots shared by each group. A batch slot has a {@code null}
	 * name if expansions assigned different original names to that slot across groups. Batch summaries
	 * continue to omit individual values and do not invoke the redactor.
	 *
	 * @return immutable expanded-slot names, with {@code null} for unknown or conflicting names
	 * @since 4.9.0
	 */
	@NonNull
	public List<@Nullable String> getParameterNames() {
		return this.parameterNames;
	}

	@Nullable
	Object schemaSignatureMemo() {
		return this.schemaSignatureMemo;
	}

	void schemaSignatureMemo(Object memo) {
		this.schemaSignatureMemo = memo;
	}

	/**
	 * Gets this statement's parameters rendered for diagnostics.
	 * <p>
	 * {@link SecureParameter} values render as their masks. Other non-batch values are rendered through the configured
	 * {@link ParameterRedactor}; an empty Optional renders as {@code null} without removing its parameter slot.
	 * A null Optional violates the redactor contract and fails immediately. Batch executions render a bounded summary
	 * instead of individual group values.
	 *
	 * @return parameters rendered for diagnostics
	 * @since 4.4.0
	 */
	@NonNull
	public List<@Nullable Object> getRedactedParameters() {
		if (this.batchParameterGroups)
			return List.of(batchParameterSummary());

		List<@Nullable Object> redactedParameters = new ArrayList<>(getParameters().size());

		for (int i = 0; i < getParameters().size(); ++i) {
			Object parameter = getParameters().get(i);
			SecureParameter secureParameter = SecureParameterSupport.displaySecureParameter(parameter);

			if (secureParameter != null)
				redactedParameters.add(SecureParameterSupport.maskOf(secureParameter));
			else
				redactedParameters.add(requireNonNull(this.parameterRedactor.redactParameter(this, i, parameter),
						"ParameterRedactor must return a non-null Optional").orElse(null));
		}

		return Collections.unmodifiableList(redactedParameters);
	}

	@NonNull
	private String batchParameterSummary() {
		List<@Nullable Object> parameters = getParameters();
		int groupCount = parameters.size();

		if (groupCount == 0)
			return "<batch: 0 groups x 0 parameters>";

		Integer expectedParameterCount = null;
		boolean mixedParameterCounts = false;

		for (Object parameterGroup : parameters) {
			int parameterCount = parameterGroup instanceof List<?> list ? list.size() : 0;

			if (expectedParameterCount == null) {
				expectedParameterCount = parameterCount;
			} else if (expectedParameterCount != parameterCount) {
				mixedParameterCounts = true;
				break;
			}
		}

		if (mixedParameterCounts)
			return format("<batch: %s groups x mixed parameter counts>", groupCount);

		return format("<batch: %s groups x %s parameters>", groupCount, expectedParameterCount);
	}

	@NonNull
	public Optional<Class<T>> getResultSetRowType() {
		return Optional.ofNullable(this.resultSetRowType);
	}

	/**
	 * Gets the configured database type for this statement.
	 *
	 * @return the configured database type
	 * @since 3.0.0
	 */
	@NonNull
	public DatabaseType getDatabaseType() {
		return this.databaseType;
	}

	@NonNull
	DatabaseDialect getDatabaseDialect() {
		return this.databaseDialect;
	}

	@NonNull
	public ZoneId getTimeZone() {
		return this.timeZone;
	}

	/**
	 * How should Pyranid bind {@link java.time.Instant} and {@link java.time.OffsetDateTime} parameters when JDBC
	 * parameter metadata cannot identify whether the target is {@code TIMESTAMP} or {@code TIMESTAMP WITH TIME ZONE}?
	 *
	 * @return behavior to use when timestamp target metadata is unavailable or non-identifying
	 * @since 4.2.0
	 */
	@NonNull
	public AmbiguousTimestampBindingStrategy getAmbiguousTimestampBindingStrategy() {
		return this.ambiguousTimestampBindingStrategy;
	}

	void addCleanupOperation(@NonNull AutoCloseable cleanupOperation) {
		requireNonNull(cleanupOperation);
		this.cleanupOperations.add(cleanupOperation);
	}

	@NonNull
	Queue<@NonNull AutoCloseable> getCleanupOperations() {
		return this.cleanupOperations;
	}

	@NonNull
	public static <T> Builder<T> with(@NonNull Statement statement,
																		@NonNull Database database) {
		requireNonNull(statement);
		requireNonNull(database);

		return new Builder<>(statement, database);
	}

	/**
	 * Builder used to construct instances of {@link StatementContext}.
	 * <p>
	 * This class is intended for use by a single thread.
	 * <p>
	 * A {@link Statement} captured from an execution can carry original binding names, which this builder inherits
	 * when their count matches the supplied parameters. Names are not part of {@code Statement} equality, but
	 * effective names are part of {@code StatementContext} equality. Equal statements can therefore produce unequal
	 * contexts. Supply {@link #parameterNames(List)} to choose the context's names explicitly.
	 *
	 * @author <a href="https://www.revetkn.com">Mark Allen</a>
	 * @since 2.0.0
	 */
	@NotThreadSafe
	public static class Builder<T> {
		@NonNull
		private final Statement statement;
		@NonNull
		private final DatabaseType databaseType;
		@NonNull
		private final DatabaseDialect databaseDialect;
		@NonNull
		private final ZoneId timeZone;
		@NonNull
		private final AmbiguousTimestampBindingStrategy ambiguousTimestampBindingStrategy;
		@NonNull
		private final ParameterRedactor parameterRedactor;
		@Nullable
		private List<@Nullable Object> parameters;
		@Nullable
		private List<@Nullable String> parameterNames;
		@Nullable
		private Class<T> resultSetRowType;
		private boolean batchParameterGroups;
		@Nullable
		private SpiOverrides spiOverrides;

		private Builder(@NonNull Statement statement,
										@NonNull Database database) {
			requireNonNull(statement);
			requireNonNull(database);

			this.statement = statement;
			this.databaseType = database.getDatabaseType();
			this.databaseDialect = database.getDatabaseDialect();
			this.timeZone = database.getTimeZone();
			this.ambiguousTimestampBindingStrategy = database.getAmbiguousTimestampBindingStrategy();
			this.parameterRedactor = database.getParameterRedactor();
		}

		/**
		 * Supplies the JDBC parameters, one per list element. The list is copied when built.
		 *
		 * @param parameters the parameters in JDBC order, or {@code null} for none
		 * @return this builder
		 */
		@NonNull
		public Builder<T> parameters(@Nullable List<? extends @Nullable Object> parameters) {
			this.parameters = parameters == null ? null : Collections.unmodifiableList(parameters);
			return this;
		}

		/**
		 * Supplies the JDBC parameters, one per argument. Only {@link #parameters(List)} spreads a collection: a single
		 * {@code Set} or other non-{@code List} collection passed here is one parameter. To pass a {@code List} as one
		 * parameter, cast it to {@code Object}. The values are copied when built.
		 *
		 * @param parameters the parameters in JDBC order, or {@code null} for none
		 * @return this builder
		 */
		@NonNull
		public Builder<T> parameters(@Nullable Object @Nullable ... parameters) {
			this.parameters = parameters == null ? null : Arrays.asList(parameters);
			return this;
		}

		/**
		 * Supplies expanded JDBC slot names for a manually built context. The count must match the number of
		 * supplied parameters, and individual unknown names may be {@code null}. Names have no leading colon.
		 * Passing {@code null} inherits compatible query metadata carried by the statement when present;
		 * incompatible or absent inherited names become unknown. An explicit list with an incompatible count
		 * causes {@link #build()} to throw {@link IllegalArgumentException}. The list is copied when built.
		 *
		 * @param parameterNames expanded-slot names, or {@code null} to inherit available metadata
		 * @return this builder
		 * @since 4.9.0
		 */
		@NonNull
		public Builder<T> parameterNames(@Nullable List<@Nullable String> parameterNames) {
			this.parameterNames = parameterNames;
			return this;
		}

		@NonNull
		public Builder<T> resultSetRowType(@Nullable Class<T> resultSetRowType) {
			this.resultSetRowType = resultSetRowType;
			return this;
		}

		@NonNull
		Builder<T> batchParameterGroups(boolean batchParameterGroups) {
			this.batchParameterGroups = batchParameterGroups;
			return this;
		}

		@NonNull
		Builder<T> spiOverrides(@Nullable SpiOverrides spiOverrides) {
			this.spiOverrides = spiOverrides;
			return this;
		}

		/**
		 * Builds a context with snapshots of the supplied parameters and effective binding names.
		 *
		 * @return the new context
		 * @throws IllegalArgumentException if an explicitly supplied non-null name list does not match the
		 *                                  number of supplied parameters
		 */
		@NonNull
		public StatementContext<T> build() {
			return new StatementContext<>(this);
		}
	}
}
