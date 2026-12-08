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

import com.pyranid.JsonParameter.BindingPreference;
import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;

import javax.annotation.concurrent.ThreadSafe;
import java.lang.reflect.Array;
import java.lang.reflect.Type;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

import static java.lang.String.format;
import static java.util.Objects.requireNonNull;

/**
 * Fluent interface for acquiring instances of specialized parameter types.
 *
 * @author <a href="https://www.revetkn.com">Mark Allen</a>
 * @since 3.0.0
 */
@ThreadSafe
public final class Parameters {
	private Parameters() {
		// Prevents instantiation
	}

	/**
	 * Acquires a secure parameter with the default {@code <redacted>} diagnostics mask.
	 * <p>
	 * This is display-only: Pyranid binds the wrapped value exactly as if it had not been secured, but renders the mask
	 * instead of the value in its own diagnostics.
	 *
	 * @param value the value to bind
	 * @return a secure parameter for the given value
	 * @since 4.4.0
	 */
	@NonNull
	public static SecureParameter secure(@Nullable Object value) {
		return secure(value, SecureParameterSupport.DEFAULT_MASK);
	}

	/**
	 * Acquires a secure parameter with a custom diagnostics mask.
	 * <p>
	 * This is display-only: Pyranid binds the wrapped value exactly as if it had not been secured, but renders the mask
	 * instead of the value in its own diagnostics.
	 *
	 * @param value the value to bind
	 * @param mask  the value to render in diagnostics
	 * @return a secure parameter for the given value
	 * @since 4.4.0
	 */
	@NonNull
	public static SecureParameter secure(@Nullable Object value,
																			 @NonNull String mask) {
		requireNonNull(mask);
		return new DefaultSecureParameter(value, mask);
	}

	/**
	 * Acquires a SQL ARRAY parameter for a {@link List} given an appropriate <a href="https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Array.html#getBaseTypeName()" target="_blank">{@code java.sql.Array#getBaseTypeName()}</a>.
	 * <p>
	 * You may determine available {@code baseTypeName} values for your database by examining metadata exposed via {@link Database#readDatabaseMetaData(DatabaseMetaDataReader)}.
	 * <p>
	 * SQL ARRAY binding requires JDBC driver support for {@link java.sql.Connection#createArrayOf(String, Object[])}.
	 * Unsupported dialects, including MySQL, MariaDB, SQLite, SQL Server, and Oracle, fail with a clear {@link DatabaseException}.
	 * Elements may themselves be {@link SqlArrayParameter}s, in which case Pyranid materializes the nested arrays
	 * recursively. Multidimensional support remains driver-specific and is integration-verified on DuckDB. Each
	 * containing array's {@code baseTypeName} must name its element type, for example {@code "VARCHAR[]"} for an
	 * outer array whose elements are {@code VARCHAR} arrays.
	 * <p>
	 * For DuckDB elements that represent an instant, use an explicit {@code TIMESTAMP} or {@code TIMESTAMPTZ}
	 * base type so Pyranid can apply the intended timestamp and configured-time-zone semantics. A named DuckDB
	 * type alias does not expose its underlying timestamp semantics through this binding path, so Pyranid fails
	 * fast for these values rather than guessing.
	 * <p>
	 * For non-SQL array binding where you need to preserve the Java element type for custom binders,
	 * use {@link #arrayOf(Class, Object)} instead.
	 *
	 * <p>
	 * This factory snapshots a non-null list into an {@code Object[]}. Use
	 * {@link SqlArrayParameter#getElementList()} to read the elements as a typed list, or
	 * {@link #sqlArrayOf(String, Class, List)} to specify the runtime component type of the array.
	 *
	 * @param baseTypeName the SQL element type name
	 * @param list         the list whose elements will be used to populate the SQL ARRAY
	 * @param <E>          the element type of the Java list ({@code List<E>}); each element must be bindable to {@code baseTypeName} by the active {@link PreparedStatementBinder}.
	 * @return a SQL ARRAY parameter for the given list
	 */
	@NonNull
	public static <E extends @Nullable Object> SqlArrayParameter<@NonNull E> sqlArrayOf(@NonNull String baseTypeName,
														@Nullable List<E> list) {
		requireNonNull(baseTypeName);
		// The list-only factory has always exposed its snapshot as an Object[] at runtime.
		@SuppressWarnings("unchecked")
		E[] elements = list == null ? null : (E[]) list.toArray();
		return new DefaultSqlArrayParameter<>(baseTypeName, elements);
	}

	/**
	 * Creates a SQL array with a reified Java component type, including for empty and all-null lists.
	 *
	 * @param baseTypeName database-specific SQL element type name
	 * @param elementType Java reference element class
	 * @param elements elements, or {@code null} for a SQL NULL array
	 * @param <E> Java element type
	 * @return a SQL array parameter whose {@link SqlArrayParameter#getElements()} returns the declared array type
	 * @since 4.10.0
	 */
	@NonNull
	public static <E> SqlArrayParameter<E> sqlArrayOf(@NonNull String baseTypeName, @NonNull Class<E> elementType,
			@Nullable List<? extends @Nullable E> elements) {
		requireNonNull(baseTypeName);
		requireNonNull(elementType);
		if (elementType.isPrimitive())
			throw new IllegalArgumentException("SQL array elementType must be a Java reference type");
		@SuppressWarnings("unchecked")
		E[] array = elements == null ? null : elements.toArray(length -> (E[]) Array.newInstance(elementType, length));
		return new DefaultSqlArrayParameter<>(baseTypeName, array);
	}

	/**
	 * Acquires a SQL ARRAY parameter for a native Java array given an appropriate <a href="https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Array.html#getBaseTypeName()" target="_blank">{@code java.sql.Array#getBaseTypeName()}</a>.
	 * <p>
	 * You may determine available {@code baseTypeName} values for your database by examining metadata exposed via {@link Database#readDatabaseMetaData(DatabaseMetaDataReader)}.
	 * <p>
	 * SQL ARRAY binding requires JDBC driver support for {@link java.sql.Connection#createArrayOf(String, Object[])}.
	 * Unsupported dialects, including MySQL, MariaDB, SQLite, SQL Server, and Oracle, fail with a clear {@link DatabaseException}.
	 * Elements may themselves be {@link SqlArrayParameter}s, in which case Pyranid materializes the nested arrays
	 * recursively. Multidimensional support remains driver-specific and is integration-verified on DuckDB. Each
	 * containing array's {@code baseTypeName} must name its element type, for example {@code "VARCHAR[]"} for an
	 * outer array whose elements are {@code VARCHAR} arrays.
	 * <p>
	 * For DuckDB elements that represent an instant, use an explicit {@code TIMESTAMP} or {@code TIMESTAMPTZ}
	 * base type so Pyranid can apply the intended timestamp and configured-time-zone semantics. A named DuckDB
	 * type alias does not expose its underlying timestamp semantics through this binding path, so Pyranid fails
	 * fast for these values rather than guessing.
	 * <p>
	 * For non-SQL array binding where you need to preserve the Java element type for custom binders,
	 * use {@link #arrayOf(Class, Object)} instead.
	 *
	 * @param baseTypeName the SQL ARRAY element type, e.g. {@code "text"}, {@code "uuid"}, {@code "float4"}, {@code "float8"} ...
	 * @param array        the native Java array whose elements will be used to populate the SQL ARRAY
	 * @param <E>          the element type of the Java array ({@code T[]}); each element must be bindable to {@code baseTypeName} by the active {@link PreparedStatementBinder}.
	 * @return a SQL ARRAY parameter for the given Java array
	 */
	@NonNull
	public static <E> SqlArrayParameter<E> sqlArrayOf(@NonNull String baseTypeName,
																		@Nullable E @Nullable [] array) {
		requireNonNull(baseTypeName);
		return new DefaultSqlArrayParameter<>(baseTypeName, array);
	}

	/**
	 * Acquires a SQL STRUCT parameter for a {@link List} of positional attributes.
	 * <p>
	 * The {@code typeName} is database-specific and is passed to
	 * {@link java.sql.Connection#createStruct(String, Object[])}. SQL STRUCT binding is currently
	 * supported for DuckDB. Attributes may contain {@code null}, nested {@link SqlStructParameter}s,
	 * or {@link SqlArrayParameter}s.
	 * <p>
	 * For DuckDB attributes that represent an instant ({@link java.time.Instant},
	 * {@link java.time.OffsetDateTime}, {@link java.time.ZonedDateTime}, {@link java.sql.Timestamp}, or
	 * {@link java.util.Date}), use a complete inline STRUCT declaration so Pyranid can distinguish
	 * {@code TIMESTAMP} from {@code TIMESTAMPTZ} and apply the configured
	 * {@link Database.Builder#timeZone(java.time.ZoneId)}. A named DuckDB {@code CREATE TYPE} alias does not
	 * expose its attribute types through this binding path, so Pyranid fails fast for these values rather
	 * than guessing their timestamp semantics.
	 *
	 * @param typeName   the database-specific SQL STRUCT type name
	 * @param attributes the positional attributes, or {@code null} to bind a SQL {@code NULL} STRUCT
	 * @return a SQL STRUCT parameter for the given attributes
	 * @since 4.7.0
	 */
	@NonNull
	public static SqlStructParameter sqlStructOf(@NonNull String typeName,
																					@Nullable List<?> attributes) {
		requireNonNull(typeName);
		return new DefaultSqlStructParameter(typeName, attributes == null ? null : attributes.toArray());
	}

	/**
	 * Acquires a SQL STRUCT parameter for an array of positional attributes.
	 * <p>
	 * The {@code typeName} is database-specific and is passed to
	 * {@link java.sql.Connection#createStruct(String, Object[])}. SQL STRUCT binding is currently
	 * supported for DuckDB. Attributes may contain {@code null}, nested {@link SqlStructParameter}s,
	 * or {@link SqlArrayParameter}s.
	 * <p>
	 * For DuckDB attributes that represent an instant ({@link java.time.Instant},
	 * {@link java.time.OffsetDateTime}, {@link java.time.ZonedDateTime}, {@link java.sql.Timestamp}, or
	 * {@link java.util.Date}), use a complete inline STRUCT declaration so Pyranid can distinguish
	 * {@code TIMESTAMP} from {@code TIMESTAMPTZ} and apply the configured
	 * {@link Database.Builder#timeZone(java.time.ZoneId)}. A named DuckDB {@code CREATE TYPE} alias does not
	 * expose its attribute types through this binding path, so Pyranid fails fast for these values rather
	 * than guessing their timestamp semantics.
	 *
	 * @param typeName   the database-specific SQL STRUCT type name
	 * @param attributes the positional attributes, or {@code null} to bind a SQL {@code NULL} STRUCT
	 * @return a SQL STRUCT parameter for the given attributes
	 * @since 4.7.0
	 */
	@NonNull
	public static SqlStructParameter sqlStructOf(@NonNull String typeName,
																					Object @Nullable [] attributes) {
		requireNonNull(typeName);
		return new DefaultSqlStructParameter(typeName, attributes);
	}

	/**
	 * Default package-private implementation of {@link SqlArrayParameter}.
	 *
	 * @author <a href="https://www.revetkn.com">Mark Allen</a>
	 * @since 3.0.0
	 */
	@ThreadSafe
	static class DefaultSqlArrayParameter<E> implements SqlArrayParameter<E> {
		@NonNull
		private final String baseTypeName; // e.g. "text", "uuid", "integer", ...
		@Nullable
		private final E @Nullable [] elements;

		DefaultSqlArrayParameter(@NonNull String baseTypeName,
														 @Nullable E @Nullable [] elements) {
			requireNonNull(baseTypeName);

			this.baseTypeName = baseTypeName;
			this.elements = elements == null ? null : elements.clone(); // Always perform a defensive copy
		}

		/**
		 * Gets the element type of this SQL ARRAY, which corresponds to the value of <a href="https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Array.html#getBaseTypeName()" target="_blank">{@code java.sql.Array#getBaseTypeName()}</a>
		 * and is database-specific.
		 *
		 * @return the element type of this SQL ARRAY
		 */
		@NonNull
		@Override
		public String getBaseTypeName() {
			return this.baseTypeName;
		}

		/**
		 * Gets the elements of this SQL ARRAY.
		 *
		 * @return the elements of this SQL ARRAY
		 */
		@NonNull
		@Override
		public Optional<@Nullable E @NonNull []> getElements() {
			// Defensive copy
			return this.elements == null ? Optional.empty() : Optional.of(this.elements.clone());
		}
	}

	/**
	 * Default package-private implementation of {@link SqlStructParameter}.
	 *
	 * @author <a href="https://www.revetkn.com">Mark Allen</a>
	 * @since 4.7.0
	 */
	@ThreadSafe
	static class DefaultSqlStructParameter implements SqlStructParameter {
		@NonNull
		private final String typeName;
		@Nullable
		private final Object @Nullable [] attributes;

		DefaultSqlStructParameter(@NonNull String typeName,
																	Object @Nullable [] attributes) {
			this.typeName = requireNonNull(typeName);
			this.attributes = attributes == null ? null : attributes.clone();
		}

		@NonNull
		@Override
		public String getTypeName() {
			return this.typeName;
		}

		@NonNull
		@Override
		public Optional<Object[]> getAttributes() {
			return this.attributes == null ? Optional.empty() : Optional.of(this.attributes.clone());
		}
	}

	/**
	 * Acquires a parameter for SQL {@code IN} list expansion using a {@link Collection}.
	 * Elements must be non-empty and must not contain {@code null} or empty {@link Optional} values.
	 * <p>
	 * SQL {@code IN} does not match {@code NULL}; use an explicit {@code IS NULL} predicate when null matching
	 * is required.
	 *
	 * @param elements the elements to expand into SQL {@code IN} list placeholders
	 * @param <E>      the element type
	 * @return an IN-list parameter for the given elements
	 */
	@NonNull
	public static <E> InListParameter inList(@NonNull Collection<@NonNull E> elements) {
		requireNonNull(elements);
		return new DefaultInListParameter(elements.toArray());
	}

	/**
	 * Acquires a parameter for SQL {@code IN} list expansion using a Java array.
	 * Elements must be non-empty and must not contain {@code null} or empty {@link Optional} values.
	 * <p>
	 * SQL {@code IN} does not match {@code NULL}; use an explicit {@code IS NULL} predicate when null matching
	 * is required.
	 *
	 * @param elements the elements to expand into SQL {@code IN} list placeholders
	 * @param <E>      the element type
	 * @return an IN-list parameter for the given elements
	 */
	@NonNull
	public static <E> InListParameter inList(@NonNull E @NonNull [] elements) {
		requireNonNull(elements);
		return new DefaultInListParameter(elements);
	}

	/**
	 * Acquires a parameter for SQL {@code IN} list expansion using a {@code byte[]} array.
	 * Elements must be non-empty.
	 *
	 * @param elements the elements to expand into SQL {@code IN} list placeholders
	 * @return an IN-list parameter for the given elements
	 */
	@NonNull
	public static InListParameter inList(byte @NonNull [] elements) {
		requireNonNull(elements);
		Object[] boxed = new Object[elements.length];
		for (int i = 0; i < elements.length; i++)
			boxed[i] = elements[i];
		return new DefaultInListParameter(boxed);
	}

	/**
	 * Acquires a parameter for SQL {@code IN} list expansion using a {@code short[]} array.
	 * Elements must be non-empty.
	 *
	 * @param elements the elements to expand into SQL {@code IN} list placeholders
	 * @return an IN-list parameter for the given elements
	 */
	@NonNull
	public static InListParameter inList(short @NonNull [] elements) {
		requireNonNull(elements);
		Object[] boxed = new Object[elements.length];
		for (int i = 0; i < elements.length; i++)
			boxed[i] = elements[i];
		return new DefaultInListParameter(boxed);
	}

	/**
	 * Acquires a parameter for SQL {@code IN} list expansion using an {@code int[]} array.
	 * Elements must be non-empty.
	 *
	 * @param elements the elements to expand into SQL {@code IN} list placeholders
	 * @return an IN-list parameter for the given elements
	 */
	@NonNull
	public static InListParameter inList(int @NonNull [] elements) {
		requireNonNull(elements);
		Object[] boxed = new Object[elements.length];
		for (int i = 0; i < elements.length; i++)
			boxed[i] = elements[i];
		return new DefaultInListParameter(boxed);
	}

	/**
	 * Acquires a parameter for SQL {@code IN} list expansion using a {@code long[]} array.
	 * Elements must be non-empty.
	 *
	 * @param elements the elements to expand into SQL {@code IN} list placeholders
	 * @return an IN-list parameter for the given elements
	 */
	@NonNull
	public static InListParameter inList(long @NonNull [] elements) {
		requireNonNull(elements);
		Object[] boxed = new Object[elements.length];
		for (int i = 0; i < elements.length; i++)
			boxed[i] = elements[i];
		return new DefaultInListParameter(boxed);
	}

	/**
	 * Acquires a parameter for SQL {@code IN} list expansion using a {@code float[]} array.
	 * Elements must be non-empty.
	 *
	 * @param elements the elements to expand into SQL {@code IN} list placeholders
	 * @return an IN-list parameter for the given elements
	 */
	@NonNull
	public static InListParameter inList(float @NonNull [] elements) {
		requireNonNull(elements);
		Object[] boxed = new Object[elements.length];
		for (int i = 0; i < elements.length; i++)
			boxed[i] = elements[i];
		return new DefaultInListParameter(boxed);
	}

	/**
	 * Acquires a parameter for SQL {@code IN} list expansion using a {@code double[]} array.
	 * Elements must be non-empty.
	 *
	 * @param elements the elements to expand into SQL {@code IN} list placeholders
	 * @return an IN-list parameter for the given elements
	 */
	@NonNull
	public static InListParameter inList(double @NonNull [] elements) {
		requireNonNull(elements);
		Object[] boxed = new Object[elements.length];
		for (int i = 0; i < elements.length; i++)
			boxed[i] = elements[i];
		return new DefaultInListParameter(boxed);
	}

	/**
	 * Acquires a parameter for SQL {@code IN} list expansion using a {@code boolean[]} array.
	 * Elements must be non-empty.
	 *
	 * @param elements the elements to expand into SQL {@code IN} list placeholders
	 * @return an IN-list parameter for the given elements
	 */
	@NonNull
	public static InListParameter inList(boolean @NonNull [] elements) {
		requireNonNull(elements);
		Object[] boxed = new Object[elements.length];
		for (int i = 0; i < elements.length; i++)
			boxed[i] = elements[i];
		return new DefaultInListParameter(boxed);
	}

	/**
	 * Acquires a parameter for SQL {@code IN} list expansion using a {@code char[]} array.
	 * Elements must be non-empty.
	 *
	 * @param elements the elements to expand into SQL {@code IN} list placeholders
	 * @return an IN-list parameter for the given elements
	 */
	@NonNull
	public static InListParameter inList(char @NonNull [] elements) {
		requireNonNull(elements);
		Object[] boxed = new Object[elements.length];
		for (int i = 0; i < elements.length; i++)
			boxed[i] = elements[i];
		return new DefaultInListParameter(boxed);
	}

	/**
	 * Default package-private implementation of {@link InListParameter}.
	 *
	 * @author <a href="https://www.revetkn.com">Mark Allen</a>
	 * @since 4.0.0
	 */
	@ThreadSafe
	static class DefaultInListParameter implements InListParameter {
		private final @NonNull Object @NonNull [] elements;

		DefaultInListParameter(@NonNull Object @NonNull [] elements) {
			requireNonNull(elements);
			this.elements = elements.clone(); // Always perform a defensive copy
		}

		@Override
		public @NonNull Object @NonNull [] getElements() {
			// Defensive copy
			return this.elements.clone();
		}
	}

	/**
	 * Acquires a parameter of array type, preserving element type information so it is accessible at runtime.
	 * <p>
	 * This is useful when you want to bind an array via a {@link CustomParameterBinder} and need the
	 * component type to be preserved for {@link TargetType} matching.
	 * <p>
	 * For SQL {@code ARRAY} binding, use {@link #sqlArrayOf(String, Object[])} instead.
	 * If you need a formal SQL {@code ARRAY} parameter for JDBC array binding, do not use this method.
	 * <p>
	 * <strong>Note:</strong> this kind of parameter requires a corresponding {@link CustomParameterBinder}
	 * to be registered, even when the wrapped value is {@code null}; implement {@link CustomParameterBinder#bindNull}
	 * if you want typed nulls to bind successfully.
	 *
	 * @param elementType the element type of the array
	 * @param array       the array value to wrap; may be {@code null}
	 * @param <E>         the element type of the array
	 * @return a {@link TypedParameter} representing a {@code E[]} suitable for use with custom binders
	 */
	@NonNull
	public static <E> TypedParameter arrayOf(@NonNull Class<E> elementType,
																					 E @Nullable [] array) {
		requireNonNull(elementType);
		return arrayOf((Class<?>) elementType, array);
	}

	/**
	 * Acquires a parameter of array type, preserving element type information so it is accessible at runtime.
	 * <p>
	 * This overload supports primitive arrays by passing the primitive component class
	 * (for example, {@code int.class}) and the corresponding primitive array.
	 * <p>
	 * For SQL {@code ARRAY} binding, use {@link #sqlArrayOf(String, Object[])} instead.
	 * If you need a formal SQL {@code ARRAY} parameter for JDBC array binding, do not use this method.
	 * <p>
	 * <strong>Note:</strong> this kind of parameter requires a corresponding {@link CustomParameterBinder}
	 * to be registered, even when the wrapped value is {@code null}; implement {@link CustomParameterBinder#bindNull}
	 * if you want typed nulls to bind successfully.
	 *
	 * @param elementType the element type of the array (may be primitive)
	 * @param array       the array value to wrap; may be {@code null}
	 * @return a {@link TypedParameter} representing an array suitable for use with custom binders
	 */
	@NonNull
	public static TypedParameter arrayOf(@NonNull Class<?> elementType,
																			 @Nullable Object array) {
		requireNonNull(elementType);

		if (array != null) {
			Class<?> arrayClass = array.getClass();

			if (!arrayClass.isArray())
				throw new IllegalArgumentException("Array parameter is not an array");

			Class<?> componentType = arrayClass.getComponentType();

			if (elementType.isPrimitive()) {
				if (!componentType.equals(elementType))
					throw new IllegalArgumentException("Array parameter component type does not match elementType");
			} else if (!elementType.isAssignableFrom(componentType)) {
				throw new IllegalArgumentException("Array parameter component type is not assignable to elementType");
			}
		}

		Class<?> arrayType = Array.newInstance(elementType, 0).getClass();
		return new DefaultTypedParameter(arrayType, array);
	}

	/**
	 * Acquires a vector parameter for an array of {@code double}.
	 *
	 * @param elements the elements of the vector parameter
	 * @return the vector parameter
	 */
	@NonNull
	public static VectorParameter vectorOfDoubles(double @Nullable [] elements) {
		return new DefaultVectorParameter(elements);
	}

	/**
	 * Acquires a vector parameter for a {@link List} of {@link Double}.
	 *
	 * @param elements the elements of the vector parameter
	 * @return the vector parameter
	 */
	@NonNull
	public static VectorParameter vectorOfDoubles(@Nullable List<@NonNull Double> elements) {
		if (elements == null)
			return new DefaultVectorParameter(null);

		double[] doubles = new double[elements.size()];
		for (int i = 0; i < doubles.length; i++) doubles[i] = requireNonNull(elements.get(i));
		return new DefaultVectorParameter(doubles);
	}

	/**
	 * Acquires a vector parameter for an array of {@code float}.
	 *
	 * @param elements the elements of the vector parameter
	 * @return the vector parameter
	 */
	@NonNull
	public static VectorParameter vectorOfFloats(float @Nullable [] elements) {
		if (elements == null)
			return new DefaultVectorParameter(null);

		double[] doubles = new double[elements.length];
		for (int i = 0; i < elements.length; i++) doubles[i] = elements[i];
		return new DefaultVectorParameter(doubles);
	}

	/**
	 * Acquires a vector parameter for a {@link List} of {@link Float}.
	 *
	 * @param elements the elements of the vector parameter
	 * @return the vector parameter
	 */
	@NonNull
	public static VectorParameter vectorOfFloats(@Nullable List<@NonNull Float> elements) {
		if (elements == null)
			return new DefaultVectorParameter(null);

		double[] doubles = new double[elements.size()];
		for (int i = 0; i < doubles.length; i++) doubles[i] = requireNonNull(elements.get(i));
		return new DefaultVectorParameter(doubles);
	}

	/**
	 * Acquires a vector parameter for a {@link List} of {@link BigDecimal}.
	 *
	 * @param elements the elements of the vector parameter
	 * @return the vector parameter
	 */
	@NonNull
	public static VectorParameter vectorOfBigDecimals(@Nullable List<@NonNull BigDecimal> elements) {
		if (elements == null)
			return new DefaultVectorParameter(null);

		double[] d = new double[elements.size()];
		for (int i = 0; i < d.length; i++) d[i] = requireNonNull(elements.get(i)).doubleValue();
		return new DefaultVectorParameter(d);
	}

	/**
	 * Default package-private implementation of {@link VectorParameter}.
	 *
	 * @author <a href="https://www.revetkn.com">Mark Allen</a>
	 * @since 3.0.0
	 */
	@ThreadSafe
	static class DefaultVectorParameter implements VectorParameter {
		@Nullable
		private final double[] elements;

		private DefaultVectorParameter(double @Nullable [] elements) {
			if (elements == null) {
				this.elements = null;
				return;
			}

			if (elements.length == 0)
				throw new IllegalArgumentException("Vector parameters must have at least 1 element");

			for (double d : elements)
				if (!Double.isFinite(d))
					throw new IllegalArgumentException("Vector parameter elements must be finite (no NaN/Infinity)");

			// Always defensive copy
			this.elements = elements.clone();
		}

		/**
		 * Gets the elements of this vector.
		 *
		 * @return the elements of this vector
		 */
		@NonNull
		@Override
		public Optional<double[]> getElements() {
			// Defensive copy
			return this.elements == null ? Optional.empty() : Optional.of(this.elements.clone());
		}
	}

	/**
	 * Acquires a JSON parameter for "stringified" JSON, using {@link BindingPreference#BINARY}.
	 *
	 * @param json the stringified JSON for this parameter
	 * @return the JSON parameter
	 */
	@NonNull
	public static JsonParameter json(@Nullable String json) {
		return new DefaultJsonParameter(json, BindingPreference.BINARY);
	}

	/**
	 * Acquires a JSON parameter for "stringified" JSON.
	 *
	 * @param json              the stringified JSON for this parameter
	 * @param bindingPreference how the JSON parameter should be bound to a {@link java.sql.PreparedStatement}
	 * @return the JSON parameter
	 */
	@NonNull
	public static JsonParameter json(@Nullable String json,
																	 @NonNull BindingPreference bindingPreference) {
		requireNonNull(bindingPreference);

		return new DefaultJsonParameter(json, bindingPreference);
	}

	/**
	 * Default package-private implementation of {@link JsonParameter}.
	 *
	 * @author <a href="https://www.revetkn.com">Mark Allen</a>
	 * @since 3.0.0
	 */
	@ThreadSafe
	static class DefaultJsonParameter implements JsonParameter {
		@Nullable
		private final String json;
		@NonNull
		private final BindingPreference bindingPreference;

		private DefaultJsonParameter(@Nullable String json,
																 @NonNull BindingPreference bindingPreference) {
			requireNonNull(bindingPreference);

			this.json = json;
			this.bindingPreference = bindingPreference;
		}

		@NonNull
		@Override
		public Optional<String> getJson() {
			return Optional.ofNullable(this.json);
		}

		@NonNull
		@Override
		public BindingPreference getBindingPreference() {
			return this.bindingPreference;
		}
	}

	/**
	 * Acquires a parameter of type {@link List}, preserving type information so it is accessible at runtime.
	 * <p>
	 * This is useful when you want to bind a parameterized collection such as {@code List<UUID>} or
	 * {@code List<String>} and need the generic type argument (e.g. {@code UUID.class}) to be preserved.
	 * <p>
	 * The resulting {@link TypedParameter} carries both the runtime value and its generic type so that
	 * {@link CustomParameterBinder#appliesTo(TargetType)} can match against the element type.
	 * <p>
	 * <strong>Note:</strong> this kind of parameter requires a corresponding {@link CustomParameterBinder}
	 * to be registered, even when the wrapped value is {@code null}; implement {@link CustomParameterBinder#bindNull}
	 * if you want typed nulls to bind successfully.
	 * <p>
	 * This method copies the list. Binders receive an unmodifiable {@code List<E>} with the same elements, nulls
	 * included, in the same order, and later changes to {@code list} do not reach them. Because binders receive a copy,
	 * {@code list} may hold a subtype of {@code E}: {@code listOf(Vehicle.class, cars)} accepts a {@code List<Car>}.
	 * The copy is shallow.
	 *
	 * @param elementType the {@link Class} representing the type of elements contained in the list;
	 *                    used to preserve generic type information
	 * @param list        the list value to copy; may be {@code null}
	 * @param <E>         the element type of the list
	 * @return a {@link TypedParameter} representing a {@code List<E>} suitable for use with custom binders
	 */
	@NonNull
	public static <E> TypedParameter listOf(@NonNull Class<E> elementType,
																					@Nullable List<? extends @Nullable E> list) {
		requireNonNull(elementType);

		Type listOfE = new DefaultParameterizedType(List.class, new Type[]{elementType}, null);
		return new DefaultTypedParameter(listOfE, list == null ? null : Collections.unmodifiableList(new ArrayList<>(list)));
	}

	/**
	 * Acquires a parameter of type {@link Set}, preserving type information so it is accessible at runtime.
	 * <p>
	 * This is useful when you want to bind a parameterized collection such as {@code Set<UUID>} or
	 * {@code Set<String>} and need the generic type argument (e.g. {@code UUID.class}) to be preserved.
	 * <p>
	 * The resulting {@link TypedParameter} carries both the runtime value and its generic type so that
	 * {@link CustomParameterBinder#appliesTo(TargetType)} can match against the element type.
	 * <p>
	 * <strong>Note:</strong> this kind of parameter requires a corresponding {@link CustomParameterBinder}
	 * to be registered, even when the wrapped value is {@code null}; implement {@link CustomParameterBinder#bindNull}
	 * if you want typed nulls to bind successfully.
	 * <p>
	 * This method copies the set. Binders receive an unmodifiable {@code Set<E>} with the same elements, a null
	 * included, in the set's iteration order, and later changes to {@code set} do not reach them. Because binders receive
	 * a copy, {@code set} may hold a subtype of {@code E}. The copy is shallow and is a plain {@link Set}, not the
	 * set's own type such as {@link java.util.SortedSet}. It reads {@code set} with {@link Set#toArray()}, so a
	 * {@link java.util.Collections#synchronizedSet(Set) synchronized} set is copied under its lock, and then calls each
	 * element's {@code hashCode} once, and {@code equals} where hashes collide.
	 * <p>
	 * The copy compares elements with {@code equals} and {@code hashCode}. A set holding two different objects that are
	 * equal under {@code equals}, such as an identity-based set, is refused, because the copy would drop one of them.
	 * Reading the same object twice drops nothing: a concurrent set can return an element twice when another thread
	 * removes and re-adds it during the call. If that thread re-adds an equal but different object, the set is still
	 * refused; bind a copy such as {@code new LinkedHashSet<>(set)} instead.
	 *
	 * @param elementType the {@link Class} representing the type of elements contained in the set;
	 *                    used to preserve generic type information
	 * @param set         the set value to copy; may be {@code null}
	 * @param <E>         the element type of the set
	 * @return a {@link TypedParameter} representing a {@code Set<E>} suitable for use with custom binders
	 * @throws IllegalArgumentException if {@code set} holds two different objects that are equal under {@code equals}
	 */
	@NonNull
	public static <E> TypedParameter setOf(@NonNull Class<E> elementType,
																				 @Nullable Set<? extends @Nullable E> set) {
		requireNonNull(elementType);

		Type setOfE = new DefaultParameterizedType(Set.class, new Type[]{elementType}, null);
		if (set == null)
			return new DefaultTypedParameter(setOfE, null);

		// toArray() is atomic for a synchronized set, and its length, not size(), counts what was read.
		Object[] elements = set.toArray();
		Set<@Nullable Object> copy = new LinkedHashSet<>(copyCapacity(elements.length));
		Set<@Nullable Object> objects = null; // The objects read so far, by identity, from the first repeat on
		int dropped = 0;
		for (Object element : elements) {
			if (copy.add(element)) {
				if (objects != null) objects.add(element);
			} else {
				if (objects == null) objects = identitySetOf(copy);
				if (objects.add(element)) ++dropped; // An equal but different object; the same one again drops nothing
			}
		}
		if (dropped > 0)
			throw new IllegalArgumentException(format("Parameters.setOf copies its set with equals and hashCode, "
					+ "which would drop %d of the %d elements it read: the set holds different objects that are equal under "
					+ "equals, or another thread changed it during the call", dropped, elements.length));
		return new DefaultTypedParameter(setOfE, Collections.unmodifiableSet(copy));
	}

	/**
	 * Acquires a parameter of type {@link Map}, preserving key and value type information
	 * so they are accessible at runtime.
	 * <p>
	 * This is useful when you want to bind a parameterized collection such as {@code Map<UUID, Integer>}
	 * and need the generic type arguments (e.g. {@code UUID.class} and {@code Integer.class}) to be preserved.
	 * <p>
	 * The resulting {@link TypedParameter} carries both the runtime value and its generic type so that
	 * {@link CustomParameterBinder#appliesTo(TargetType)} can match against the element type.
	 * <p>
	 * <strong>Note:</strong> this kind of parameter requires a corresponding {@link CustomParameterBinder}
	 * to be registered, even when the wrapped value is {@code null}; implement {@link CustomParameterBinder#bindNull}
	 * if you want typed nulls to bind successfully.
	 * <p>
	 * This method copies the map. Binders receive an unmodifiable {@code Map<K, V>} with the same entries, null keys
	 * and values included, in the map's iteration order, and later changes to {@code map} do not reach them. Because
	 * binders receive a copy, {@code map}'s keys and values may be subtypes of {@code K} and {@code V}. The copy is
	 * shallow and is a plain {@link Map}, not the map's own type such as {@link java.util.SortedMap}. It reads each
	 * key and value during {@code map.entrySet().forEach(...)}, so a
	 * {@link java.util.Collections#synchronizedMap(Map) synchronized} map is copied under its lock and a map that reuses
	 * one entry object is copied correctly. It then calls each key's {@code hashCode} once, and {@code equals} where
	 * hashes collide.
	 * <p>
	 * The copy compares keys with {@code equals} and {@code hashCode}. A map holding two different keys that are equal
	 * under {@code equals}, such as an {@link java.util.IdentityHashMap}, is refused, because the copy would drop one of
	 * their entries. So is a map that returns the same key object twice with values that are not equal, since one value
	 * would be dropped; only then does the copy call the values' {@code equals}. Reading the same entry twice drops nothing: a concurrent map can return an entry twice when
	 * another thread removes and re-adds it during the call. If that thread re-adds an equal but different key or another
	 * value, the map is still refused; bind a copy such as {@code new LinkedHashMap<>(map)} instead.
	 *
	 * @param keyType   the type of the map keys
	 * @param valueType the type of the map values
	 * @param map       the map value to copy; may be {@code null}
	 * @param <K>       the key type
	 * @param <V>       the value type
	 * @return a {@link TypedParameter} representing {@code Map<K,V>}
	 * @throws IllegalArgumentException if {@code map} holds two different keys that are equal under {@code equals}, or
	 *                                  returns one key with two values that are not equal
	 */
	@NonNull
	public static <K, V> TypedParameter mapOf(@NonNull Class<K> keyType,
																						@NonNull Class<V> valueType,
																						@Nullable Map<? extends @Nullable K, ? extends @Nullable V> map) {
		requireNonNull(keyType);
		requireNonNull(valueType);

		Type mapOfKV = new DefaultParameterizedType(Map.class, new Type[]{keyType, valueType}, null);
		if (map == null)
			return new DefaultTypedParameter(mapOfKV, null);

		// Read each key and value during the traversal: an entry is valid only while it is iterated, and some maps reuse
		// one entry object. A synchronized map's entry set runs forEach under the map's lock. Hash only afterwards.
		List<@Nullable Object> read = new ArrayList<>();
		map.entrySet().forEach(entry -> {
			read.add(entry.getKey());
			read.add(entry.getValue());
		});
		int entries = read.size() / 2;
		Map<@Nullable Object, @Nullable Object> copy = new LinkedHashMap<>(copyCapacity(entries));
		Set<@Nullable Object> keys = null; // The key objects read so far, by identity, from the first repeat on
		int dropped = 0;
		for (int i = 0; i < read.size(); i += 2) {
			Object key = read.get(i);
			Object value = read.get(i + 1);
			int size = copy.size();
			Object previous = copy.put(key, value); // Hash each key once, so a key cannot land in two buckets
			if (copy.size() > size) {
				if (keys != null) keys.add(key);
			} else {
				if (keys == null) keys = identitySetOf(copy.keySet());
				// An equal but different key drops its entry. The same key again drops nothing unless its value differs.
				if (keys.add(key) || !Objects.equals(previous, value)) ++dropped;
			}
		}
		if (dropped > 0)
			throw new IllegalArgumentException(format("Parameters.mapOf copies its map with equals and hashCode, "
					+ "which would drop %d of the %d entries it read: the map holds different keys that are equal under "
					+ "equals, returns a key twice with different values, or another thread changed it during the call",
					dropped, entries));
		return new DefaultTypedParameter(mapOfKV, Collections.unmodifiableMap(copy));
	}

	/** An identity set of these objects, so a copy can tell an object read again from an equal but different one. */
	@NonNull
	private static Set<@Nullable Object> identitySetOf(@NonNull Collection<?> objects) {
		Set<@Nullable Object> identities = Collections.newSetFromMap(new IdentityHashMap<>(objects.size() * 2));
		identities.addAll(objects);
		return identities;
	}

	/** The initial capacity at which a hash copy of {@code size} elements need not resize, as its copy constructor uses. */
	private static int copyCapacity(int size) {
		return Math.max((int) (size / .75f) + 1, 16);
	}
}
