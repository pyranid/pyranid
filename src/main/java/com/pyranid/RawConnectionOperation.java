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

import java.sql.Connection;
import java.util.Optional;

/**
 * Performs raw JDBC work with a callback-scoped {@link Connection} managed by {@link Database}.
 * <p>
 * {@link Database#useRawConnection(RawConnectionOperation)} supplies a guarded JDBC connection. Requesting
 * {@code Connection.class} explicitly supplies the same guarded handle. Requesting a driver-specific
 * {@link Connection} subtype supplies an unguarded handle for that driver's APIs.
 * <p>
 * In either case, the connection is valid only for the duration of the callback. Do not close it, retain it, manage
 * transaction lifecycle directly from it, or mutate connection-wide state such as schema, catalog, client info,
 * holdability, type map, or network timeout. All statements, result sets, appenders, readers, and other objects obtained
 * from the connection must be closed before the callback returns.
 * <p>
 * The guarded handle and the JDBC objects obtained from it work only on the thread that runs the callback. Another
 * thread may call {@link java.sql.Statement#cancel()} on a statement the callback created, until the callback calls the
 * statement's {@code close()} or returns. Every other call from another thread throws {@link IllegalStateException}. Pyranid does not
 * confine a driver-specific handle to the callback's thread, and it does not wait for other threads that use it: finish
 * every such call, including {@code cancel()}, before the callback returns. See
 * {@link Database#useRawConnection(RawConnectionOperation)} for what a cancel stops.
 * <p>
 * If the connection's type map maps a type name to a {@code SQLData} class or an Oracle factory, the guarded handle
 * refuses reads the driver might convert with that map, judged from JDBC metadata: {@code getObject} and
 * {@code getArray} on structured, distinct, {@code REF} and {@code JAVA_OBJECT} columns, on columns whose SQL type
 * name matches a map key (compared without schema, quotes or case), and on {@code ARRAY}, {@code SQLXML}, {@code OTHER}
 * and vendor-typed columns whose type name cannot be read; reads of SQL array elements of those types or of an unknown
 * type; and every {@link java.sql.Struct#getAttributes()}, {@link java.sql.Ref#getObject()} and
 * {@link java.sql.CallableStatement} {@code getObject} or {@code getArray} call, whatever its arguments. Typed getters and
 * other columns read as usual. Built-in mapping applies the same rule to every column of a result it maps. It also
 * refuses a {@link java.sql.Array} it would return, for example as an {@code Object} result, if the map could convert
 * its elements, their type cannot be determined, or they are themselves arrays. Request a driver-specific connection to
 * read the refused values.
 * <p>
 * Since 4.10.0, {@link #perform(Connection)} returns {@code Optional<? extends R>}, so a lambda may return a subtype's
 * optional where the caller expects {@code R}. An implementing class may keep declaring {@code Optional<R>}. One that
 * returns another operation's result, such as a decorator, gets {@code Optional<? extends R>} from it: return
 * {@code delegate.perform(connection).map(value -> value)}, which also compiles against earlier versions, or declare
 * {@code Optional<? extends R>}.
 *
 * @param <C> the connection type made available to the operation
 * @param <R> the operation result type
 * @author <a href="https://www.revetkn.com">Mark Allen</a>
 * @since 4.2.0
 */
@FunctionalInterface
public interface RawConnectionOperation<C extends Connection, R> {
	/**
	 * Performs raw JDBC work with the provided connection.
	 *
	 * @param connection connection to use
	 * @return the operation result, which may be of a subtype of {@code R}
	 * @throws Exception if the operation fails
	 */
	@NonNull
	Optional<? extends R> perform(@NonNull C connection) throws Exception;
}
