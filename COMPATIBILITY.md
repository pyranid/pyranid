# Compatibility Policy

Pyranid uses [Semantic Versioning](https://semver.org/) as its normal compatibility policy.
Explicit exceptions are documented below and in the CHANGELOG:

* **Major** (`5.0.0`): may remove or incompatibly change public API. Migration notes provided in the CHANGELOG.
* **Minor** (`4.6.0`): normally additive public API and behavior changes documented under "Migration Notes" in the CHANGELOG; intentional compatibility exceptions require an explicit migration contract.
* **Patch** (`4.6.1`): fixes only; no new public API.

## What counts as public API

Everything `public` in the `com.pyranid` package of the `pyranid` artifact. Package-private types and members
are internal and may change at any time - same-package access is not a supported integration point.
Diagnostic *text* (exception messages, `toString()` renderings, log formats) is not API; when it changes in a
way that could break log parsers, the CHANGELOG says so, but such changes may occur in minor releases.

## How the policy is enforced

API compatibility is machine-checked on every build by the
[japicmp](https://siom79.github.io/japicmp/) Maven plugin (see `pom.xml`), configured to fail the build on
binary- or source-incompatible changes and to validate the version number against the nature of the change
(`breakBuildBasedOnSemanticVersioning`). The comparison baseline is pinned via the `japicmp.baseline.version`
property. The 4.10.0 release compares all public API against the released **4.9.0** artifact.
The build check excludes only the two removals, the five `StatementContext.Builder` return types and the two callback
`perform` return types listed below. Neither the report nor the check catches every source
change: the report can omit a change nested inside a type argument, and a changed generic parameter type or a new
overload that makes an existing call ambiguous passes the check. The source changes below are therefore listed by hand.

**4.10.0 is an explicit exception to the usual minor-release policy.** The unfiltered japicmp report classifies the member removals as MAJOR. Recompile integrations against the new public signatures. Both standard raw-connection overloads now supply guarded JDBC handles, and the guard extends to mapping, binding, statement customization and metadata callbacks. An explicit driver connection subtype remains the route to native JDBC. [4.10.0 upgrade checklist](CHANGELOG.md#upgrading-to-4100-action-required)

### Intentional removals in 4.10.0

4.10.0 removes two members deprecated since 4.5.0: `ResultSetMapper.DEFAULT_PREFERRED_COLUMN_MAPPER_CACHE_CAPACITY`
and `ResultSetMapper.Builder.preferredColumnMapperCacheCapacity(Integer)`. Both belonged to the discontinued
preferred custom-column-mapper cache. Delete the builder call and its configuration value. Recompile callers
that invoked the setter to avoid a `NoSuchMethodError`. Java ordinarily inlined the constant's value (`256`)
into compiled callers. Remove source and reflective references to that field as well.

### Source changes in 4.10.0

The signature changes below preserve binary linkage. Callers of the removed mapper-cache setter must also make the migration above. Recompiling can require these changes:
- **`Query` implementations.** Parameters that Pyranid only reads now accept subtypes, and callbacks that it only calls
  accept consumers of supertypes: `Query.bindAll`, `Query.executeBatch`, `Query.fetchStream(Class, Function)`,
  `Database.transaction`, `transactionWithOutcome`, `transactionWithRetry`, `participate`, `useRawConnection`,
  `Transaction.withSavepoint`, `TransactionOptions.Builder.completionObserver`,
  `Transaction.addPostTransactionOperation` and `removePostTransactionOperation`, `ResultSetMapper.withCustomColumnMappers`,
  `ResultSetMapper.Builder.customColumnMappers`, `PreparedStatementBinder.withCustomParameterBinders` and
  `StatementContext.Builder.parameters(List)`. Their erasures are unchanged and callers need no change. Only `Query` can be
  implemented, and an implementation or wrapper that overrides `bindAll`, `executeBatch` or `fetchStream(Class, Function)`
  with the 4.9 parameter types gets a name clash: declare the new types. A wrapper that maps rows through the
  `RowMapper<? extends T>` it receives can return `mapper.map(row).map(value -> value)` to get an `Optional<T>`, and one that
  forwards `fetchStream(RowMapper, Function)` with a lambda may need explicit type arguments: `delegate.<T, R>fetchStream(...)`.
- **Callback results are covariant.** `RowMapper.map`, `ReturningTransactionalOperation.perform` and
  `RawConnectionOperation.perform` now return `Optional<? extends T>` (`Optional<? extends R>` for raw connections), so a
  lambda or method reference may return a subtype's optional where the caller expects a supertype. Their erasures are
  unchanged, so code compiled against 4.9 keeps working. Code that calls one of these methods itself gets
  `Optional<? extends T>`, so `Optional<Car> car = operation.perform()` and `operation.perform().orElse(defaultCar)`
  fail with "incompatible types", as do `orElseGet` and `or` given a `Car`. Tests fail the same way when they assign
  `captor.getValue().perform()` to an `Optional<Car>` or assert with AssertJ's
  `assertThat(operation.perform()).hasValue(car)` or `contains(car)`. Use `var`, `orElseThrow()` or `orElse(null)`, or
  convert: `Optional<Car> car = operation.perform().map(value -> value)` where the target is an `Optional<Car>`, and
  `operation.perform().<Car>map(value -> value).orElse(defaultCar)` in a chain. A Mockito stub such as
  `when(operation.perform()).thenReturn(Optional.of(car))` or BDDMockito's `given(...).willReturn(Optional.of(car))`
  fails for the same reason: write `doReturn(Optional.of(car)).when(operation).perform()`. Stubs that return
  `Optional.empty()` or use `thenAnswer` still compile. An implementing class may keep declaring `Optional<T>`, but one
  that returns another callback's result, such as a decorator or a wrapper, now gets `Optional<? extends T>` from it and
  fails to compile: return `delegate.perform().map(value -> value)`, which also compiles against 4.9, or declare
  `Optional<? extends T>` as its return type. Unlike 4.9's pass-through, the `map` form throws `NullPointerException` if
  the delegate returns a null `Optional`, which Pyranid otherwise treats as empty. A method reference such as
  `operation::perform` used where an `Optional<Car>` result is expected fails with "bad return type in method
  reference": write `() -> operation.perform().map(value -> value)`. AssertJ's `containsSame(car)` fails like
  `hasValue` and `contains`.
- **Row mapper overloads.** `fetchObject`, `fetchList`, `fetchStream`, `executeForObject` and `executeForList` now also
  accept a `RowMapper`. An argument with no type of its own is therefore ambiguous there and fails to compile with
  "reference to fetchList is ambiguous": a `null` literal, generic Mockito matchers such as `any()`, `isNull()`, `notNull()`
  or `argThat(...)`, and other generic methods declared as `<X> X`. Give the argument a type, for example `eq(Car.class)`,
  `ArgumentMatchers.<Class<Car>>any()`, `ArgumentMatchers.<RowMapper<Car>>any()` or `(Class<Car>) null`. The raw forms
  `any(Class.class)`, `isA(Class.class)` and `any(RowMapper.class)` also compile, with unchecked warnings. A `null` literal
  there already threw `NullPointerException` in 4.9.
- **`StatementContext.Builder` is generic throughout.** Its methods return `Builder<T>` and `build()` returns
  `StatementContext<T>`. In 4.9 they returned raw types, which let a `StatementContext<Car>` carry a `String` row type.
  A chain that does not fix `T`, such as `StatementContext<Void> context = StatementContext.with(statement, database).build()`,
  now fails with "incompatible types: StatementContext<Object> cannot be converted to StatementContext<Void>". Give the type
  argument: `StatementContext.<Void>with(statement, database)`.
- **`StatementContext.Builder.parameters(List)`** now takes a `List<String>` or any other list. Recompiled calls bind the
  list's elements. In 4.9 such a list went to `parameters(Object...)` as a single parameter when the call was made on a
  typed builder, directly on `with(...)` or through a `Builder<T>` variable; after another chained call, the raw builder
  already spread it. Code compiled against 4.9 keeps its behavior. To pass a list as one parameter, call
  `parameters((Object) list)`.

### Behavior changes in 4.10.0

- **Raw JDBC connections.** `useRawConnection(Connection.class, callback)` now supplies the same guarded, callback-scoped handle as `useRawConnection(callback)`. Calls such as `commit()`, `rollback()`, and `setAutoCommit(...)` on that handle throw `IllegalStateException`. Use Pyranid’s transaction APIs for those operations. If a 4.9 callback cast the connection to a driver type, pass that type explicitly, for example `useRawConnection(DuckDBConnection.class, callback)`, to access the driver’s unguarded handle. [Raw JDBC connection access](README.md#raw-jdbc-connection-access)
- **Callback threads.** Guarded JDBC objects now work only on the thread that runs their callback. This covers the guarded raw connection and everything obtained from it, and the JDBC objects that row, column and custom result set mappers, binders, statement customizers and metadata readers receive. In 4.9 another thread could use the guarded raw connection while its callback ran, and the other callbacks received unguarded driver objects; row mappers are new in 4.10. Calls from other threads now throw `IllegalStateException`. One call is still allowed: another thread may call `Statement.cancel()` on a statement that a raw connection callback or metadata reader created, until the callback calls that statement's `close()` or returns. While a cancel is in progress, the callback's `close()` of any of its statements, and its return, wait for the driver to finish it. After either event, `cancel()` on any thread throws `SQLException("Statement is closed")` with no SQLState, without reaching the driver. In 4.9 the SQLite, PostgreSQL and MySQL drivers accepted a cancel on a closed statement without an error, and only `useRawConnection(callback)` refused a cancel after the callback returned. Its refusal was an `IllegalStateException`. A statement the driver closes by itself, for example after `closeOnCompletion()`, stays cancellable until the callback calls its `close()` or returns. A statement captured in `Query.customize(...)` keeps its own cross-thread `cancel()` until Pyranid starts closing the statement, after closing its results. After that, `cancel()` throws `SQLException` without reaching the driver, on every driver, with no SQLState. In 4.9 such a late cancel reached the driver. pgjdbc and Connector/J ignored it. Xerial's cancel interrupts the whole connection, so behind a pool or inside a transaction it returned normally but interrupted whatever that connection was running at the time, which behind a pool could be another caller's statement. MariaDB, DuckDB, SQL Server, Oracle and an unpooled Xerial outside a transaction threw `SQLException`, and behind HikariCP DuckDB's SQLState `08003` also evicted the pooled connection, failing an open transaction. Code that reads JDBC objects on a worker thread, for example a `CustomColumnMapper` that reads its `ResultSet` through `CompletableFuture.supplyAsync(...).join()`, must read on the callback's thread and pass the data instead. For other JDBC work across threads in a raw callback, request the driver's connection type with `useRawConnection(Class, callback)`. Pyranid does not confine that handle to the callback's thread and does not wait for threads that use it, so stop them before the callback returns. Inside a SQLite transaction the typed handle is also unguarded (see SQLite transactions below). [Raw JDBC connection access](README.md#raw-jdbc-connection-access)
- **Mapped JDBC values.** Use the standard JDBC interface for record components and bean setters that receive locators. Mapping errors name that interface and the driver class. Mapped locators compare with other mapped views of the same JDBC interface and driver class. Compare like representations when using them as keys. A map or set whose entries would collide during JDBC conversion now fails with a `DatabaseException`. Ordinary `RowId` values retain their driver representation, including Oracle’s row ID text. [Result set mapping](https://www.pyranid.com/docs/resultset-mapping#large-object-values)
- **JDBC objects in callbacks and results.** Row and column mappers, binders, statement customizers, and metadata readers receive scoped standard JDBC views. Code that kept a result set, downcast a locator, or unwrapped a vendor interface should read the data within the callback or request the driver's connection subtype explicitly. Built-in mapping rejects live cursor-valued columns, including those in `Object` or map results. Use a row mapper to consume the nested cursor and return its data. Mapped LOBs retain their standard value operations. Read a mapped SQL array with `getArray()`, or call `Array.getResultSet()` inside a row callback, subject to the type-map rule below. `Transaction.createSavepoint()` returns a standard `Savepoint` that you can pass back to the transaction for rollback or release. Use a driver-specific connection callback for custom JDBC type maps and `SQLData` readers or writers, including mappings registered on the data source. A type map that maps a name to a `SQLData` class or an Oracle factory makes Pyranid refuse, judged from JDBC metadata, values the driver might convert with it, which 4.9 read: structured, distinct, `REF` and `JAVA_OBJECT` columns, columns whose type name matches a map key regardless of schema, quotes or case, array, `SQLXML`, `OTHER` and vendor-typed columns whose type name the driver cannot report, and elements of SQL arrays of those types or of an undeterminable type. Built-in mapping refuses a result that contains such a column even if the target does not read it, and the error's cause names the column. It refuses an array's elements when it reads the array, and that error's cause names the element type. An array returned as a `java.sql.Array`, for example in an `Object` result, is refused if the map could convert its elements, if their type cannot be determined, or if they are arrays too. Row mappers and custom result set mappers get the same `getObject(...)` and `getArray(...)` refusals. Guarded callbacks also refuse every `Struct.getAttributes(...)`, `Ref.getObject(...)` and procedure `getObject(...)` or `getArray(...)` call, even for scalar OUT parameters. Use typed getters such as `getBigDecimal(...)` there, or a typed raw connection. [Raw JDBC connection access](https://www.pyranid.com/docs/queries#raw-jdbc-connection-access) [Cursor-valued columns](https://www.pyranid.com/docs/resultset-mapping#reading-a-cursor-valued-column)
- **Streams after a failure or an early close.** In 4.9, after fetching or mapping a row failed or the stream closed early, an iterator that needed to advance the cursor reported the end (`hasNext()` returned `false` and `next()` threw `NoSuchElementException`). A callback that caught the failure and kept iterating therefore saw a short result and could return normally, and its transaction could commit. In 4.10, after a failed step, including a failure closing the cursor after the last row, the next attempt to advance the cursor throws `IllegalStateException` with the failure as its cause. After a close before the iterator reported the end, that attempt throws `IllegalStateException` ("Stream is closed"), even if the last row was already delivered. On both versions, `next()` can still deliver a row that `hasNext()` buffered before close. A callback that consumes that row and stops may return normally. After either `IllegalStateException` the iterator reports no more rows. If the callback catches that exception and returns normally, `fetchStream` throws `IllegalStateException` with the failure, if any, as its cause. An enclosing transaction rolls back if that exception escapes its callback. The failed step itself still throws the original failure, a callback that catches it and stops iterating may still return normally, and once `hasNext()` has returned `false` it keeps doing so. Code that closes a stream to stop iterating should leave the loop instead. On PostgreSQL and DuckDB, a failure that aborted the transaction already made 4.9 refuse the commit with that failure's retry classification, so `transactionWithRetry` could replay a callback that caught it and kept iterating; such a callback now ends with the `IllegalStateException`, which is not a `DatabaseException` and is not retried, so let the failure propagate to keep the retry. A checked exception that a `RowMapper` or `ResultSetMapper` throws without declaring it (Kotlin, sneaky throws), or that the driver throws that way from `ResultSet.next()` or during Pyranid's own row mapping, is now a `DatabaseException` with it as the cause, and it ends the stream; a callback that caught it by its own type should catch `DatabaseException` and inspect the cause. One that the driver throws from a getter that a custom `ResultSetMapper` calls reaches the mapper as `UndeclaredThrowableException`, because the mapper reads a guarded view, and it also ends the stream. In 4.9 such an exception from a `ResultSetMapper` or the driver left the iterator as is, and a callback that caught it could iterate on from the next row.
- **SQLite transactions.** Xerial’s rollback listener lets Pyranid distinguish a full implicit rollback from an ordinary duplicate-key failure. After a full rollback, subsequent managed work and commit throw a fresh refusal. A proven rollback reports `ROLLED_BACK`. If an earlier Xerial listener throws and the engine has already returned to autocommit, Pyranid refuses further managed work and reports `IN_DOUBT`. Pyranid checks the engine after a failed operation or unguarded JDBC. Lock contention or a pending interrupt can delay that check. Pyranid then refuses each managed step, with the driver’s `SQLITE_BUSY`, `SQLITE_LOCKED` or `SQLITE_INTERRUPT` failure as the cause. The refusals end once the check can run or, outside an unguarded JDBC callback, a rollback to an existing savepoint succeeds. A refusal undoes nothing. Rollbacks, at completion or to a savepoint, do not wait for the check, because SQLite accepts them only inside a transaction. A successful completion rollback reports `ROLLED_BACK`, also after a check that failed in an unknown way, provided Pyranid's rollback listener is installed, the transaction used no unguarded JDBC handle, and no guarded `Statement.executeUpdate` or `executeLargeUpdate` of SQL text failed with anything but a `SQLException`. A commit listener that throws an unchecked exception before Pyranid's causes such a failure and can hide a commit that SQLite follows with a new transaction in the same call, so it also leaves a rollback `IN_DOUBT` without a failed check. A listener failure that arrives as a `SQLException`, because the listener throws one or a later statement in the text fails first, is not detected this way, so a commit it hides before that text begins a new transaction goes unseen. A commit before Pyranid's own ends the managed transaction. That covers a `COMMIT` sent as SQL text through Pyranid or a raw connection, and Xerial's `commit()` on an unguarded handle. The listener sees it, and Pyranid refuses further managed work, reads included, and its own commit, rolls back whatever is still open at completion, and reports `IN_DOUBT`. In 4.9 a `COMMIT` and `BEGIN` reported `ROLLED_BACK` after a later failure, so a retry replayed the committed work, and a normal return committed the rest and reported `COMMITTED`. With Xerial's `jdbc.explicit_readonly` and the default `DEFERRED` `transaction_mode`, Xerial itself can commit a transaction's earlier writes partway through it, even inside a single `executeUpdate` of an `INSERT`. The listener sees that commit too, so such a transaction reports `IN_DOUBT` where 4.9 reported `COMMITTED` after a normal return and `ROLLED_BACK` after a failure. Set `transaction_mode` to `IMMEDIATE` with `explicit_readonly`. Behind a wrapper that hides the listener, a transaction whose callback received an unguarded handle reports `IN_DOUBT` even after a successful rollback. There, a `COMMIT` and `BEGIN` sent as SQL text through Pyranid or the guarded handle still report `ROLLED_BACK` after a later failure, as in 4.9. The guarded raw callback also refuses the next statement preparation, execution or cursor movement, reads included, with an unchecked `DatabaseException` rather than an `SQLException`. Inside an unguarded JDBC callback, propagate a failure immediately because a later write on that handle can autocommit. If SQLite rolled back while the unguarded handle was in use, the outcome can still be `IN_DOUBT` even when the callback propagates the failure immediately. A connection wrapper that hides the listener also changes catch-and-continue behavior. Place recoverable writes inside `withSavepoint(...)` and catch the failure outside it. HikariCP’s standard wrapper exposes the listener. [Transaction guide](README.md#transactions)
- **SQLite connection cleanup.** Pyranid discards a connection with JDBC `abort()` when its state is uncertain, and Xerial ignores `abort()`. In 4.9 a SQLite connection on which SQLite had ended a transaction on its own, or where a `BEGIN IMMEDIATE` or `BEGIN EXCLUSIVE` had failed on a lock, could therefore go back to its pool with JDBC autocommit off and no transaction open, and later transactions on it committed statement by statement. Pyranid now rolls back whatever is still open on such a connection, begins an empty `DEFERRED` transaction while autocommit is off, and restores the connection as usual. On a connection acquired with autocommit disabled, it then sets autocommit to false again through the pool's connection, so a pool that tracks such changes, such as HikariCP, restores its own setting when it takes the connection back. When that rollback fails for any reason but SQLite having no transaction open, when Pyranid cannot remove its rollback listener, or when restoring the connection's settings fails, it closes Xerial's connection beneath a pool wrapper that exposes it, such as HikariCP's. A pool can hand that closed connection out until it validates it, and a transaction refuses it at begin with phase `INSTALL_SQLITE_ROLLBACK_LISTENER`. A transaction now refuses a SQLite connection acquired with autocommit disabled if SQLite has no transaction open on it or Pyranid cannot check, reports `ROLLED_BACK` with begin-failure phase `CHECK_SQLITE_TRANSACTION`, and resets the connection for its next user. Behind a wrapper that hides Xerial's connection and replaces its exceptions, the check cannot show that a transaction is open, so a pool with autocommit disabled refuses every transaction.
- **SQLite completions and `explicit_readonly`.** Under `IMMEDIATE` or `EXCLUSIVE` `transaction_mode`, Xerial's `commit()` and `rollback()` begin the next transaction right after `COMMIT` or `ROLLBACK`, and another writer's lock can fail that `BEGIN` after the completion applied. 4.9 reported such a commit, and such a rollback once application work could have run, as `IN_DOUBT`. With Pyranid's rollback listener, the commit now reports `COMMITTED` if the listener saw it and no rollback, and the rollback `ROLLED_BACK`, `MetricsCollector` reports a successful commit or rollback, and Pyranid resets the connection. A `COMMIT` that fails without the listener seeing a commit or rollback and leaves the transaction open, such as one that another connection's read blocks in rollback-journal mode, now reports `ROLLED_BACK` after the completion rollback, where 4.9 reported `IN_DOUBT`, so a retry policy that accepts the failure can replay the attempt. That requires that the listener could not have missed an earlier commit: it was the only commit listener on the connection from begin to commit, the transaction used no unguarded JDBC handle, and no guarded `Statement.executeUpdate` of SQL text failed with anything but a `SQLException`. Without the listener these stay `IN_DOUBT`, and behind a wrapper that replaces Xerial's exceptions, a failed commit does. Under `explicit_readonly`, Xerial turns on SQLite's `query_only` in a read-only transaction and turns it off only when it upgrades a `DEFERRED` transaction. Pyranid now turns it off before completing a read-only transaction, whether the transaction or the pool made the connection read-only, then restores the setting it found on checkout. On a pool with autocommit disabled, if Pyranid cannot read Xerial’s native statement and application objects occupy both `temp.pragma_query_only` and `main.pragma_query_only`, a read-only transaction fails at begin because it cannot determine that setting. In 4.9 the setting Xerial enabled stayed on, so later writes on the connection failed with `SQLITE_READONLY`, and under `IMMEDIATE` or `EXCLUSIVE` so did the `BEGIN` that Xerial sends after the read-only transaction's commit, which made that transaction `IN_DOUBT`. Xerial also counts a statement that ran while autocommit was on, such as HikariCP's validation query, against the next transaction, and then refuses its read-only setting and, under `DEFERRED`, its upgrade, with "cannot upgrade to write transaction". Pyranid now forgets such a statement when it begins a transaction on a connection acquired with autocommit enabled, except behind a wrapper that hides Xerial's connection. On a pool with autocommit disabled, HikariCP validates inside the open transaction, so the first read-only transaction after a validation still fails to begin, in phase `SET_READ_ONLY`. When Xerial's upgrade of a `DEFERRED` transaction commits the still empty transaction and its `BEGIN IMMEDIATE` then fails on a lock, the transaction now reports `ROLLED_BACK` if the listener saw no commit and could not have missed one, under the same conditions, where 4.9 reported `IN_DOUBT`. On the module path, Pyranid can read Xerial's listeners only with `--add-opens org.xerial.sqlitejdbc/org.sqlite.core=com.pyranid`; without it, both cases stay `IN_DOUBT`. [Transaction guide](README.md#transactions)
- **Collection parameters.** `Parameters.listOf`, `setOf` and `mapOf` now copy their collection when called. Binders receive an unmodifiable `List`, `Set` or `Map` with the same elements, nulls included, in the same order, not the caller's collection. Changes made to the collection after the call, which 4.9 bound, no longer reach the statement, and a binder can no longer modify the collection or downcast it, for example to a `SortedSet`. `setOf` and `mapOf` copy with `equals` and `hashCode`, so they throw `IllegalArgumentException` for a set or map holding two different elements or keys that are equal under `equals`, such as one backed by an `IdentityHashMap`, which 4.9 passed through. In return, the collection may hold subtypes: `listOf(Vehicle.class, cars)` accepts a `List<Car>`. To bind elements that are equal but distinct, use `listOf` or remove the duplicates first. `setOf` and `mapOf` now call `hashCode` on each element or key, and `equals` where hashes collide, when called, so those methods' failures and side effects happen there; `mapOf` calls the values' `equals` only when a map returns the same key object twice. `setOf` reads the set with `toArray()`, as `listOf` does, and `mapOf` reads each key and value inside `entrySet().forEach(...)`, so a `Collections.synchronizedSet` or `synchronizedMap` is copied under its lock. A concurrent set or map that another thread changes during the call is refused if the copy would lose an element, for example when the thread removes an element and adds an equal but different one; bind a copy such as `new LinkedHashSet<>(set)` instead. The copy keeps the source's iteration order, so a `SortedSet` stays sorted. A binder that modified the collection it received must now copy it.
- **SQL compilation and binding.** `Database.query(...)` now validates the configured dialect’s placeholders at construction. Use `:name` in place of SQLite native markers such as `@name`, `$name` and `:1`, and Oracle positional markers such as `:1`. Mixing native `$1` and named parameters also fails on PostgreSQL and DuckDB. A call to `bind(...)` with a name the dialect treats as quoted or commented text fails at binding time. Move exception handling that surrounded only terminal execution to include query construction and binding. On MySQL, replace a nonbreaking space (U+00A0) immediately after `--` with an ordinary ASCII space. A `latin1` connection can otherwise accept a comment whose `:name` Pyranid 4.10 treats as a required parameter.
- **Temporal text.** Invalid dates and clock times now fail for java.time scalar and property mappings, except where a custom SQLite JDBC date string format keeps the driver's conversion (see below). Date-only text can populate date-time and instant fields in records and beans, using the configured zone for instant-bearing targets. A scalar `ZonedDateTime` read from offset-only text keeps that offset, which can change formatting and `equals` while preserving the instant. Valid ISO timestamps with an offset and region remain readable as `Instant`, `OffsetDateTime` and `LocalDateTime`. For a clock time extracted from timestamp text, read `LocalDateTime` and call `toLocalTime()`. Single-digit JDBC date and time fields are accepted. Under a custom SQLite JDBC date string format, scalar results still use the driver's conversion, as in 4.9, for all text except the exact form Pyranid's own `java.time` binding writes, including text from a `TEXT` column or from `MAX(...)` over a `TIMESTAMP` column. As in 4.9, the driver rolls an invalid date forward, ignores trailing text, including a fraction the pattern has no field for, and reads a fraction field's digits as milliseconds, so a fraction of other than three digits shifts the time. Records and JavaBeans read such text columns with Pyranid's rules, as in 4.9, and reject invalid text. Text in the exact form Pyranid's own `java.time` binding writes is now read as ISO-8601 under such a format by date and timestamp targets, and `LocalTime`, `OffsetTime` and `java.sql.Time` reject it, unless the format could write text of that form itself, for example `yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSS`. When in doubt, Pyranid assumes it could. Under such a format, new built-in timestamp bindings raise `DatabaseException` with the format and parameter because the driver can interpret the nine fractional digits as milliseconds. The affected types are `LocalDateTime`, `Instant`, `OffsetDateTime`, `ZonedDateTime`, `java.sql.Timestamp` and `java.util.Date`. A wrapper that hides Xerial’s configured format prevents this check. Use a distinguishable format or bind an explicit representation. In a column declared `DATE`, `LocalDate`, `java.sql.Date`, `java.sql.Timestamp` and `java.util.Date` results, records and JavaBeans keep the driver's reading. The decision uses the reading connection's current format, so text of that form that Xerial wrote under another format, such as an earlier configuration with nine fractional digits, is read as ISO-8601, up to 999 ms early. Read such rows with the format that wrote them, or rewrite them, before changing formats. In 4.9 the driver read Pyranid's text. Formats that prefix-match the text misread it silently. `yyyy-MM-dd'T'HH:mm:ss.SSSXXX` took the nine fractional digits of instant text as milliseconds, up to about 11.6 days late, plus any difference between the JVM zone and `Database.timeZone`. `yyyy-MM-dd'T'HH:mm:ss.SSS` did the same to local and instant text, and read an instant's UTC clock time in the configured zone. `yyyy-MM-dd'T'HH:mm:ss` dropped the fraction and read an instant's UTC clock time in the configured zone. Under other formats, instant text failed, and local date-time text failed for date targets of text columns and was otherwise read correctly.
- **Temporal text projections.** Select native PostgreSQL temporal columns to preserve infinity sentinels. Textual infinity, unsigned years with five or more digits and MySQL/MariaDB zero dates fail for `java.time` targets. The database zone can move an offset-bearing timestamp to the next or previous day for `LocalDate`. `LocalTime` drops an offset on time-only text. PostgreSQL and MariaDB can still roll invalid dates forward for legacy scalar targets. An error for malformed offset text can name the intermediate parser. [Temporal mapping](https://www.pyranid.com/docs/resultset-mapping#supported-jdk-types)
- **Vendor-specific callbacks.** Review conditional `isWrapperFor` and `instanceof` checks in customizers and binders. A guarded view returns false for driver types. Use typed raw JDBC for per-statement vendor settings, Oracle collections and Oracle vendor objects. For a SQL Server TVP, give the `SQLServerDataTable` its type name and bind it with standard `setObject`. A mapper can use built-in DuckDB STRUCT-to-record or map conversion. On Oracle, a non-null BFILE, OPAQUE or ANYTYPE can fail a mapped row. ANYDATA can indirectly expose the native connection and requires typed JDBC or SQL conversion for rebinding. [SQL STRUCT results](https://www.pyranid.com/docs/resultset-mapping#sql-struct-results)
- **Savepoints.** Pass a savepoint created by `Transaction` back to the same transaction. Calling another transaction’s `rollback(savepoint)` or `releaseSavepoint(savepoint)` throws `IllegalArgumentException`. Catching that exception leaves the receiving transaction and its savepoints usable. Passing the wrapper to a native PostgreSQL or SQL Server connection’s `rollback(Savepoint)` can throw `ClassCastException`. A typed raw callback propagates that driver failure as a `DatabaseException`. If the application catches it, the transaction can still commit.
- **Standalone PostgreSQL streams.** The private transaction retains its connection and locks until the callback returns, even after exhaustion or explicit close. The server’s `idle_in_transaction_session_timeout` applies during that time. A follow-up statement in the callback borrows another connection and can wait indefinitely for the stream’s row lock under `lock_timeout=0`. Run both operations within `database.transaction(...)` or move the follow-up after `fetchStream`.

- **Metrics collectors.** Add `INSTALL_SQLITE_ROLLBACK_LISTENER` and `CHECK_SQLITE_TRANSACTION` to exhaustive switches over `PhysicalTransactionBeginFailurePhase`. On either failure, the connection has already been acquired and its eventual release is reported.

### Primitive values in public APIs

Pyranid uses boxed types for scalar values in application-facing APIs so their nullness can be expressed
with JSpecify. Overrides of Java's `equals(Object)` and `hashCode()` retain the required primitive return
types. Array-based APIs such as `Parameters.inList(int[])` and `Parameters.vectorOfDoubles(double[])`
accept reference containers with primitive elements.

### Intentional breaks in 4.7.0

4.7.0 changed two public members from primitives to their boxed wrapper types:

* `ParameterRedactor#redactParameter(...)` - the `parameterIndex` parameter changed from `int` to
  `@NonNull Integer`, matching every sibling SPI (`PreparedStatementBinder#bindParameter(...)`,
  `CustomColumnMapper#map(...)`, `CustomParameterBinder#bind(...)`), each of which already took `Integer`.
* `ResultSetMapper#DEFAULT_PLAN_CACHE_CAPACITY` - changed from `int` to `Integer`. Beyond consistency,
  this removes a compile-time-constant hazard: a `static final int` is inlined into callers, so retuning
  the default would silently not reach an application until it was recompiled.
  The deprecated `ResultSetMapper#DEFAULT_PREFERRED_COLUMN_MAPPER_CACHE_CAPACITY` stayed an `int` through
  4.9.x. 4.10.0 removes it.

These are binary-incompatible, so code compiled against 4.6.x must be recompiled. Ordinary method calls
continue to compile via autoboxing, and inferred lambda parameters need no source change. Named or anonymous
`ParameterRedactor` implementations must change the overriding parameter from `int` to `Integer`; explicitly
typed lambda parameters must do the same. The boxed `DEFAULT_PLAN_CACHE_CAPACITY` is no longer a constant
variable, so source that used it in an annotation value, `case` label, or another compile-time constant
expression must replace that use with a primitive constant.

4.7.0 also generalizes `RawConnectionOperation<R>` to
`RawConnectionOperation<C extends Connection, R>` so the typed `useRawConnection(Class<C>, ...)` overload can
expose concrete driver connection APIs without a second callback abstraction. The functional method still
erases to `(Connection) -> Optional`, so ordinary previously compiled call sites retain JVM linkage and inline
one-argument lambdas remain source-compatible. This is not a blanket guarantee for reflective consumers:
inspecting the generic interfaces of a callback implementation compiled against the old one-argument form can
fail on the new two-argument declaration. Recompile such implementations. Source that explicitly names the
interface must add `Connection` as its first type argument.

At the start of the 4.8.0 cycle, the comparison baseline advanced to 4.7.0. The four intentional removals
listed below had narrowly scoped exceptions during that cycle. They are now part of the 4.8.0 baseline and
no longer have compatibility-check exclusions.

### Intentional API and behavior changes in 4.8.0

4.8.0 is an explicitly documented exception to the usual minor-release compatibility expectation.
`Database.with(dataSource, databaseType)` replaces `Database.withDataSource(dataSource)` and
`Database.Builder.databaseType(...)`. Both arguments are required and must be non-null; the database type
is fixed when the builder is created. Autodetection has been removed, including the public
`DatabaseType.fromDataSource(...)` and `DatabaseType.fromConnection(...)` helpers. These four removed methods
had individual japicmp exceptions in the 4.8.0 cycle; those exceptions were removed when the baseline
advanced to 4.8.0. Update construction calls and recompile consumers against 4.8.0.
Choose `DatabaseType.GENERIC` explicitly for a database without dedicated dialect support. Building a
`Database` and reading its type do not acquire connections.

Built-in LOB materialization now has per-value limits: 16 MiB binary and 8,388,608 UTF-16 code units for characters.
Applications that require larger detached values must configure limits or call `unboundedLobMaterialization()`.
The LOB configuration APIs are additive; package-private execution and mapping internals have changed
substantially and are not extension points. Existing custom mapping SPIs keep their ordering, null, and fallback contracts.

Java 17 remains the minimum runtime, and core retains zero runtime dependencies. Refer to the 4.8.0 changelog
migration notes for LOB ownership, scoped savepoint thread ownership, timing semantics, and notification lifecycle.

### Intentional API and storage changes in 4.9.0

4.9.0 is another explicitly documented exception to the usual minor-release compatibility expectation.
`ParameterRedactor.redactParameter(StatementContext<?>, Integer, Object)` now returns non-null
`Optional<Object>` instead of `Object`. This is the single functional redaction method; name-aware policies
read `context.getParameterNames().get(index)`, with a null-safe check for unknown names. Implementations and lambdas must
return `Optional.of(value)`, `Optional.ofNullable(value)` or `Optional.empty()`. Empty displays a null slot;
a null Optional violates the contract. Built-in `none()` and `redactAll()` configuration calls are unchanged.
A pre-typed `Optional<String>` is not an `Optional<Object>`; widen it with `display.map(value -> (Object) value)`.

Update and recompile redactor implementations, direct callers and dependent libraries against 4.9.0.
A redactor lambda or implementation compiled against 4.8.0 can fail with `AbstractMethodError` when it is
first invoked by diagnostics; this need not fail at startup. Old direct bytecode targeting the Object-returning
method descriptor can fail with `NoSuchMethodError`. A source call assigned to `Object` still compiles after
upgrading but now receives an Optional, so audit direct callers rather than relying on compilation alone.
On a SQL-error diagnostic path, Pyranid preserves the original SQL failure and uses its fail-closed parameter
display fallback; that containment does not make an old implementation compatible.

Legacy temporal reads into `java.sql.Timestamp`, `java.sql.Date` or `java.util.Date` now fail for PostgreSQL infinity and unrepresentable values; matching native `java.time` sentinels retain their existing contract. Failure-derived interruption from `participate()` is not newly published while an owner remains bound on the same thread; handled cancellation requires an explicit rethrow or re-interrupt. Custom hooks inspecting `TargetType.getArrayComponentType()` receive the declared generic component before erasure. These are behavior migrations, documented in the [4.9.0 migration notes](CHANGELOG.md#release-4-9-0).

SQLite's fixed-width timestamp writes are a storage-format migration. Reading legacy text still works,
but equality predicates, joins, `UNIQUE`/`ON CONFLICT` keys, `GROUP BY`/`DISTINCT`, optimistic-lock comparisons,
ordering and ranges can distinguish old and new strings representing the same value. Instant-bearing writes
normalize to UTC and do not preserve the original offset. Choose local-wall-clock versus instant semantics
per column, normalize existing text with full precision, and check for canonical-key collisions before rewriting.
Use the [tested SQLite migration recipe](docs/sqlite-timestamp-migration.md); no automatic data migration occurs.

MySQL/MariaDB instant-bearing writes without identifying zoned-target metadata now use a local timestamp in
`Database.timeZone`. Older versions let the JDBC driver's own zone policy control those values. When the
database, driver and session zones differ, rebinding the same instant can therefore produce a different stored
value even if a symmetric Java round trip succeeds. Audit actual server values, equality/join predicates,
`UNIQUE`/upsert keys and optimistic-lock comparisons before mixed-version writes. Set all relevant zone policies
explicitly and reconcile existing rows under the application's intended semantics; no automatic rewrite occurs.
See the [upgrade checklist](CHANGELOG.md#upgrading-to-490-action-required) and [temporal binding contract](README.md#supported-jdk-types).

Oracle UUID values in identified character columns now bind as canonical 36-character UUID text. Existing
32-hex-digit character data and 32-character column widths need migration; RAW(16) storage is unchanged.
See the [4.9.0 migration notes](CHANGELOG.md#release-4-9-0). Java 17 remains the minimum runtime.

Oracle's recognized parameter-metadata parser failure permits NULL/interval-zero fallback even in a warm JVM,
but nonnull temporal values fail when that failure removed identifying target metadata. This prevents a new
fallback from silently storing a different instant. Use a SQL cast matching the target timestamp family or an
explicit custom binder; a previously obtained timestamp type code remains usable. Ordinary ambiguous Oracle
metadata, including unsupported MERGE metadata, retains the configured ambiguous timestamp strategy. See the
[temporal binding contract](README.md#supported-jdk-types).

PostgreSQL batches retain stable target-type evidence across groups and chunks. With a custom binder or
foreign parameter-metadata wrapper, first requesting a previously uncached parameter type after an earlier
group has bound values can fail with SQLState `0A000` when that evidence cannot be frozen safely. SQL NULL can
use an untyped bind without target-dependent conversion. This prevents
temporal values from silently following an earlier group's input type. Use native pgjdbc/Yugabyte metadata,
homogeneous groups, separate statements, or an explicit custom binder for that position. Custom callbacks and
foreign metadata getters retain their normal ordering; Pyranid does not bypass a metadata wrapper via `unwrap`.

`SqlInterval` is an additive public value type for explicit native interval binding/mapping in 4.9.0. It keeps
calendar months/days separate from elapsed time; conversions to Duration/Period are explicit and conservative.
Oracle/GENERIC zero binding requires recognizable target-family metadata or a custom native-zero binder.
Column qualifiers, fractional precision and SQL coercions can still change stored fields, and wider database
year ranges can exceed its int32 total-month representation. Existing plain Duration/Period pass-through,
matching driver-native properties, SQL NULLs, custom-hook precedence and Optional-property rejection remain
unchanged. This adds no runtime dependency or compatibility-check exemption. See the
[interval binding](README.md#sql-interval-binding) and [mapping](README.md#sql-interval-mapping) contracts.

### Historical compatibility notes

The following intentional changes predate the current japicmp baseline and are kept here for the record:

* `Database#transaction(TransactionIsolation, ...)` (two overloads) - replaced by
  `TransactionOptions`-based overloads.
* `DatabaseException#isUniqueConstraintViolation()`, `#isForeignKeyViolation()`, `#isDeadlock()`,
  `#isTransient()` - return types changed from primitive `boolean` to boxed `Boolean` in 4.4.0, shortly
  after their 4.3.0 introduction and before meaningful adoption.

## Database compatibility

Pyranid has a first-class [`DatabaseType`](https://javadoc.pyranid.com/com/pyranid/DatabaseType.html) for the
databases below. Select the matching type when calling `Database.with(dataSource, databaseType)`. For other
databases, select `GENERIC` explicitly; it still provides named parameters, result mapping, transactions, and
batching, but classifies exceptions only by standard SQLState.

| Database | `DatabaseType` | Integration leg |
| --- | --- | --- |
| PostgreSQL | `POSTGRESQL` | Testcontainers, gating |
| MySQL | `MYSQL` | Testcontainers, gating |
| MariaDB | `MARIA_DB` | Testcontainers, gating |
| SQLite | `SQLITE` | in-process, gating |
| DuckDB | `DUCK_DB` | in-process, gating |
| SQL Server | `SQL_SERVER` | Testcontainers, advisory |
| Oracle | `ORACLE` | Testcontainers, advisory |

### Wire-compatible databases

Several databases speak another database's wire protocol and can be configured with that database's type.
Except for the scoped YugabyteDB smart-driver and notification coverage described below, Pyranid does not test
these and makes no compatibility promise about them. They work to the extent that the configured dialect's
assumptions hold. Treat the table as a starting point for your own verification rather than a support statement
beyond those explicit YugabyteDB claims.

The manual observations below were measured on **2026-08-29** against these versions. Except for the pinned
YugabyteDB advisory leg, nothing re-verifies them automatically, so an entry is only as current as that date -
check your own versions before relying on it.

| Engine | Version observed | Driver |
| --- | --- | --- |
| CockroachDB | v26.2.6 (CCL) | pgjdbc 42.7.13 |
| YugabyteDB | 15.12-YB-2026.1.1.1-b0 observed manually; 2026.1.1.1-b2 in advisory CI | pgjdbc 42.7.13, and `com.yugabyte` smart driver 42.7.3-yb-4 |
| TiDB | v7.5.1 and v8.5.3 | MySQL Connector/J |
| Vitess / PlanetScale | 8.0.43-Vitess | MySQL Connector/J |
| StarRocks | reports MySQL 8.0.33 | MySQL Connector/J |
| H2 | 2.4.240 | bundled |
| HSQLDB | 2.7.4 | bundled |
| Apache Derby | 10.17.1.0 | bundled |

| Database | Database type to configure | Observed behavior |
| --- | --- | --- |
| CockroachDB | `POSTGRESQL` | Constraint, timeout, generated-key, JSONB, and streaming behavior match PostgreSQL. Two divergences below. |
| YugabyteDB | `POSTGRESQL` | Matches PostgreSQL for the behavior examined with either stock pgjdbc or the explicitly supported `com.yugabyte` smart driver. Notification availability depends on server version and configuration - see below. |
| Amazon Aurora DSQL, Neon, Supabase, AlloyDB, TimescaleDB | `POSTGRESQL` | Genuine PostgreSQL wire and engine; no known divergence. Not examined directly. |
| TiDB | `MYSQL` | MySQL vendor error codes come through; deadlock, lock-wait timeout, duplicate key, and foreign key all classify. One retry gap below. |
| PlanetScale / Vitess | `MYSQL` | Classification matches MySQL. `queryTimeout(...)` does not work - see below. |
| StarRocks | `MYSQL` | **Unsafe. See the warning below.** |
| H2, HSQLDB, Apache Derby | `GENERIC` | Standard SQLStates; constraint and retry classification work. |

#### StarRocks is not safe to use with Pyranid

StarRocks uses the MySQL wire protocol, but configuring it as `MYSQL` does not give it MySQL transaction
guarantees. Observed: `Connection::rollback()`
is a no-op (the row survives a rolled-back transaction), and inserting a duplicate primary key raises no error
at all (the row is silently upserted). Pyranid's closure-based transaction contract - the body throws, Pyranid
rolls back, your data is untouched - therefore does not hold, and no exception is raised to warn you. Do not
use StarRocks as a transactional database through Pyranid. The same caution applies to other analytics engines
that adopt the MySQL wire protocol without MySQL's transactional semantics.

#### Divergences worth knowing

* **CockroachDB has no `LISTEN`/`NOTIFY`.** `PostgresDialect` advertises notification support because the
  database is configured as `POSTGRESQL`, so
  [`Database::isNotificationListeningSupported()`](https://javadoc.pyranid.com/com/pyranid/Database.html#isNotificationListeningSupported())
  can report that the dialect and driver adapter are available. Registration and sending fail at runtime.
  As of 4.7.0 Pyranid translates CockroachDB's `42601`/`42883` failures on its own generated notification SQL
  to `UnsupportedOperationException` with an explanatory message.
* **CockroachDB never reports a deadlock.** Lock-cycle aborts arrive as SQLState `40001`, not `40P01`, so
  [`DatabaseException::isDeadlock()`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html#isDeadlock())
  never returns `true`. Key retry logic on `isSerializationFailure()` or `isTransient()`, both of which do fire.
  The same applies to any optimistic-concurrency engine, including Amazon Aurora DSQL.
* **TiDB optimistic write conflicts are unclassified.** They arrive as SQLState `HY000` with vendor code
  `9007` ("try again later"), which matches none of Pyranid's predicates - `isTransient()` included - so a
  `RetryPolicy` will not retry them. Supply a custom `RetryPolicy` that inspects the vendor code if you run
  TiDB in optimistic transaction mode.
* **YugabyteDB `LISTEN`/`NOTIFY` is Early Access and configuration-gated.** It is available in YugabyteDB
  v2025.2.3 and later, disabled by default, and requires `ysql_yb_enable_listen_notify=true` on both Masters
  and TServers. The observed 2026.1 default configuration returned SQLState `0A000` ("LISTEN/NOTIFY is
  disabled"). Pyranid reports that failure on its own generated notification SQL as
  `UnsupportedOperationException`; the message describes the feature as unavailable in the current server
  version or configuration rather than unimplemented. `isNotificationListeningSupported()` checks only the
  configured dialect and loadable driver adapter, not the YugabyteDB flag. See YugabyteDB's
  [`LISTEN`/`NOTIFY` documentation](https://docs.yugabyte.com/stable/api/ysql/the-sql-language/statements/cmd_listen_notify/).
* **The YugabyteDB smart driver is explicitly supported as of 4.7.0.** Earlier releases referred to
  `org.postgresql.util.PGobject`, `PSQLException`, `PGConnection` and `PGNotification` by name, so on the
  `com.yugabyte` fork `Parameters.json(...)` and `Parameters.vectorOfDoubles(...)` failed and notification
  support reported itself unavailable. The supported pgjdbc and `com.yugabyte` types are now resolved at
  runtime without static driver-type linkage; connection wrappers are unwrapped when they expose the driver's
  API. Pyranid does not make a compatibility promise for arbitrary repackaged pgjdbc forks.
* **`queryTimeout(...)` does not work on Vitess/PlanetScale.** Connector/J implements it with `KILL QUERY`,
  which vtgate rejects (`VT07001`). Express timeouts in the proxy or the query instead.
* **H2 and HSQLDB report referential integrity in both directions.** Each uses SQLState `23503` for one
  direction of a foreign-key violation and a sibling code for the other (H2 `23506`, HSQLDB `23504`). As of
  4.7.0 `GENERIC` recognizes all three, so `isForeignKeyViolation()` is correct on both engines.

## Supported JDKs

* **Source/binary baseline:** Java 17 (`<release>17</release>`).
* **Tested continuously:** JDK 17, 21, and 25 (unit suite); database integration tests run on JDK 21
  against PostgreSQL, MySQL, MariaDB, SQL Server, and Oracle via Testcontainers, and SQLite and DuckDB
  in-process. The SQL Server and Oracle legs are advisory (non-gating) in CI.
* Pyranid uses no `sun.misc.Unsafe`. Optional driver bridges normally invoke public APIs, including the
  reflective PostgreSQL transaction-state read used for pre-commit validation. The native pgjdbc/Yugabyte
  parameter snapshot is an explicit exception: it uses `trySetAccessible` on the exact native metadata class's
  private connection/OID fields to detach mutable input types. This optimization is optional. If layout or
  encapsulation restrictions deny access, Pyranid retains protected, ordered metadata lookups; a late batch
  conversion without stable target evidence can fail with `0A000` instead of guessing. SQL NULL can use an
  untyped bind. Normal use does not require opening driver packages, but qualifying a JDK/module/driver/pool
  combination must include this fallback behavior; future private-layout or access changes can disable the
  optimization. Pyranid does not automatically add module-opening flags or bypass foreign metadata wrappers.

## Dependencies

The core `pyranid` artifact declares **zero runtime dependencies** - enforced at build time by a
Maven Enforcer `bannedDependencies` rule and visible in the published POM. Compile-time-only dependencies are
`provided` scope and never required for ordinary runtime use. The PostgreSQL driver is used for optional rich
error metadata, notification receive, live pre-commit state reads and the native parameter-type snapshot;
PostgreSQL notification sending remains pure SQL. These bridges have no static driver-type linkage.

The current tested DuckDB JDBC driver version is **2.0.0.1**. Pyranid uses it only in test scope and does not force
it onto application classpaths; applications that connect to DuckDB must provide the driver themselves. Newly
created DuckDB 2.0 databases use a format older DuckDB drivers cannot read. See the
[DuckDB migration guide](https://www.duckdb.org/docs/2.0/operations_manual/migration) before upgrading
persistent database files. MariaDB integration tests use Connector/J **4.0.0**, including its default
verified TLS and JDBC transaction semantics; applications choose and configure their own driver version.

The supported pgjdbc minimum for notification receive remains **42.7.13**; the current test suite uses
**42.7.14**. pgjdbc remains a Maven
`provided` dependency. Applications that receive PostgreSQL-family notifications must supply pgjdbc 42.7.13 or
newer, or the explicitly supported YugabyteDB smart driver, at runtime. Ordinary Pyranid use and PostgreSQL
notification sending do not require the receive adapter. Other repackaged pgjdbc forks are not supported.

## Notification integration topology

Notification integration CI runs on JDK 21 and covers these PostgreSQL topologies and failure modes:

* direct PostgreSQL notification delivery, transaction behavior, interruption, and listener termination through
  `pg_terminate_backend` using the configured `pgvector/pgvector:pg17` PostgreSQL image;
* two bounded, non-TLS scripted-proxy cases that fragment PostgreSQL asynchronous-notification frames and verify
  the pgjdbc receive-integrity guard;
* a listener `Database` backed by PgBouncer session pooling using the configured
  `edoburu/pgbouncer:v1.25.2-p0` image; and
* an ordinary application `Database` backed by PgBouncer transaction pooling together with a distinct
  session-pooled listener `Database`, both routed to the same PostgreSQL primary.

CI does not use PgBouncer transaction or statement pooling as a listener source and does not claim deterministic
rejection of those unsupported modes. It also does not currently provision a PostgreSQL recovery standby or the
optional half-open Toxiproxy topology. A separate advisory integration leg runs a send/receive smoke test against
YugabyteDB 2026.1.1.1 with `ysql_yb_enable_listen_notify=true` on Masters and TServers, using smart driver
42.7.3-yb-7. Isolated unit coverage additionally exercises context-class-loader discovery, pooled-wrapper
unwrapping, notification mapping, and reflected failure identity for the `com.yugabyte` API.
