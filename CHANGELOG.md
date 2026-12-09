# Changelog

All notable changes to Pyranid will be documented in this file.

<a id="release-4-10-0"></a>

## 4.10.0

### Upgrading to 4.10.0: action required

- **Recompile integrations.** Remove the deprecated mapper-cache setter and constant. Update `Query` overrides, callback result types, ambiguous untyped mapper arguments and `StatementContext.Builder` chains. Check calls that passed a list as one parameter. `listOf`, `setOf` and `mapOf` now snapshot their input collections. [Member removals](COMPATIBILITY.md#intentional-removals-in-4100) · [Source migrations and examples](COMPATIBILITY.md#source-changes-in-4100)
- **Review JDBC callbacks.** The two standard raw connection forms and the JDBC objects supplied to mapper, binder, customizer and metadata callbacks are guarded. Read cursors and vendor data in scope. Keep JDBC work on the callback thread except for the documented cross-thread statement cancellation. Watchdogs should handle a late cancel as a closed-statement `SQLException`. Check code that uses vendor casts, conditional unwrapping, custom type maps or native savepoint calls. Compare mapped locators with like views and check driver containers for keys that become equal after mapping. On PostgreSQL request `PgConnection.class` for typed raw access. [Behavior changes](COMPATIBILITY.md#behavior-changes-in-4100)
- **Move dependent work out of standalone PostgreSQL stream callbacks.** The private transaction retains locks through callback return, even after consuming or closing the stream. Run dependent statements after return or put both operations in an explicit transaction. Leave an iteration loop after early close. Let a failed step propagate to preserve its retry classification. Continuing after a failure or early close can fail the callback, and undeclared checked exceptions from mapping may now arrive wrapped. [Stream migration details](COMPATIBILITY.md#behavior-changes-in-4100)
- **Review SQLite pool settings and retries.** A driver-observed implicit rollback or premature commit can stop even a managed read. Propagate failures from typed raw callbacks and reconcile durable state on `IN_DOUBT`. Rollback after lock contention on a cold connection avoids a second `busy_timeout` wait. A pool with autocommit disabled must expose a verifiably active transaction at begin. Cleanup can return an empty `DEFERRED` transaction to a manual pool or close a connection the pool must replace. Handle both new physical-begin failure phases in metrics collectors. With Xerial’s `explicit_readonly`, review transaction mode, module access, pool validation and `query_only`. A failed re-begin after an observed completion can now report that completion, and a proven rollback after a lock failure can qualify for retry. [SQLite outcomes and pool behavior](COMPATIBILITY.md#behavior-changes-in-4100)
- **Audit SQL and temporal projections.** Use named parameters supported by the configured dialect and include query construction and binding in error handling. Check driver-specific date strings, infinity, zero dates and offset-bearing text before migrating scalar `java.time` projections. SQLite timestamp writes now reject a custom format that could produce Pyranid’s own timestamp text. [SQL and temporal changes](COMPATIBILITY.md#behavior-changes-in-4100)
- **Plan incremental imports around durable rows.** The count consumer sees only completed chunks. With standalone autocommit a failing chunk can already contain committed rows, including later rows. Reconcile stable keys before resuming or use an explicit transaction. Supply distinct mutable parameter values and arrange cancellation in the producer if needed. [Batch execution](https://www.pyranid.com/docs/statements)

### Removed

- Removed `ResultSetMapper.DEFAULT_PREFERRED_COLUMN_MAPPER_CACHE_CAPACITY` and `ResultSetMapper.Builder.preferredColumnMapperCacheCapacity(Integer)`. Both were deprecated in 4.5.0 after preferred-mapper caching was discontinued. Delete calls to the setter and references to the constant, then recompile. [Compatibility details](COMPATIBILITY.md#intentional-removals-in-4100)

### Added

- `TransactionRetryResult.getCompletion()` returns the final attempt’s completion, including a normally returning rollback-only attempt.
- `Query.executeBatchIncrementally(Iterable, Consumer)` streams input in bounded chunks and reports JDBC update counts per chunk. Its default chunk size is 500. The input can be a lazy source such as `stream::iterator`.
- `RowMapper<T>` projections work with single-row, list, stream and DML-returning terminals. `Row.as(Class)` delegates to the effective result-set mapper. An argument with no type of its own, such as a `null` literal or Mockito `any()`, is now ambiguous for those terminals. [Upgrade notes](COMPATIBILITY.md#source-changes-in-4100)
- `Parameters.sqlArrayOf(typeName, elementClass, list)` preserves the Java array type even for an empty list. `SqlArrayParameter.getElementList()` provides safe list access across factories. The existing list-only factory keeps its 4.9 `Object[]` representation.
- `MetricsCollector.PhysicalTransactionBeginFailurePhase.INSTALL_SQLITE_ROLLBACK_LISTENER` identifies a listener setup failure after connection acquisition. `CHECK_SQLITE_TRANSACTION` identifies a SQLite connection acquired with autocommit disabled on which SQLite has no transaction open, or on which Pyranid could not check.

### Changed

- The default `InstanceProvider` caches each record type's canonical constructor across rows.
- Custom row mappers can read a borrowed JDBC cursor without allocating a view-tracking map for each row. Additional JDBC views are tracked on demand and still expire when the callback returns.
- Common indexed scalar getters on borrowed result sets call the driver directly after checking the callback's lifetime and thread.
- When fetching SQLite rows as maps, the default mapper reuses validated column labels and column readers within a managed query. For native Xerial metadata it can reuse a reader while the storage class stays the same. It checks the JDBC type and type name when the storage class changes or could represent either a BLOB or SQL NULL.
- When fetching DuckDB rows as maps, the default mapper reuses validated column labels and column readers within a managed query while its native result metadata stays the same.
- Binding ordinary scalar fields in a DuckDB SQL STRUCT skips parsing the field declaration. Timestamp values still use the declared type to select the correct time zone conversion.
- Mapped JDBC views preserve driver text, so pgjdbc can bind a mapped array on plain JDBC or a typed raw connection. Ordinary `RowId` values retain their native representation. When a mapped value does not fit a property, its diagnostic identifies the JDBC view and the driver class. [Upgrade notes](COMPATIBILITY.md#behavior-changes-in-4100)
- Guarded JDBC access now covers statement customization, binding, row and column mapping, and database metadata reads, including nested JDBC objects. Built-in mapping rejects live cursor results. Use a row mapper to read them within the callback. When a connection type map maps a name to a `SQLData` class or an Oracle factory, built-in mapping and guarded callbacks refuse values the driver might convert with it, such as structured, distinct and `REF` columns, columns whose type name matches a map key, and elements of SQL arrays of those types. A returned `java.sql.Array` is also refused if its elements are arrays. Read them through a typed raw connection, for example `useRawConnection(OracleConnection.class, callback)`. [Upgrade notes](COMPATIBILITY.md#behavior-changes-in-4100)
- `useRawConnection(Connection.class, callback)` now supplies the same guarded JDBC handle as `useRawConnection(callback)`. To obtain an unguarded driver connection, pass the driver-specific connection type explicitly. [Upgrade notes](COMPATIBILITY.md#behavior-changes-in-4100)
- Guarded JDBC objects that callbacks receive or create work only on the callback's thread. Calls from other threads throw `IllegalStateException`. Another thread may still call `Statement.cancel()` on a statement a raw connection callback or metadata reader created, until the callback calls its `close()` or returns. After either event, `cancel()` throws `SQLException("Statement is closed")` with no SQLState and never reaches the driver. The callback's `close()` of a statement, and its return, wait for a cancel in progress, however long the driver takes. A statement captured in `Query.customize(...)` keeps its cross-thread `cancel()` until Pyranid starts closing the statement. After that, `cancel()` throws `SQLException`, as JDBC specifies for a closed statement. [Upgrade notes](COMPATIBILITY.md#behavior-changes-in-4100)
- SQL compilation and binding now report dialect-specific placeholder errors before execution. A SQLite wrapper that hides the native rollback listener requires savepoint recovery to continue after a recorded JDBC failure. [Upgrade notes](COMPATIBILITY.md#behavior-changes-in-4100)
- Parameters that Pyranid only reads now accept subtypes, and callbacks that Pyranid only calls accept consumers of supertypes: `bindAll`, `executeBatch`, the `fetchStream(...)` functions, the `RowMapper` terminals, the transaction, savepoint and `participate` operations, `useRawConnection`, completion observers, post-transaction operations, custom mapper and binder lists, and `StatementContext.Builder.parameters(List)`. So `bindAll(Map<String, String>)`, `executeBatch(...)` with a `List<Map<String, Integer>>` or a `stream.toList()` result, a `ReturningTransactionalOperation<Car>` where an `Optional<Vehicle>` is expected, a `fetchStream(...)` function declared for a supertype, and a `Consumer<Object>` as a completion observer or post-transaction operation now compile. `StatementContext.Builder.parameters(List)` now takes a `List<String>`, which 4.9 could silently pass to `parameters(Object...)` as a single parameter. **Source break:** a `Query` implementation or wrapper that overrides `bindAll`, `executeBatch` or `fetchStream(Class, Function)` with the 4.9 parameter types no longer compiles (javac reports a name clash) and must declare the new types. `StatementContext.Builder` methods now return `Builder<T>` and `build()` returns `StatementContext<T>`, not raw types, so assigning `StatementContext.with(...).build()` to a `StatementContext<Void>` now needs `StatementContext.<Void>with(...)`. Code compiled against 4.9 keeps working. [Upgrade notes](COMPATIBILITY.md#source-changes-in-4100)
- `RowMapper.map`, `ReturningTransactionalOperation.perform` and `RawConnectionOperation.perform` return `Optional<? extends T>`, so a lambda or method reference may return a subtype's optional where a supertype is expected: `List<Vehicle> vehicles = query.fetchList(row -> row.as(Car.class))` and `Optional<Vehicle> vehicle = database.transaction(() -> findCar())` now compile. **Source break:** code that calls one of these methods itself gets `Optional<? extends T>`, so `Optional<Car> car = mapper.map(row)`, `.orElse(someCar)` on its result, and a Mockito `when(...).thenReturn(Optional.of(...))` stub of it no longer compile. An implementing class may keep declaring `Optional<T>`, but one that returns another callback's result, such as a decorator, must convert it, as in `return delegate.perform().map(value -> value)`, or declare `Optional<? extends T>`. [Upgrade notes](COMPATIBILITY.md#source-changes-in-4100)
- `Parameters.listOf`, `setOf` and `mapOf` copy their collection, so `listOf(Vehicle.class, cars)` accepts a `List<Car>`. Binders receive an unmodifiable copy with nulls and order kept, and changes to the collection after the call no longer reach the statement. `setOf` and `mapOf` throw `IllegalArgumentException` for a set or map holding two different elements or keys that are equal under `equals`, such as one backed by an `IdentityHashMap`, and copy a synchronized collection under its lock. [Upgrade notes](COMPATIBILITY.md#behavior-changes-in-4100)
- SQLite’s built-in binder refuses timestamp parameters when `date_string_format` could produce Pyranid’s own nine-digit text (for example, `yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSS`). This prevents the driver from reading nanoseconds as milliseconds. The affected types are `LocalDateTime`, `Instant`, `OffsetDateTime`, `ZonedDateTime`, `java.sql.Timestamp` and `java.util.Date`. [Upgrade notes](COMPATIBILITY.md#behavior-changes-in-4100)
- Temporal text mapping now accepts date-only input for instant-bearing record and bean properties and single-digit JDBC date and time fields. A scalar `ZonedDateTime` keeps the offset in offset-only text. `LocalTime` requires time-only text. Region-qualified ISO timestamps remain valid for `Instant`, `OffsetDateTime` and `LocalDateTime`. Under a custom SQLite JDBC date string format, scalar results keep the driver's conversion of all text except the exact form Pyranid's own `java.time` binding writes, as in 4.9, so an invalid date can roll forward there. [Upgrade notes](COMPATIBILITY.md#behavior-changes-in-4100)

### Fixed

- SQLite record, bean and scalar mappings now follow the current row’s storage class. Previously, row order could turn a BLOB in a `DATETIME` column into an epoch timestamp or allow an oversized BLOB through the configured materialization limit.
- SQLite built-in mapping now checks each row against the connection's configured JDBC type converters. A later row can have a different SQL type name from the first row in the same column.
- Calling `parallel()` on the stream supplied to a transactional `fetchStream` callback keeps JDBC cursor traversal on the opening thread. Previously, a worker could exhaust the cursor and cause the transaction to roll back.
- SQLite line comments now extend through a bare carriage return to the next line feed or end of input. PostgreSQL queries can use qualified JSON operators such as `OPERATOR(pg_catalog.?)` with named parameters.
- PostgreSQL multidimensional array constructors such as `ARRAY[[:a, :b], [:c, :d]]` now recognize named parameters in each dimension.
- PostgreSQL array slices such as `items[lo:hi]` preserve both SQL bounds, and a comment before `[:idx]` preserves the bound index. Use `items[: hi]` for a slice with an omitted lower bound.
- Rolling back to or releasing a savepoint created by a different Pyranid transaction now throws `IllegalArgumentException` before reaching JDBC. On SQLite, a matching savepoint name could previously undo writes or release a savepoint in the current transaction.
- Direct calls to the default `ResultSetMapper.map(...)` now check the current schema for each record or bean row. Previously, SQLite could reuse the same cursor for a second query with reordered columns and silently assign values to the wrong properties.
- If the driver throws while closing a guarded statement created in a raw JDBC or metadata callback, a later `close()` on the same view reports the earlier failure. Pyranid calls the driver's `close()` only once because the driver may already have recycled the statement.
- Mapping materialized SQL arrays with plain element types, such as PostgreSQL integer arrays, skips per-element JDBC checks and temporary identity tables. Plain scalar elements in typed list and array mappings also skip the callback-context lookup.
- Reading DuckDB maps with short lists of ordinary values avoids allocating identity tables per row. Larger nested containers, cycles, and JDBC handles still use the full traversal.
- Binding a DuckDB SQL ARRAY now formats the element type description only when reporting an unsupported temporal target, reducing allocation for large arrays.
- Standalone PostgreSQL cursor transactions wait for the stream callback and close handlers to succeed before committing, including when the callback consumes the entire result.
- A stream no longer ends quietly after a failed step. In 4.9, once fetching or mapping a row failed, `hasNext()` on the stream's iterator returned `false`, so a callback that caught the failure and kept iterating processed part of the result, and its transaction could commit. The next attempt to advance the cursor now throws `IllegalStateException` with the failure as its cause. The first cursor advance after an early close also throws `IllegalStateException`. The iterator can still deliver a row that `hasNext()` buffered before close. After either `IllegalStateException` the iterator reports no more rows, and a callback that catches that exception and returns normally makes `fetchStream` throw `IllegalStateException`. A checked exception that a `RowMapper` or `ResultSetMapper` throws without declaring it (Kotlin, sneaky throws), or that the driver throws that way from `ResultSet.next()`, now ends the stream as a `DatabaseException`; in 4.9 a callback that caught one from a `ResultSetMapper` or the driver could iterate on. [Upgrade notes](COMPATIBILITY.md#behavior-changes-in-4100)
- SQLite managed transactions stop accepting new work after a driver-observed implicit rollback. The refusal is a distinct exception, and a proven rollback reports `ROLLED_BACK`. Another Xerial listener can interrupt notification delivery, so after a failed operation or unguarded JDBC, Pyranid also checks the engine before allowing more managed work or commit. A missing transaction leaves the outcome `IN_DOUBT` and prevents replay. So does a commit before Pyranid's own, which the listener sees whether it came as SQL text or through an unguarded handle: Pyranid then refuses further managed work and its own commit, and rolls back whatever is still open. Without the listener, a transaction whose callback received an unguarded JDBC handle also reports `IN_DOUBT` after a rollback, because that handle could have committed unseen. So does a transaction in which a guarded `Statement.executeUpdate` of SQL text failed with anything but a `SQLException`, the sign of a commit listener that threw before Pyranid's and could have hidden a commit that a later statement in the text followed with `BEGIN`. Lock contention or a pending interrupt can block that check, for example on a connection that has not yet loaded the schema in rollback-journal mode. Pyranid then refuses each managed step, commit included, with the driver's failure as the cause, so lock contention stays transient. The refusals end once the check can run or, outside an unguarded JDBC callback, a rollback to an existing savepoint succeeds. A refusal undoes nothing. Rollbacks, at completion or to a savepoint, do not wait for the check: SQLite accepts them only inside a transaction, so a successful rollback settles it. A successful completion rollback reports `ROLLED_BACK`, so a retry policy that accepts the failure can replay the attempt. That also holds after a check that failed in an unknown way, provided Pyranid's rollback listener is installed, the transaction used no unguarded JDBC handle, and no such guarded call failed that way. Around rollbacks, Pyranid checks only after one fails in a way that can mean the transaction was gone, to report whether SQLite had already ended it.
- SQLite connections that Pyranid would discard are reset before release. Xerial ignores JDBC `abort()`, so after SQLite ended a transaction on its own, for example through `INSERT OR ROLLBACK`, `RAISE(ROLLBACK)` or an interrupt, or after a `BEGIN IMMEDIATE` or `BEGIN EXCLUSIVE` failed on a lock, the connection could go back to a pool such as HikariCP with JDBC autocommit off and no transaction open. Later transactions on it never began, so their statements committed one at a time. 4.9 behaves the same. Pyranid now rolls back whatever is still open and restores the connection, or closes Xerial's connection if it cannot, and refuses to begin on a connection acquired in that state. [Upgrade notes](COMPATIBILITY.md#behavior-changes-in-4100)
- SQLite completions report what SQLite did when Xerial then fails to begin the next transaction. Under `IMMEDIATE` or `EXCLUSIVE` `transaction_mode`, Xerial's `commit()` and `rollback()` send `BEGIN` right after `COMMIT` or `ROLLBACK`, and another writer's lock can fail it. With Pyranid's rollback listener, such a commit now reports `COMMITTED` when the listener saw it and no rollback, and such a rollback `ROLLED_BACK`, rather than `IN_DOUBT`, and Pyranid resets the connection. A `COMMIT` that fails before SQLite applies it and leaves the transaction open, for example under another connection's read in rollback-journal mode, reports `ROLLED_BACK` once the completion rollback succeeds, if Pyranid's listener could not have missed an earlier commit: it was the only commit listener on the connection from begin to commit, the transaction used no unguarded JDBC handle, and no guarded `Statement.executeUpdate` of SQL text failed with anything but a `SQLException`. A retry policy that accepts the failure can then replay the attempt. Otherwise a failed commit stays `IN_DOUBT`, as it does without the listener or behind a wrapper that replaces Xerial's exceptions. [Upgrade notes](COMPATIBILITY.md#behavior-changes-in-4100)
- Under SQLite's `explicit_readonly`, a read-only transaction, whether the transaction or the pool made the connection read-only, temporarily clears SQLite's `query_only` so Xerial can complete under `IMMEDIATE` or `EXCLUSIVE`, then restores its original value for the next borrower. A statement that ran while autocommit was on, such as HikariCP's validation query, no longer makes the next transaction's read-only setting or `DEFERRED` upgrade fail. When the upgrade's `BEGIN IMMEDIATE` fails on another writer's lock, the transaction, which Xerial ended with nothing written, reports `ROLLED_BACK` rather than `IN_DOUBT` if Pyranid's listener saw no commit and could not have missed one, under the same conditions, so a retry policy that accepts the lock failure can replay it. [Upgrade notes](COMPATIBILITY.md#behavior-changes-in-4100)
- If a `RowMapper` returns a null `Optional`, the caller receives a `DatabaseException` with the statement ID, SQL and redacted parameters. SQLite rollback-listener setup failures report a physical-begin failure after a successful connection acquisition.
- Temporary JDBC values created by a custom parameter binder through the supplied connection are freed after the statement or batch chunk finishes. This lets Oracle consume bound temporary BLOBs before cleanup.
- Named parameter compilation uses the configured dialect. Conflicting native markers fail before JDBC can shift bindings. Oracle SQL/JSON constructors accept compact numeric members such as `JSON_OBJECT('answer':42)`. MySQL and MariaDB distinguish arithmetic with two adjacent minus signs from a line comment.
- Under a custom SQLite JDBC date string format, text in the exact form Pyranid's own `java.time` binding writes is read as ISO-8601 by date and timestamp targets, and `LocalTime`, `OffsetTime` and `java.sql.Time` reject it, unless the format could write text of that form itself. In 4.9 the driver read it. Formats that prefix-match the text misread it silently, for example by taking its nine fractional digits as milliseconds. Under other formats, instant text failed, and local date-time text failed for date targets of text columns and was otherwise read correctly. In a column declared `DATE`, `LocalDate`, `java.sql.Date`, `java.sql.Timestamp` and `java.util.Date` results, records and JavaBeans keep the driver's reading. [Upgrade notes](COMPATIBILITY.md#behavior-changes-in-4100)
- Strict java.time text conversion rejects invalid dates and times in scalar and row mappings. Legacy date/time scalar targets can still use lenient driver conversions. Exact conversions from floating-point to integer targets preserve large representable integers.
- Public type-use annotations distinguish nullable projected rows and SQL-array elements from non-null JDBC update counts. `Row` declares its thread confinement.
- Notification listener setup recognizes server feature errors from the initial generated `UNLISTEN *` as well as from `LISTEN`.
- The payroll and receipt examples check affected rows and schedule side effects using transaction completion or a transactional outbox.

<a id="release-4-9-0"></a>

## 4.9.0

### Upgrading to 4.9.0: action required

1. **Recompile redactors and their callers.** The single three-argument method returns non-null
   `Optional<Object>`. Update implementations/lambdas, direct callers and pre-typed Optional values; read names
   from the context. See [the compatibility exception](COMPATIBILITY.md#intentional-api-and-storage-changes-in-490).
2. **Plan timestamp storage migration.** Normalize existing SQLite text before mixing equality/unique-key/
   optimistic-lock writes. On MySQL/MariaDB, compare the old driver/session policy with `Database.timeZone` and
   verify actual server values; the new configured-zone writes can differ. No automatic rewrite occurs. See
   [SQLite migration](docs/sqlite-timestamp-migration.md) and [temporal binding](README.md#supported-jdk-types).
3. **Migrate Oracle UUID text.** Widen 32-character columns, convert legacy 32-hex-digit values/referencing keys
   to canonical 36-character text, and audit collisions. RAW(16) storage is unchanged.
4. **Audit completion and retry handling.** PostgreSQL/DuckDB `transaction()` can now throw after a normal
   callback return when pre-commit validation refuses completion. Use the outcome API at the owner when needed;
   a callback value is not commit proof. Keep retry callbacks safe to replay and reconcile `IN_DOUBT` results.
5. **Check models and read targets.** Invalid Boolean text, Optional-valued mapped properties, invalid
   `@DatabaseColumn` declarations and unresolved generic setters now fail clearly. Legacy temporal targets reject
   PostgreSQL infinity/unrepresentable values; use matching `java.time` targets or explicit custom policies.
6. **Review named SQL containing bare `?` slots.** Non-PostgreSQL named queries reject unquoted positional
   placeholders before JDBC acquisition. Use named bindings; protected text and PostgreSQL operators retain
   their dialect rules. Custom hooks using generic array components must account for declared types before erasure.

The detailed migration notes below include supported alternatives, scope limits and driver-specific cases.

### Added

- SqlInterval supplies an immutable native-interval value with independent signed total months, calendar days
  and elapsed time, strict explicit Duration/Period conversions and field-wise equality. Built-in binding/mapping
  covers PostgreSQL (all text styles and binary reads), DuckDB, Oracle's two interval families and tested HSQLDB
  GENERIC support. Zero family selection, precision/range failures and column-coercion limits are explicit;
  existing Duration/Period pass-through, custom hooks, raw values and Optional-property rules remain unchanged.
  Cached row plans and weak scalar/custom-fallback hints reuse immutable interval-family declarations without
  changing hook precedence or retaining JDBC ownership.
- Opt-in ResultSetMapper.Builder.failOnUnmappedColumns(true) rejects unmapped source columns during standard
  bean/record planning, preserving default partial mapping, aliases, fan-out and scalar/Map/direct-STRUCT contracts.
- Opt-in ResultSetMapper.Builder.detachLobValues(true) detaches visible native Map/Object LOBs and Object-valued
  properties, recursively copying Java containers under existing LOB limits. Raw custom hooks, handled custom
  results, explicit JDBC handles and opaque scalar JDBC Struct/Array values retain their ownership/model rules.
- StatementContext.getParameterNames() and Builder.parameterNames(...) expose immutable expanded JDBC-slot
  names without a leading colon. Repeated/IN-list names remain aligned; unknown/conflicting batch slots use null.
  Name-aware ParameterRedactor lambdas read context.getParameterNames().get(index) through the single
  three-argument functional method, while secure masks retain precedence.
- `Database.transactionWithOutcome(...)` supplies a single-attempt `TransactionOutcome<T>` containing the final
  completion, database result, normally returned callback value and optional `RuntimeException`. All four returning/void
  and default/supplied-options overloads share the traditional transaction engine. Observers receive the same completion.
  Attempted values survive rollback and completion failures; a value alone is not commit proof. Cleanup or hook failures
  can accompany `COMMITTED`, and returned failures can include programming errors; rethrow failures the application
  does not recognize. Final `Error`s still escape after best-effort completion, and pre-boundary argument validation
  still throws. See the [outcome usage guide](https://www.pyranid.com/docs/transactions#obtaining-a-transaction-outcome).
  Shared pre-commit validation reads live PostgreSQL state through a loader-safe optional bridge and validates
  triggered opaque connections without inventing commit acknowledgment.
- Managed PostgreSQL parameter describes/type lookups use recoverable internal savepoints in manual-commit mode.
  Unique names avoid pgjdbc counter wrap and application-name collisions. A `25P02` rejection is recoverable
  when the physical driver confirms FAILED; uncertain setup/recovery visibly refuses completion. Native OID
  snapshots and execution-scoped resolvers preserve target evidence across parameters, delegates, rows and chunks.
  Known built-in lookups share the first protection window; unknown types/foreign wrappers retain ordered protection
  without speculative application callbacks. Unsafe late target-dependent conversions fail clearly; SQL NULL can
  bind untyped without inventing evidence for later values.

### Changed

- **Breaking:** ParameterRedactor.redactParameter(context, index, value) now returns non-null Optional<Object>.
  This three-argument method is the single functional redaction entry point. Implementations and lambdas must return
  Optional.of(value), Optional.ofNullable(value), or Optional.empty() instead of a bare object/null. Empty means
  a null diagnostic display entry; it never omits or shifts a parameter slot. A null Optional violates the contract.
  This deliberately breaks source and binary compatibility with 4.8.0 redactor implementations and direct callers;
  update and recompile them, including dependent libraries. Old implementations/lambdas can throw AbstractMethodError
  on their first diagnostic invocation; old direct Object-returning bytecode can throw NoSuchMethodError. A recompiled
  caller assigning the result to Object still compiles but receives an Optional. Audit those callers explicitly.
  A pre-typed Optional<String> must be widened, for example with display.map(value -> (Object) value).
  Built-in none()/redactAll() factories keep their existing configuration call sites.
- Independent transactions reject a proven connection reference already owned by an ambient transaction before
  reading/changing JDBC state or assuming ownership. A handled rejection leaves the original owner usable;
  distinct wrappers and unrelated threads still require correct exclusive leasing by the DataSource.
- SQL comment parsing follows the configured dialect: PostgreSQL/DuckDB/SQL Server retain nesting;
  Generic, MySQL/MariaDB, Oracle and SQLite end comments at the first closer. Dialect variants retain
  their own parameter bindings, positional-placeholder checks and parse-cache behavior.
- PostgreSQL pgjdbc-style question-mark escapes are accepted without being escaped again. Raw and
  pre-escaped operators retain named binding order, including operands with names such as :where.
- Listener setup rolls back inherited PostgreSQL server transactions even when JDBC reports autocommit,
  before clearing registrations and issuing LISTEN. Sanitation failures discard the connection.
- Statement metrics pair each executor attempt with one terminal statement callback, including early
  failures and streaming operations. Stream completion/cleanup failures propagate as DatabaseException
  when no primary exception or Error controls propagation; raw causes and transaction failure identity remain available.
- StatementLog/StatementContext diagnostics and builders complete reference nullness annotations,
  preserving nullable row-type clearing, nullable parameter values and fluent non-null builder returns.
- Unsupported Optional-valued built-in mapping targets fail during planning, including selected SQL NULLs,
  with guidance to use nullable underlying values or a custom ResultSetMapper. Manual whole-shape column
  mappers retain their override; their built-in fallback still rejects unsupported Optional trees.
- Zone-less OffsetDateTime text uses normal zone gap/overlap resolution consistently with Instant. Date-less
  TIME to OffsetTime conversion requires a fixed-offset database zone instead of inventing a historical offset;
  explicit source offsets remain intact.
- Legacy temporal mapping rejects PostgreSQL infinity and unrepresentable dates/instants instead of returning
  wrapped years. SQL Date checks its four-digit positive year and calendar round trip; Timestamp checks lossless
  instant conversion. Matching java.time infinity sentinels, native values and handled custom results remain available.
- Oracle UUID parameters bind as canonical text for positively identified character JDBC targets, including
  character LOBs. RAW and unknown targets retain 16-byte binding, and custom binders keep precedence.
- Default name candidates include literal Java property aliases, digit-to-word boundaries such as `sha256_hash`,
  and acronym boundaries such as `url_value`. Historical naming candidates remain supported.
- ASCII column/property casing is locale-independent before configured Unicode lowercasing, preventing Turkish
  and Azerbaijani locale settings from breaking ordinary `ID`/`id` mappings. Map keys, STRUCT attributes and
  duplicate-name detection use the same normalization.
- Boolean text mapping uses one strict, case-insensitive rule across scalar, record, bean and typed-container
  targets: true/false, yes/no, on/off, 1/0 and unambiguous word prefixes. Invalid text no longer silently maps
  to false. Native Boolean/numeric conversion, null rules and custom mapper precedence are preserved.
- PostgreSQL streaming queries apply the default fetch size of 256 inside enclosing transactions as well as
  standalone streams. MariaDB streams also use a positive default of 256, enabling incremental driver reads.
  Explicit query sizes, including zero, and positive PostgreSQL/MariaDB inherited or customizer values are preserved.
- MySQL streams retain row streaming for positive fetch-size hints unless Connector/J confirms cursor fetching
  and Pyranid recognizes a server-prepared statement. Opaque wrappers and client-emulated prepares keep the streaming
  sentinel instead of accidentally buffering the whole result. Optional inspection preserves terminal failures.
- PostgreSQL and DuckDB transactions no longer issue commit after an observable handled statement failure aborted
  the transaction. PostgreSQL reads driver state where available; DuckDB and the PostgreSQL fallback conditionally
  validate the existing connection after recorded failures or participating raw/custom JDBC access. Usable transactions,
  driver recovery and supported savepoint recovery remain eligible to commit.
- Physical commit failure classification requires a direct, readable `40001` with no conflicting exception-graph
  evidence and successful follow-up rollback before reporting a serialization-abort rollback. Mixed, transport or
  unreadable evidence remains `IN_DOUBT`, even when broad serialization diagnostics are true. Successful physical
  commit is retained before success diagnostics can fail, preventing accidental replay of committed work.
- Traditional transaction failures now restore interruption after connection cleanup and post-transaction hooks,
  and only when no enclosing transaction remains. Retained interruption evidence blocks retry before user policy
  invocation, even when the thread flag has not been published. Participation retains its rollback-only contract.
- DatabaseException.toString() omits PostgreSQL detail, hint, internal query and context fields; explicit diagnostic
  accessors remain available. Record-construction errors describe component names and types without printing row values.
- MySQL-family instant-bearing parameters use the configured database zone's local timestamp when metadata does
  not identify a zoned target. The `TIMESTAMP_WITHOUT_TIME_ZONE` strategy now also applies to generic metadata
  such as VARCHAR/DATE; positive zoned-timestamp metadata keeps precedence.
- LocalDate/LocalDateTime parameters use the configured database zone when metadata identifies a zoned timestamp.
  Timestamp result targets use the same instant semantics as Timestamp parameters, avoiding JVM-zone drift on
  read-modify-write through scalar, record, bean and typed-array mappings.
- SQLite instant-bearing writes use fixed-width UTC timestamp text with nine fractional digits. LocalDateTime
  writes, including the WITHOUT TIME ZONE strategy, use fixed-width local text. Fractional width no longer changes
  the sort order of values written in the same representation for years 0000–9999.
- TargetType.getArrayComponentType() prefers the declared GenericArrayType component before the erased array
  class, preserving parameterized components, bounds and type variables for custom binder/mapper selection.

### Fixed

- Oracle's verified internal parameter-metadata parser NPE during type/name lookup is treated as unavailable
  optional metadata. NULL INSERT ... SELECT binds use the existing fallback; ambiguous SqlInterval.ZERO retains
  its family error, including after HotSpot replaces hot parser failures with stackless NPEs. Stackless fallback
  requires native Oracle metadata; foreign proxies, unrelated runtime failures, cancellation and interruption
  remain failures. Temporal values refuse binding if that parser failure removed identifying target metadata,
  even after an earlier NULL cached its absence. Positive type-only timestamp evidence, including Oracle zoned
  timestamp codes, remains usable. Explicit target-family SQL casts and handled custom binders provide tested
  alternatives; ordinary ambiguous metadata still follows AmbiguousTimestampBindingStrategy.
- Timestamp type-name detection reuses a compiled pattern and skips regex matching for ordinary SQL types,
  avoiding repeated pattern compilation during uncached or churned mapping plans.
- Repeated rows reuse weak execution-local schema hints and empty mapping scopes, avoiding shared-cache
  contention and per-row scope allocation while preserving cursor, mapper and application-loader reclamation.
- Transaction completion preserves an acknowledged physical rollback even if subsequent success logging fails.
  Commit uncertainty now requires actual JDBC commit dispatch; a pre-dispatch diagnostic failure can roll back
  with a known outcome. Success/failure metrics follow the physical call, preserving original failure identities.
- Nested generic records retain resolved type arguments through direct STRUCT, List and typed Map conversion,
  including inherited generic bean properties and DuckDB local/zoned timestamp normalization; canonical
  constructors retain their erased parameter signatures.
- Custom binder/mapper applicability preserves generic arrays, wildcard bounds and type variables instead of
  caching them under erased classes. Binder ClassValue entries store callback indices rather than callback owners,
  preventing a callback-to-Database ownership cycle from retaining an otherwise unreachable binder.
- Unsupported single-column Duration/Period/MonthDay targets point to CustomColumnMapper rather than bean setters.
- Typed SQL ARRAY elements identified as BLOB/CLOB/NCLOB now enforce their existing materialization limits
  even when the driver already returned byte[]/String. Ordinary VARCHAR/VARBINARY arrays and the existing
  typed SQLXML policy retain their behavior; handled custom array outputs remain opaque.
- MySQL/MariaDB default-mode double-quoted strings recognize backslash escapes. Oracle national
  alternative quotes (nq/NQ) protect embedded quotes, parameter-like text and question marks.
- Lazy transaction acquisition/begin failures retain statement acquisition timing. Unchecked exceptions
  and Errors emit acquisition/begin failure metrics with the failing phase, without changing propagation.
- Result mapping preserves native Float/Double NaN, infinities and signed zero while still rejecting finite
  numeric overflow. Scalar, row and typed-container conversions follow the same floating-point rule.
- YearMonth reads accept unsigned expanded positive years emitted by YearMonth.toString(), retaining the
  existing parameter storage format. ZoneOffset is recognized as a scalar target and accepts fixed-zone aliases.
- SQLState codes retain their original value during secure-parameter diagnostic scrubbing and rewrapping, so
  overlapping secure values cannot corrupt error-handling policies. Data-bearing diagnostic text remains scrubbed.
- SQLite rowid collisions (`SQLITE_CONSTRAINT_ROWID`) classify as unique constraint violations, alongside
  primary-key and unique-index collisions.
- PostgreSQL absent error positions return empty optionals rather than zero; positive one-based query/internal
  positions retain their reported values.
- Typed Map-valued record components and bean properties recursively convert keys, values and nested containers,
  preserving insertion order and nulls while rejecting converted-key collisions and incompatible map targets.
  DuckDB MAP/STRUCT temporal declarations retain the correct zone semantics; nested timestamp type names no longer
  misclassify the whole container as a scalar timestamp. Raw/native Maps retain their established normalization.
  Repeated JDBC Array handles reuse one row-scoped extraction and preserve cleanup failures without double-freeing.
- Bean field `@DatabaseColumn` aliases resolve to writable JavaBeans properties, including primitive boolean
  `isActive`/`setActive` and `xCoordinate`/`setXCoordinate` naming. Invalid, static, ambiguous or competing
  annotations fail clearly instead of silently losing aliases. Inheritance, visibility/generic bridges,
  record components and intentional alias fan-out retain their existing behavior.
- Named queries reject stray unquoted positional `?` slots in non-PostgreSQL dialects before JDBC acquisition,
  including slots after expression operators. PostgreSQL question-mark operators and protected text retain their
  existing handling, and generated named/IN-list placeholders retain their binding order.
- Character parameters normalize to single-character strings after custom binder selection, including primitive
  char IN lists and SQL ARRAY/STRUCT values.
- DuckDB negative-scale decimal parameters normalize exactly to scale zero. Unsupported JDBC decimal precision
  or scale fails before binding, preventing silent SQL NULL values and enormous negative-scale coefficient
  expansion. Supported nonnegative decimals and other dialects keep their original representation.
- Large-update and batch execution fall back only on explicit unsupported-method signals without conflicting
  failure evidence. General SQL exceptions, including SQLState `0A`/`HYC00`, nested capability exceptions and
  error text containing "unsupported", "not supported" or "not implemented", propagate without executing again
  or changing the cached capability. This prevents failed batches appearing to succeed and unsafe repeated updates.
- Execution capability checks reject batch-failure evidence even when nested diagnostics report no SQLState or an
  unsupported-feature state. They retain observed interruption and committed/in-doubt outcomes across changing
  diagnostic accessors, so later wrapping cannot lose cancellation or admit an unsafe transaction retry.
- Negative JDBC update counts are reported as unknown affected counts in metrics, including generated-key paths.
  Public update results retain the driver's count. Enabled metrics no longer turn DuckDB DDL or SET into failures.
- Row-plan converters and scalar/driver reflection caches no longer retain discarded mappers or application
  class loaders through ClassValue cycles. Idle pooled workers retain only JDK weak references to empty mapping
  scopes, allowing mapper/loader reclamation; weak cursor identity memoization preserves schema reuse.
- PostgreSQL notification sends explicitly call `pg_catalog.pg_notify`, preventing search-path overloads from
  intercepting the built-in function.
- Inherited JavaBean setter types are resolved against the concrete row class, including superclass/interface and
  owner bindings, nested collections and generic arrays. Conversion and setter validation now use the resolved
  type instead of silently storing values under an erased `Object` signature.
- Implicit enum parameters select custom binders using their declaring enum class, including constants with their
  own class bodies. Explicit `TypedParameter` hints retain precedence, and default enum-name binding is unchanged.
- PostgreSQL null SQL ARRAY parameters retain the driver's resolved array type through `createArrayOf`/`setArray`,
  including queries without a target-column type context. Driver arrays are released through normal statement
  cleanup; other dialects keep their existing null binding.
- Parameterized type tokens obey the reflection equality/hash contract and defensively copy their argument arrays,
  so resolved generic types work as custom mapper/binder hash keys.
- PostgreSQL `55P03` and Oracle `54`/`30006` classify as timeout and transient failures. SQL Server `3960`
  also classifies as transient, alongside its serialization classification; that code alone is not a timeout.
- JDBC `SQLTransientConnectionException` requires a missing or class `08` SQLState for subtype-based transient
  classification, preventing MariaDB application `SIGNAL` errors from authorizing retries through that subtype.
  Independent class `08`/`40` evidence still qualifies.
- PostgreSQL batch/JDBC wrappers recover server diagnostics through cause and next-exception chains while retaining
  the wrapper's primary SQLState when present and its error code. Non-JDBC roots keep empty metadata, and recovered
  fields use the existing secure-parameter scrubber.
- DuckDB commit-time primary-key/unique violations classify as unique constraint failures. A duplicate value containing
  `conflict` no longer makes that failure transient or a serialization failure; commit uncertainty still prevents replay.
- PostgreSQL recognized built-in `timestamp` array elements convert instant-bearing values through the configured
  database zone, consistently with scalar zone-less timestamps. Domains and user-defined names are not inferred.
- Legacy Time parameters and result targets preserve milliseconds. Oracle LocalTime binding uses its native
  untyped JDBC representation; SQL Server LocalTime uses ISO time text to avoid the default DATETIME conversion.

### Migration Notes

- Recompile custom ParameterRedactor implementations/lambdas and direct callers. Wrap displays with
  Optional.ofNullable/Optional.of or return Optional.empty for a null slot; widen pre-typed Optional<String>
  values when needed. Name-aware policies use context.getParameterNames().get(index). Audit Object-assigned
  direct calls as well as compiler errors. Secure masks, batch summaries and fail-closed SQL-error diagnostics
  retain their scope. See COMPATIBILITY.md for the deliberate source/binary exception and failure modes.
- The new mapping options default to false. Strict mapping validates selected source columns, not completeness
  of target members. Detached native LOB results can change container element/array representations when enabled;
  driver allocation and aggregate result size remain outside per-LOB materialization bounds.
- Parameter names are display metadata; name-based redaction does not scrub driver-echoed text. Secure parameters
  still supply that separate best-effort scrub, and batch values still use a bounded summary without redactor calls.
  StatementContext equality/hash now includes parameter names; Statement value identity/rendering is unchanged.
- Single-connection sources cannot provide overlapping independent transactions safely. Exact-reference reuse is
  rejected; opaque wrappers can hide physical sharing. Use participate/withSavepoint for shared work and sufficient
  pool capacity for intentional independent nesting.
- Generic SQL now uses non-nesting comments, consistent with HSQLDB and the flat-comment dialects.
  Select the explicit PostgreSQL/DuckDB/SQL Server type for their nested-comment rules. MySQL parsing
  assumes default quoting modes; use backticks and mode-independent literals for alternate session modes.
- An existing pgjdbc-style ?? pair now represents one literal question mark. A custom PostgreSQL
  operator containing two adjacent question marks must be written ???? to preserve both through pgjdbc.
- willExecuteStatement now begins before acquisition/preparation and applies to streams too. Gauge
  collectors can pair it with one terminal statement callback; stream callbacks are additional events.
- Listener setup discards inherited uncommitted server work even if JDBC autocommit is true. Keep
  application work separate from the dedicated listener source.
- Mapping a date-less TIME or local-time string to OffsetTime now requires a fixed-offset database zone when
  the source has no offset. Use LocalTime, explicit-offset data, or a custom mapper with an application date
  when the configured region has changing rules; Pyranid no longer borrows that region's 1970 offset.
- Selected Optional-valued properties now fail during planning, including SQL NULL. Declare nullable
  underlying values or use a custom ResultSetMapper for wrapper/null semantics. Manual whole-container/record
  column overrides remain supported, but declining them cannot enable automatic Optional mapping.
- Explicit bean-field annotations must identify an unambiguous writable instance property. Invalid annotations
  now fail during standard mapping even when the annotated alias is not selected; correct the field/setter
  relationship or provide a custom mapper. Record-component annotations do not require setters.
- Newly recognized column aliases can populate previously unmapped properties. Existing fan-out and result-column
  assignment order remain in effect, so review projections selecting multiple candidate columns for one property.
  Ordinary named-column mapping also precedes direct STRUCT mapping; a newly recognized alias may require a
  distinct outer payload alias.
- `normalizationLocale` still controls Unicode lowercasing, after ASCII uppercase letters have been folded first.
  This identifier-oriented ordering can change mixed-language case equivalences and normalized Map keys from the
  old locale-only behavior. The public locale configuration APIs remain supported.
- Boolean text now has consistent strict semantics. Unknown/ambiguous strings, including `o`, empty text and
  numeric strings other than 1/0, throw instead of becoming false through a driver's Boolean getter. Use a custom
  mapper for application-specific text conventions.
- DuckDB's decimal precision/scale limit applies to the supplied JDBC representation after negative-scale
  normalization. Excess trailing zeros can exceed the limit even when the mathematical value could fit;
  canonicalize the value or use a custom binder rather than accepting a silently bound NULL.
- MySQL positive stream fetch sizes now choose cursor chunks only with `useCursorFetch=true` and a recognized
  server-prepared statement. Otherwise Pyranid keeps row streaming; a positive hint alone cannot enable a cursor.
  Per-query `fetchSize(0)` deliberately selects the driver default and can materialize the entire result.
  Database-wide zero continues to receive the dialect streaming default.
  PostgreSQL/MariaDB streams now default to 256 even inside transactions; early close may drain remaining rows,
  and mapped values collected by the application still consume memory.
- Drivers that report unavailable large-update or large-batch methods only through a general `SQLException` now
  surface that failure instead of falling back. Explicit unsupported-method signals remain supported unless their
  diagnostics contain conflicting failure evidence.
- Traditional `transaction(...)` now throws when PostgreSQL/DuckDB pre-commit detection finds an aborted transaction,
  or a required usability check fails. Previously a swallowed statement error could return normally despite discarded
  work. A failed validation conservatively refuses commit without claiming that every validation error proves an abort.
  There is no opt-out. A refusal can inherit a handled failure's retry classification, so transactionWithRetry can
  rerun a callback that swallowed a retryable serialization/deadlock failure. Account for repeated external effects.
  Other dialects retain their existing transaction-continuity behavior.
- The outcome API never retries and does not join an enclosing transaction. `ROLLED_BACK` alone does not authorize
  replay; independently committed work and external effects remain application responsibilities. Use the original
  durable operation identity to resolve `IN_DOUBT`, rather than replaying under a new identity.
- A returned interrupted outcome restores interruption only when no enclosing Pyranid transaction remains bound.
  An existing pending flag survives; interruption stays in the returned failure when handled inside an enclosing
  transaction. Ordinary traditional failures now follow the same ambient-transaction rule after cleanup/hooks.
  Final propagating boundary `Error`s retain their interruption-restoration behavior. Handling a nested ordinary
  failure does not queue deferred cancellation; callers that intend cancellation must restore the flag or rethrow.
- Commit failures identified only by vendor codes or message text, including Oracle `8177`, SQL Server `3960` and
  DuckDB commit-time conflicts, no longer qualify as proven serialization aborts at commit. With the current DuckDB
  driver, commit conflicts supply no SQLState and remain IN_DOUBT; none automatically retry. Statement diagnostics
  and body-failure retry classification remain independent of this stricter commit proof.
- Timeout/transient retry policies can now recognize PostgreSQL `55P03` and Oracle `54`/`30006` body failures;
  transient policies also recognize SQL Server `3960`, which does not itself satisfy a timeout policy. These flags
  do not authorize another attempt after `COMMITTED` or `IN_DOUBT`.
- Custom retry policies relying on MariaDB's `SQLTransientConnectionException` subtype should inspect the SQLState:
  an application state such as `45000` no longer counts as transient through that subtype. Missing/class `08` states
  and independent class `08`/`40` evidence retain their transient classification.
- PostgreSQL JDBC batch failures may now expose constraint, table and other server fields previously absent.
  Their primary wrapper state/code and non-JDBC-root metadata behavior are preserved; recovered fields retain
  secure-parameter scrubbing.
- DuckDB commit-time duplicate-key failures remain `IN_DOUBT`, even when the unique classifier identifies the cause;
  resolve the original durable operation identity before deciding what to do next.
- When an opaque PostgreSQL wrapper prevents driver-state reads, fallback validation depends on a recorded/escaped
  failure or raw/custom JDBC access. These triggers coalesce into at most one internal SELECT 1 before completion;
  readable usable PostgreSQL state avoids the query, and healthy built-in-only work needs none. Parameter describes
  now have internal savepoint protection; other built-in compatibility paths that internally swallow type lookup,
  SQL ARRAY metadata or typed-getter failures can still miss an abort if neither trigger exists. pgjdbc type-cache misses can
  execute catalog SQL. Readable PostgreSQL state covers these aborts; qualify opaque driver/pool combinations.
- A selected JavaBean property with unresolved type variables now fails clearly at mapping-plan construction.
  Use a concrete subclass that binds those variables, an intentional `Object`/raw collection property, or a custom
  mapper. Unselected generic properties retain their defaults.
- Temporal writes and explicit Timestamp results now consistently apply `Database.timeZone`, including
  MySQL-family writes without identifying metadata. Existing values written with earlier zone drift are not
  repaired automatically. Native Object/custom-mapper inputs retain JDBC representations; use LocalDateTime for
  unchanged wall-clock values. Local zoned-target binding follows Java's gap-forward/earlier-overlap rules.
- SQLite text written before 4.9 remains readable, but 4.9's fixed-width writes change stored representations.
  Equality predicates, joins, UNIQUE/ON CONFLICT keys, GROUP BY/DISTINCT, optimistic-lock predicates, ORDER BY and
  ranges can distinguish legacy and canonical text for the same timestamp. A fetched value rebound with 4.9 can
  therefore match no legacy row, and uniqueness checks can admit a logical duplicate. Instant-bearing writes normalize
  offsets to UTC; store an original offset separately if the application needs it. Choose one local-wall-clock or
  instant representation per column and migrate existing data before mixed-version use. The
  [tested SQLite migration recipe](docs/sqlite-timestamp-migration.md) preserves nanoseconds, preflights canonical-key
  collisions and rolls back on failure. Pyranid performs no automatic data migration.
- Oracle UUID bindings to identified character targets now use 36-character canonical text, while RAW(16) and unknown
  targets retain binary binding. Legacy 32-hex-digit character rows no longer match WHERE id = :uuid; migrate their
  values and any referencing keys. Widen CHAR(32)/VARCHAR2(32) columns before canonical inserts or they can fail with
  ORA-12899. Audit case/duplicate collisions and constraints during migration; binding uuid.toString() explicitly also
  requires a compatible text schema.
- LocalDate/LocalDateTime parameters with unavailable or non-identifying zoned-target metadata still depend on
  the connection/session zone when SQL supplies the zone; keep it consistent with `Database.timeZone`.
- For SQL Server legacy DATETIME equality and optimistic-lock predicates, configure the driver's
  [datetimeParameterType=datetime](https://learn.microsoft.com/en-us/sql/connect/jdbc/setting-the-connection-properties?view=sql-server-ver17#datetimeparametertype)
  connection property. The default DATETIME2 parameter type can compare differently from stored DATETIME values.
  The setting affects other date/timestamp parameters on that connection and can reduce their precision.
- Legacy temporal reads are stricter in 4.9: PostgreSQL infinity and out-of-range/unrepresentable values now
  throw DatabaseException for java.sql.Timestamp, java.sql.Date and java.util.Date targets instead of returning
  wrapped years or unusable legacy sentinels. Use the matching native java.time target for PostgreSQL's
  minimum/maximum sentinels, or a custom mapper with an explicit policy. The existing matching java.time,
  native-value and handled custom-result contracts are unchanged; these checks also apply in typed containers.
- participate() now follows the ambient-transaction rule for failure-derived interruption. A callback failure
  retaining interruption does not newly publish the flag while the owning or another enclosing transaction
  remains bound on that thread; a worker with no remaining ambient transaction restores it on exit. Already
  pending flags, including actual interruptible lock-wait cancellation, are preserved. The participation failure
  still marks its owner rollback-only. If application code handles it inside the owner and intends cancellation,
  rethrow or restore the flag explicitly; no later restoration is queued for a handled failure.
- Custom binder/mapper code inspecting TargetType.getArrayComponentType() now sees a declared generic
  component when one exists, such as List<String> for List<String>[], instead of its erased Class. Do not assume
  the returned getType() is always a Class or key generic selections only by raw component class. Use
  getRawClass() deliberately when erasure is the intended policy; ordinary non-generic arrays keep their shape.
- MySQL Connector/J connectionTimeZone does not set Database.timeZone, which defaults to the JVM zone.
  Configuring a connection for UTC while leaving a Database at a non-UTC JVM default does not align those
  settings. Choose Database.timeZone explicitly for the column/session wall-clock policy and verify the actual
  session time_zone. Driver conversion settings and direct JDBC temporal getters are a separate concern;
  MariaDB Connector/J has its own version-specific settings and defaults. Existing data is not rewritten.

### Documentation

- API compatibility compares against 4.8.0 with one exact exception for the approved three-argument redactor
  return change; the unfiltered report retains it. CI includes DuckDB LOB/temporal arrays and non-UTC PostgreSQL
  metadata checks. Release instructions coordinate verified artifacts, Javadoc, website and download assets.
- Added the upgrade checklist, configured-zone MySQL/MariaDB storage warning and precise retry/pre-commit
  contract. Clarified explicit interval casts, strict mapping/LOB ownership, builder names and optional private
  PostgreSQL snapshot access under encapsulation restrictions.
- Documented MariaDB Connector/J's default first-ID-only generated-key result for multi-row inserts, including
  singular/plural and named-key methods. The multi-row `INSERT ... RETURNING` recipe returns actual inserted IDs;
  the driver's legacy compatibility option is described separately.
- Replaced the SQL Server split temp-table trigger recipe with one `SET NOCOUNT ON` / table-variable / `OUTPUT INTO`
  / final `SELECT` batch. Clarified prepared statement scope and driver configuration for snapshot isolation.
- Corrected commit/rollback `physicalDuration` documentation to describe completion-attempt latency rather than
  transaction lifetime, and clarified the broader closure and connection-use measurements.
- Notification supervisor examples reconnect on PostgreSQL idle-session timeout (`57P05`) and explain the
  dedicated listener-source startup option that disables that timeout where supported.
- Removed the recommendation to recover MySQL upsert IDs through JDBC-generated keys, including the
  `LAST_INSERT_ID(id)` idiom. A connection-pinned `execute()` plus `SELECT LAST_INSERT_ID()` recipe and exact
  insert/update key regressions cover the supported alternative.
- Added tested PostgreSQL fixed-time interval, CALL OUT and transaction-bound refcursor recipes; complete-command
  script guidance with SQLite first-statement and rollback controls; bean hooks, record injection/private lookups,
  immutable projections and typed scalar SQL-array list recipes. No script/procedure API or runtime dependency added.
- Per-query ResultSetMapper Javadocs use a compiling implementation of the generic mapping method.
  Corrected read-only and temporal configuration guidance, and added tested PostgreSQL enum and
  MySQL/MariaDB binary UUID recipes without changing their default binding representation.

## 4.8.0

### Added

- Core `NotificationSupervisor.start()` provides managed listener startup, readiness, reconnection, serialized
  reconciliation, cooperative shutdown, and completion, using named daemon threads by default. Building starts no work.
  Optional `pollEvery(Duration)` starts independent reconciliation polling immediately; polling is disabled by default.
- `NotificationSupervisor.Builder.threadFactory(Function<ThreadRole, ThreadFactory>)` customizes managed workers
  through nested `NotificationSupervisor.ThreadRole.LISTENER` and `RECONCILIATION` roles. Both factories resolve
  at startup before threads are created. `onReconciliationFailure(...)` observes recoverable reconciliation failures
  when polling is enabled, and snapshots expose the last success, current reconciliation failure, and running/pending work.
- `TransactionOptions.completionObserver(...)` reports immutable `TransactionCompletion` records after cleanup
  and post-transaction hooks, with correlated scope IDs, database outcome, and the final throwable.
- `RetryPolicy.Backoff.fullJitter(...)` and optional `withMaxElapsedTime(...)` retry budgets. Defaults are unchanged;
  budgets govern admission of another attempt, not cancellation of an in-flight JDBC operation. The initial attempt
  is always permitted; the budget includes attempts, cleanup, observers, policy decisions and sleep. Exhaustion
  rethrows the last original failure.
- `StatementLog.getElapsedDuration()` reports time from executor entry through resource release, separately
  from the existing phase-sum `getTotalDuration()`.
- Configurable bounded LOB materialization through `ResultSetMapper.Builder.maxLobBytes(...)`,
  `maxLobCharacters(...)`, and `unboundedLobMaterialization()`. Unbounded mode disables both limits;
  setting a later positive limit re-enables only that limit.

### Changed

- **Breaking:** `Database.with(dataSource, databaseType)` is the sole database builder entry point. Both
  arguments are required and non-null. Removed `Database.withDataSource(...)`, `Database.Builder.databaseType(...)`,
  and the public `DatabaseType.fromDataSource(...)` / `fromConnection(...)` detection helpers. Database type and
  dialect are fixed at construction; automatic metadata-based detection and its connection checkouts are removed.
- Binary and source JARs include the Apache 2.0 `LICENSE` file.
- Refreshed stable Maven build/test tools, JDBC drivers, and GitHub Actions. Integration tests now use
  DuckDB JDBC 2.0.0.1, SQLite JDBC 3.54.1.0, Oracle JDBC 23.26.4.0.0, MariaDB Connector/J 4.0.0,
  and MySQL Connector/J 26.10.0. Java 17 and Maven 3.9
  remain the minimum build versions; core still declares zero runtime dependencies.
- Pinned Maven lifecycle plugin versions and upgraded Maven Enforcer to 3.7.0.
- SQL compilation, query preparation, statement/stream execution, transaction coordination, retries, and
  notification session handling have dedicated internal components. Statements and streams share connection
  ownership and release logic; stream resources still close at exhaustion or explicit early closure.
- Cached and uncached typed row mapping share the same plan compiler and execution path. Cache configuration
  changes retention, not conversion behavior. Scalar, record, and JavaBean conversions share built-in rules.
- API compatibility now compares against the verified 4.7.0 release. Only the four deliberate method removals
  above are excluded; the old 4.7.0 exclusions have been removed.

### Fixed

- Scalar `LocalDate` results from zoned timestamps use the configured database time zone, matching `java.sql.Date`,
  record, and JavaBean targets.
- SQLite timestamp text with the default JDBC date string format is parsed strictly without losing fractional
  seconds. With that default configuration, explicit offsets are preserved for
  `OffsetDateTime` and identify the instant for `Instant`; local date/time targets use the configured database zone.
  Zone-less text uses that zone. Explicit custom JDBC date string formats retain driver conversion semantics,
  including their validation and precision limits; numeric timestamp storage also retains driver semantics.
- `NotificationSupervisor.Snapshot.isReconciliationRunning()` and `isReconciliationPending()` return
  non-null boxed `Boolean` values, matching the public API's nullness convention before their first release.
- Notification retry classification retains diagnostic-accessor failures and rejects unreadable exception graphs
  in both managed polling and listener retries, including one-shot fatal or interruption evidence.
- Legacy notification shutdown preserves an unrecovered reconciliation failure when listener cleanup wraps
  cancellation in a `DatabaseException`, alongside the cleanup and interruption evidence.
- Decoded notification batches are admitted before cancellable reconciliation waits, so a shutdown racing worker
  admission cannot discard the final batch's reconciliation.
- Managed notification shutdown retains an unrecovered reconciliation failure even when the listener has already
  finished and the final pass is draining, or later cancellation interrupts recovery. A later successful pass clears
  an earlier recoverable failure.
- A reconciliation callback that returns with its worker interrupted cannot publish successful readiness or
  advance the last-success timestamp, in either managed or legacy executor mode.
- A fatal managed failure recorded before first readiness prevents readiness publication, including when listener
  interruption is rejected; it cannot be overwritten by an `ACTIVE` transition.
- Rejected listener interruption cannot skip polling cancellation or readiness publication. The interruption
  failure is retained in the shutdown result while remaining cleanup continues cooperatively.
- Managed notification failure aggregation inspects exception graphs outside the lifecycle lock, keeping shutdown
  requests and status reads available while custom or driver diagnostic accessors block.
- Legacy JDBC `AbstractMethodError` binding fallbacks and PostgreSQL wrapper discovery apply the terminal-failure
  veto before continuing, so rollback and cancellation evidence cannot disappear behind an unavailable capability.
  Bare legacy capability signals retain their fallback behavior.
- Operation guards retain failures raised by diagnostic accessors, including one-shot interruption and unsafe
  transaction outcomes. Binding classification fails closed when an accessor fails, before later unsupported-feature
  evidence can authorize fallback. Retention is deferred and identity-deduplicated; ordinary evidence inspection
  and observer isolation remain unchanged, and guards do not publish interruption inside a transaction.
- Native DuckDB nested ARRAY extraction preserves unchecked and fatal read failures when array cleanup also fails,
  including reused exception instances. Cleanup-only failures retain their existing identity and retry behavior.
- PostgreSQL notification capability classification retains the original JDBC failure when SQLState or connection
  health inspection fails. Timeout restoration also preserves an already-pending receive failure, so diagnostic
  failures cannot erase cancellation evidence and admit another reconnect.
- Optional JDBC fallbacks reject terminal rollback, connection, cancellation, fatal-error, and unsafe-outcome
  evidence before continuing. This covers chunk parameter resets, large update/batch execution, temporal reads,
  ARRAY/STRUCT metadata, TIME-array reader fallback, and
  optional savepoint release. Benign unsupported features retain their compatibility behavior; failures cannot
  silently discard earlier transaction work or poison the execution capability cache. Savepoint cleanup retains
  terminal release evidence on the original failure and marks the transaction rollback-only, preventing partial
  commits when the application handles the body failure or completion is waiting for an admitted participant's
  cleanup, without publishing interruption inside the closure. Rejected late public mutations remain blocked.
- Notification supervision restores wrapped interruption after session cleanup and before retry admission,
  including receive, setup, reconciliation, and connection-disposal failures. Ordinary connection failures remain
  eligible for the configured reconnection policy.
- Completion observers and metrics callbacks preserve interruption that was pending on entry, including
  when diagnostic work consumes the flag while blocking. This keeps cancellation terminal for retries even
  when the original business exception carries no interruption cause.
- JDBC statement/result-set cleanup preserves an original failure when drivers reuse the same throwable,
  including fatal errors and unsupported LISTEN failures. Failure diagnostics cannot bypass stream cleanup
  or leave a failed notification session open to further receives.
- Plain SQL TIME arrays retain fractional seconds and driver end-of-day semantics through typed reads,
  including nested arrays. Scalar TIMETZ-to-LocalTime mapping follows the same wall-clock rules as records
  and typed arrays.
- Transaction retries retain unsafe outcome evidence through exception wrapping, JDBC next-exception chains,
  nested transactions, and participating threads. A committed transaction's cleanup failure or an uncertain
  outcome cannot become retryable merely because application code wraps the original failure.
- Transaction completion closes admission before JDBC commit or rollback begins. Captured handles reject
  late mutations, JDBC work, and new participation during completion, including rollback after a body failure.
- Notification supervision treats fatal errors and unsupported receive capabilities as terminal even when
  they appear inside causes, suppressed failures, or JDBC next-exception chains; retry conditions and
  backoffs are not invoked. Unsupported optional abort/close cleanup does not disable reconnection after a
  transient failure. Generated LISTEN capability checks include JDBC next exceptions and tolerate throwing
  exception accessors without skipping connection cleanup.
- Transaction failure inspection handles cyclic exception graphs and throwing cause accessors without
  hanging cleanup or replacing the primary failure. Reachable interrupt evidence restores thread interruption,
  including failures introduced by connection cleanup or post-transaction hooks. An interrupted thread cannot
  admit another retry, including when the backoff is zero or a retry-policy callback sets the interrupt flag.
- Parameter binding classifies an unsupported-feature report without recursing, so a cyclic driver chain or a
  throwing SQLState or message accessor surfaces the driver's own failure instead of a `StackOverflowError`.
  That classifier retains its inspected exception edges and SQLState and message rules.
- Parameter metadata and SQL NULL compatibility fallbacks propagate transaction rollback, connection failure,
  cancellation, and unsafe outcome evidence instead of hiding it and potentially committing only later work.
  Unreadable failure graphs also propagate; ordinary unavailable metadata and non-terminal type compatibility
  failures retain their fallback behavior. Cancellation restoration remains at the existing transaction boundary.
- Typed and untyped temporal `setObject` fallbacks apply the same terminal-failure guard before accepting
  unsupported-feature evidence. A capability detail in a rollback exception chain, or an unsupported-feature
  exception carrying interruption, can no longer hide the failure and allow later work to commit.
- Transaction exception normalization retains the original JDBC failure and its interruption evidence when a
  diagnostic accessor throws. Savepoint failure cleanup preserves the business failure and still attempts release
  after rollback fails, including when drivers reuse a failure instance.
- Mapping and instance-provider callbacks, driver-value extraction, and connection acquisition and validation
  retain original failures when diagnostic accessors throw. Reachable cancellation evidence survives these wrappers,
  preventing an extra transaction retry or a cleared interrupt on raw-connection, metadata, and health-check exits.
- BLOB and CLOB materialization preserves the original failure when reading, closing the stream or reader, and
  freeing owned JDBC resources throw the same instance. Fatal errors remain errors and do not enter the transaction
  retry policy; distinct cleanup failures remain suppressed and later owned resources are still released.
- Resource cleanup continues when drivers reuse the same exception instance across failures. The original
  operation failure is retained, and later arrays, result sets, statements, and connections are still released.
- Removing a post-transaction hook makes bounded progress when its equality comparison adds or removes
  other hooks, while retaining the guard against mutations after transaction completion begins.
- Scalar cross-type LOB conversions retain JDBC getter behavior, including DuckDB BLOB-to-`String` mapping.
  Bounded built-in BLOB-to-`byte[]` and CLOB/NCLOB-to-`String` materialization remains unchanged.
- Visible raw JDBC handles returned by custom mappers or reentrant scalar/map mapping remain borrowed,
  preventing row cleanup from freeing a handle returned to the caller while its cursor is still open.
  Ownership tracking does not iterate custom Iterable or Map outputs, preserving lazy and single-use results.
- Typed SQL ARRAY temporal elements follow scalar conversion semantics, preserving SQL element type,
  configured database time zone, timestamp nanoseconds, and requested JDBC date/time subtypes.
  PostgreSQL `timestamptz` arrays retain their instant semantics even when the driver reports `TIMESTAMP`
  as their JDBC base type. Nested arrays receive element conversion even when the driver's array subtype is
  assignable to the requested type. PostgreSQL `timetz` scalars and arrays preserve their original offset
  and fractional seconds through typed JDBC reads. Typed DuckDB STRUCT timestamp attributes also use their SQL temporal type,
  so zone-less attributes follow the configured database time zone instead of the JVM default.
- Zone-less SQL timestamps fetched as scalar `OffsetDateTime` values now use the configured database time zone,
  consistent with record and JavaBean properties, even when the driver can attach its own session time zone.
- Temporal record and JavaBean properties targeting `java.sql.Timestamp` or `java.sql.Date` now select the JDBC
  subtype conversion before the general `java.util.Date` conversion, retaining timestamp nanoseconds. Zoned
  timestamps mapped to `java.sql.Date` consistently use the configured database time zone across row shapes.
- `TimeZone` mapping preserves valid `UTC` and `UT` offsets instead of silently returning the GMT fallback.
- SQL Server and SQLite bracket-quoted identifiers remain quoted in predicates and implicit aliases, so colons
  inside identifiers no longer become phantom named parameters. Other dialects retain their subscript rules.
- Scoped savepoints reject JDBC work from other participating threads while the scope is active, preventing
  rollback of another participant's successful statements. Same-thread nesting remains supported, and ownership
  is released when the scope returns or throws. Manually managed savepoints still require caller coordination.
- Statement diagnostics and metrics retain preparation, execution, and mapping time when the corresponding
  operation fails, including failed stream opening and iteration.
- Raw-connection, metadata, and health-check entry points restore reachable interrupt evidence from the failure they
  propagate when no transaction is open on the calling thread, including a cancelled connection checkout and a
  failure introduced or replaced by closing the borrowed connection. These entry points do not restore the flag
  inside a transaction; transaction completion restores reachable evidence from a failure that escapes the closure.
  A caller that handles cancellation inside the closure decides whether to re-interrupt the thread. Diagnostics
  preserve already-pending interruption.
- DuckDB vector parameters release the SQL ARRAY the bind creates: through the statement's deferred cleanup
  once the bind succeeds, and before the failure propagates when the bind itself fails, matching SQL ARRAY
  and STRUCT parameters. A driver that returns no ARRAY from `createArrayOf` still binds.
- Chunked batches release each chunk's freeable parameter resources after the chunk executes and its batch and
  parameter slots are cleared, including a trailing partial chunk. When the driver supports clearing parameter slots,
  `batchChunkSize` therefore bounds retained SQL ARRAY resources for vector, SQL ARRAY, and SQL STRUCT parameters.
  If `clearParameters()` throws `SQLFeatureNotSupportedException`, `UnsupportedOperationException`, or
  `AbstractMethodError`, resources stay queued and that resource-retention bound does not apply. Other reset
  failures, including transaction rollback, connection failure, and cancellation, propagate instead of being swallowed
  and allowing later chunks to execute or report success.
  Failed chunks release their resources during batch unwind or statement cleanup; when an earlier release failed,
  the unwind drain can run before the statement closes. A parameter-release failure alone leaves remaining chunks
  to execute, never replaces a statement failure, and retains the earliest release failure when several releases
  fail. Streamed statements release parameter resources after the cursor and statement close, because the streamed
  execution can still consume parameter values while delivering rows. If closing the cursor or statement and
  releasing a parameter both fail, the close failure is primary and the release failure is suppressed onto it.
- A savepoint-scope ownership conflict at transaction completion reports `ROLLED_BACK` instead of `IN_DOUBT`. The
  guard refuses the commit before any physical commit is issued, so the rollback that follows is provable; the
  connection is restored and released rather than aborted, and a conflict raised and handled by an independent
  transaction inside a retried closure no longer fences a retry of a later failure. The conflict itself is still
  never retried: the guard raises an `IllegalStateException` rather than a `DatabaseException`, so it leaves
  `Database::transactionWithRetry(...)` without reaching the retry condition. The conflict still fails the
  transaction with the same exception, and a rollback failure in the same scenario remains indeterminate and still
  discards the connection. Because the guard now runs ahead of the physical commit attempt,
  `MetricsCollector.didFailToCommitPhysicalTransaction(...)` no longer reports this conflict and
  `MetricsCollector.Snapshot.physicalTransactionsCommitFailed()` no longer counts it - commit-failure metrics count
  only a failed commit attempt. Because the outcome is no longer indeterminate,
  `MetricsCollector.didExitTransactionClosure(...)` reports `TransactionClosureOutcome.ROLLED_BACK` rather than
  `FAILED`, so `MetricsCollector.Snapshot.transactionClosuresRolledBack()` counts the conflict and
  `transactionClosuresFailed()` does not.

### Migration Notes

- Replace `Database.withDataSource(source).databaseType(type).build()` with
  `Database.with(source, type).build()`. Calls that previously omitted the type must now specify it;
  `DatabaseType.GENERIC` is an explicit choice for a database without dedicated dialect support. Remove calls to
  `DatabaseType.fromDataSource(...)` / `fromConnection(...)` and obtain the database type from application
  configuration. Recompile consumers against 4.8.0 because these public API removals are binary-incompatible.
- Dialect-sensitive SQL, including `ARRAY[:a, :b]` and `arr[:i]`, uses the configured type from the outset.
  Building a `Database` and reading its type do not acquire connections. Use `performHealthCheck(...)`
  when an explicit connectivity check is needed.
- `transactionWithRetry(...)` checks only the innermost ambient transaction for an identical `DataSource` instance.
  Different `Database` wrappers over that source share the guard. An inner transaction on another source can hide an
  older matching transaction, in which case retries run in a new independent transaction and do not restart either
  surrounding transaction. This existing runtime behavior is unchanged.
- Unsupported temporal-binding messages or capability details no longer override rollback, connection, cancellation,
  or unreadable failure evidence. Such failures now propagate instead of silently choosing another setter.
- JDBC drivers remain application-selected. The refreshed test dependencies do not force application
  driver upgrades. Applications adopting MariaDB Connector/J 4.0 should review its verified TLS default,
  stricter JDBC savepoint/query behavior, and streaming LOB modes. New DuckDB 2.0 database files use a
  storage format older DuckDB drivers cannot read; follow the driver migration guide before upgrading files.
- Built-in BLOB-to-`byte[]` and CLOB/NCLOB-to-`String` materialization now defaults to at most 16 MiB of bytes
  or 8,388,608 UTF-16 code units per value. This deliberate 4.8.0 behavior change can reject values accepted
  by earlier versions. Set larger positive limits or explicitly opt into unbounded materialization. Limits
  apply to scalar, record and bean targets before Pyranid's eager dialect conversion; driver buffering,
  custom mappers, ordinary VARCHAR values, and aggregate result-list size are outside their scope.
- Raw LOB/Object/Map results retain their driver and cursor lifetime. A resource-bearing value passed to a
  custom mapper is borrowed even if that mapper declines it; Pyranid cannot know whether the mapper retained
  the value. Custom column mapper order, handled-null semantics, and nested-attribute behavior are unchanged.
- Completion observer failures are contained. Existing post-transaction business hooks still propagate;
  a committed transaction can therefore report `COMMITTED` with a failure. Observe each retry attempt separately.
  Scope IDs are local diagnostics; nested scopes expose their enclosing scope ID.
- Notification readiness means registration plus a fresh initial reconciliation succeeded at least once. It is not
  durable delivery or a continuing health signal. Enable `pollEvery(...)` for independent fallback polling and keep
  reconciliation bounded and idempotent. Managed reconciliation runs on a dedicated serialized worker; requests
  arriving during a pass coalesce into a follow-up. With polling enabled, recoverable reconciliation
  `DatabaseException`s are observed and retried by later polls without reconnecting a healthy listener. Without
  polling, reconciliation failures retain the configured listener-retry behavior. Unexpected application failures,
  fatal errors, and reconciliation-failure observer failures remain terminal.
- `NotificationSupervisor.start(Executor)` retains the legacy application-owned executor and synchronous listener
  reconciliation behavior. It rejects `pollEvery(...)`, custom `threadFactory(...)`, and
  `onReconciliationFailure(...)` configuration; use `start()` for managed workers.
  Always call `requestShutdown()` and `awaitShutdown()` for orderly managed shutdown. `awaitShutdownAsync()`
  exposes the same `ShutdownResult` for asynchronous or deadline-limited waiting. A wait timeout does not
  force-cancel blocked JDBC work, and daemon threads do not replace cleanup. Data sources remain caller-owned.
- Elapsed timing includes consumer time while a cursor remains open and ends at early closure. Existing
  phase timings and OpenTelemetry `db.client.operation.duration` retain their previous meanings.
- `Database::useRawConnection(...)`, `Database::readDatabaseMetaData(...)`, and `Database::performHealthCheck(...)`
  now restore thread interruption before throwing when no transaction is open on the calling thread. An application
  that catches one of these failures outside a transaction and carries on therefore runs with the interrupt flag set
  where 4.7.x left it clear. What that costs depends on the code that follows: a later `transactionWithRetry(...)`
  admits no second attempt, while a driver that consumes a pending interrupt during its own connection checkout
  clears the flag silently instead. Call `Thread.interrupted()` before continuing if the cancellation was expected
  and handled. Inside a transaction nothing changes; these entry points restore no flag there, in 4.8.0 as in 4.7.x.
- JDBC work from another thread during `Transaction::withSavepoint(...)` now fails before reaching the driver.
  Coordinate that work after the savepoint scope ends. As before, an exception escaping `Database::participate(...)`
  marks the transaction rollback-only; handle an expected ownership conflict inside the participating callback
  if the transaction should continue.

## 4.7.0

### Added

- COMPATIBILITY.md documents which databases are detected as which `DatabaseType`, including wire-compatible
  databases that Pyranid does not test (CockroachDB, YugabyteDB, TiDB, Vitess/PlanetScale, H2, HSQLDB and
  others), the divergences worth knowing about each, and a warning that StarRocks is not safe to use as a
  transactional database through Pyranid despite being detected as MySQL.
- DuckDB support: `DatabaseType.DUCK_DB` with automatic detection from JDBC product name (`DuckDB`), URL
  (`jdbc:duckdb:`), and driver name signals, plus a dedicated internal dialect. DuckDB runs in-process, so
  integration coverage requires no container support.
- SQL STRUCT-to-record mapping: dialects that surface STRUCT columns as attribute-name-to-value maps
  (currently DuckDB) map them onto Java records, recursively - nested STRUCTs map to nested records,
  STRUCT lists map to `List<RecordType>`/array components, and attribute names follow the same
  `camelCase`/`snake_case` and `@DatabaseColumn` matching rules as result columns. A single-column STRUCT
  result maps directly to a record target (`SELECT person FROM ...` with `fetchObject(Person.class)`), with
  ordinary by-name row mapping always taking precedence. `Map` rows surface STRUCT values as plain
  insertion-ordered maps with no driver types, including elements of top-level STRUCT/JSON list columns.
  Top-level row records - the single-column STRUCT fallback included - are constructed via the configured
  `InstanceProvider`; nested records are constructed via their canonical constructors, and
  `CustomColumnMapper`s are not consulted for individual STRUCT attributes.
- SQL STRUCT parameter binding through `Parameters::sqlStructOf(...)`, backed by JDBC
  `Connection::createStruct(...)` on supported dialects (currently DuckDB). STRUCT parameters support
  typed `NULL`, defensive attribute copies, nested STRUCTs, SQL ARRAYs nested inside STRUCTs, and STRUCTs
  nested inside SQL ARRAYs while preserving Pyranid's normal parameter normalization and secure-diagnostic
  scrubbing. DuckDB instant-bearing attributes require a complete inline STRUCT declaration so Pyranid can
  distinguish `TIMESTAMP` from `TIMESTAMPTZ` and apply the configured database time zone. Named `CREATE TYPE`
  aliases do not expose their attribute types through this binding path and therefore fail fast for those
  values rather than risking a silent timezone-dependent conversion.
- Nested SQL ARRAY parameters: `Parameters::sqlArrayOf(...)` recursively materializes nested
  `SqlArrayParameter` values. Multidimensional binding is integration-verified on DuckDB when every
  dimension is represented by its own parameter and each containing level's base type names its element
  type (for example, outer `VARCHAR[]` and inner `VARCHAR`). DuckDB instant-bearing elements require an
  explicit `TIMESTAMP` or `TIMESTAMPTZ` base type; named aliases fail fast because their underlying timestamp
  semantics are unavailable to this binding path. Other drivers may impose different rules.
- A typed `Database::useRawConnection(Class<C>, RawConnectionOperation<? super C, T>)` overload for callback-scoped
  access to concrete driver connection APIs such as DuckDB Appender, Arrow, chunked results, profiling,
  progress, and Java UDF registration. Unlike the existing one-argument overload's guarded JDBC handle,
  this advanced overload exposes the unwrapped driver connection and therefore cannot enforce Pyranid's
  lifecycle protections; the connection and every resource derived from it must remain inside the callback.
  Driver-extension transaction rules still apply: in particular, a DuckDB Appender used as the first operation
  in a transaction requires an ordinary JDBC statement to start DuckDB's lazy native transaction before append.
- `VectorParameter` support on DuckDB: `Parameters.vectorOfFloats(...)`/`vectorOfDoubles(...)` bind to
  fixed-size `FLOAT[n]`/`DOUBLE[n]` ARRAY columns via the driver's SQL ARRAY support. Similarity
  comparisons require an explicit cast of the bound parameter, e.g.
  `array_cosine_distance(embedding, CAST(:probe AS FLOAT[3]))`.
- DuckDB exception classification: the driver reports no SQLStates or vendor codes, so
  `isUniqueConstraintViolation()`/`isForeignKeyViolation()` match DuckDB's stable `Constraint Error:`
  message shapes, and optimistic-concurrency write-write conflicts (`TransactionContext Error: ... conflict`)
  classify as retryable serialization failures, integrating with `RetryPolicy`. Query timeouts surface as
  `SQLTimeoutException` and classify via the generic path.
- DuckDB result-set niceties: `JSON` columns surface as `String`, `BLOB` columns as `byte[]`, `HUGEINT` as
  `BigInteger`, and `UUID` columns bind and map natively. Nested lists and maps are unwrapped recursively so
  map-shaped results do not retain DuckDB driver types.
- DuckDB list literals and subscripts use a DuckDB-aware SQL lexical mode, so named parameters work inside
  expressions such as `[:first, :second]` without being mistaken for SQL Server bracket-quoted identifiers.
- JDBC generated-key retrieval (`executeReturningGeneratedKey(...)`) is guarded on DuckDB with a clear
  `DatabaseException` directing callers to `INSERT ... RETURNING`, instead of the driver's unhelpful
  `SQLFeatureNotSupportedException`.

### Fixed

- PostgreSQL-specific parameters, exception metadata, and notification receive now work with pgjdbc and the
  explicitly supported YugabyteDB smart driver. `PostgresDialect` resolved `PGobject` and `PSQLException` by
  their pgjdbc names, so on YugabyteDB's
  "smart driver" - which ships the same classes under `com.yugabyte.util` - `Parameters.json(...)` and
  `Parameters.vectorOfDoubles(...)` failed with `NoClassDefFoundError` when pgjdbc was absent, or bound an
  object the driver did not recognize when both drivers were on the classpath. Notification receive was
  affected too: `PostgresNotificationTransport` statically linked `PGConnection`/`PGNotification`, so
  `Database::isNotificationListeningSupported()` reported `false` on a fork even though the driver was
  present and capable. Pyranid now resolves the supported driver types at runtime without static
  driver-type linkage, using `Connection::unwrap` when a pool or proxy exposes the underlying driver API.
  This release explicitly supports pgjdbc and the `com.yugabyte` smart driver; arbitrary repackaged forks are
  not part of the compatibility contract. An advisory integration leg covers JSONB binding plus enabled
  notification send/receive on YugabyteDB 2026.1.1.1 with smart driver 42.7.3-yb-4.
- Notification sends and listener sessions against a PostgreSQL-compatible server where `LISTEN`/`NOTIFY` is
  unavailable in the current version or configuration now fail with the documented
  `UnsupportedOperationException` and an explanatory message instead of an opaque syntax or feature error.
  CockroachDB does not implement the feature and rejects Pyranid's generated SQL with `42601`/`42883`.
  YugabyteDB offers it as an Early Access feature in v2025.2.3 and later, disabled by default behind
  `ysql_yb_enable_listen_notify` on Masters and TServers; the disabled configuration reports `0A000`.
- `DatabaseException::isForeignKeyViolation()` now recognizes SQLStates `23504` and `23506` in addition to the
  SQL-standard `23503`, so referential-integrity violations classify correctly on engines that report the two
  directions of the violation under different codes. H2 uses `23506` when a child row points at a missing
  parent and HSQLDB uses `23504` when a parent row that still has children is deleted; each previously
  classified as "not a foreign-key violation" for that direction. PostgreSQL, MySQL-family, Oracle, SQL Server,
  and SQLite are unaffected, as none of them emit `23504` or `23506`.
- Bracket-quoted identifiers following `SET` are now recognized as identifiers rather than subscripts, so
  named-parameter parsing no longer looks inside them. `UPDATE t SET [a:b] = :id` previously parsed `:b` as
  a named parameter and demanded a binding for it; it now binds only `:id`. This affects every database
  whose SQL uses bracket-quoted identifiers (primarily SQL Server); subscript expressions such as
  `arr[a:b]` are unchanged and still parse `:b`.

### Changed

- Two public members changed from primitives to boxed wrapper types so the public API expresses nullness
  uniformly with JSpecify annotations, which cannot be applied to primitives:
  `ParameterRedactor::redactParameter`'s `parameterIndex` parameter (`int` -> `@NonNull Integer`, matching
  every sibling SPI, all of which already took `Integer`) and `ResultSetMapper::DEFAULT_PLAN_CACHE_CAPACITY`
  (`int` -> `Integer`). `ResultSetMapper::DEFAULT_PREFERRED_COLUMN_MAPPER_CACHE_CAPACITY` is deliberately
  left alone - it is already deprecated for removal in 5.0.0 and has no effect. See "Intentional breaks in
  4.7.0" in COMPATIBILITY.md.
- `RawConnectionOperation` now takes the callback connection type as well as the result type
  (`RawConnectionOperation<C extends Connection, R>`). Inline `useRawConnection(...)` lambdas are unchanged,
  and the erased functional-method descriptor remains `(Connection) -> Optional`, but source that names the
  functional-interface type explicitly must add `Connection` as its first type argument.
- Temporal parameters (`LocalDate`, `LocalTime`, `LocalDateTime`, `OffsetDateTime`, `Instant`) now bind
  with untyped `PreparedStatement::setObject` on dialects whose drivers reject explicit target SQL types
  (currently DuckDB), and `OffsetTime` binds there as its ISO-8601 string form (DuckDB's driver accepts
  `setObject(OffsetTime)` but rejects it at execute time, so try-bind fallback cannot detect it); other
  databases continue to bind exactly as before.

### Migration Notes

- The two public members boxed in this release (see "Changed") are binary-incompatible, so code compiled
  against 4.6.x must be recompiled against 4.7.0. Ordinary calls to `ParameterRedactor::redactParameter(...)`
  continue to compile via autoboxing, and inferred lambda parameters need no source change. Named or anonymous
  implementations must change the overriding parameter from `int` to `Integer`; an explicitly typed lambda
  parameter (`(context, int index, parameter) -> ...`) must likewise use `Integer` or become inferred.
  `ResultSetMapper::DEFAULT_PLAN_CACHE_CAPACITY` is no longer a constant variable, so it cannot be used in
  annotation values, `case` labels, or other compile-time constant-expression contexts.
- Source that explicitly names `RawConnectionOperation<R>` must change to
  `RawConnectionOperation<Connection, R>`. Inline one-argument `useRawConnection(...)` lambdas do not change,
  and ordinary previously compiled call sites remain JVM-linkage-compatible because the callback method's
  erased descriptor is unchanged. Code or frameworks that reflect on a callback implementation's generic
  interfaces may reject the old one-argument generic signature; recompile those callback implementations.
- `DatabaseType` gained the `DUCK_DB` constant. Exhaustive `switch` expressions over `DatabaseType` in
  application code must add a `DUCK_DB` (or `default`) arm when recompiling against 4.7.0.
- A single `NULL` SQL STRUCT fetched directly as a record produces `Optional.empty()` from single-object
  fetches and a `null` element in list/stream results, consistent with existing `NULL` standard-type handling.
- DuckDB SQL that uses `:` in struct literals (`{'key':expr}`) or list slicing (`list[a:b]`) collides with
  Pyranid's named-parameter syntax when the character after `:` can start an identifier. Write a space
  after the colon (`{'key': expr}`), or use `struct_pack(key := expr)` / `list_slice(...)` instead.
  DuckDB's `::` casts and `->`/`->>` JSON operators need no escaping. Named parameters inside DuckDB list
  literals (`[:first, :second]`) now bind as expected.
- SQL containing `[` whose DuckDB lexical parse differs from the standard parse - for example a SQL Server
  bracket-quoted identifier that contains a colon, as in `[a:ignored]` - now requires a known
  `DatabaseType`, so such a statement may trigger lazy database-type detection (and its connection
  checkout) where it previously did not. Ordinary bracket-quoted identifiers such as `[order]` parse
  identically in both modes and are unaffected. Configure `Database.Builder::databaseType(...)`
  explicitly to avoid the lookup. This matches the existing behavior for MySQL-specific lexical variants.

## 4.6.1

### Fixed

- Transaction attempts that fail while beginning the physical transaction no longer manufacture an illegal rollback,
  report a false `IN_DOUBT` outcome, or suppress a policy-approved retry before transactional database work could execute.
  Failed begin candidates are discarded, and a begin failure caught inside the closure is retained and rethrown before
  commit.
- When the JDBC connection supports network-timeout inspection and mutation, PostgreSQL notification cleanup now caps the
  `UNLISTEN *` statement round trip at 30 seconds while preserving any stricter positive timeout. Explicit capability
  failures before timeout mutation retain the legacy cleanup path. Other timeout, command, statement-close, or restoration
  failures mark the listener connection uncertain and route it through abort-then-close instead of returning it to the pool.

### Documentation

- Clarified late-interrupt reconciliation in the notification receive Javadocs and corrected the supervisor example so
  bounded Pyranid transactions run with the interrupt temporarily cleared and restore the cancellation signal afterward.
- Documented PostgreSQL listener `socketTimeout` guidance and the distinct bounds for statement cleanup versus partial
  protocol-frame receive stalls.

### Migration Notes

- Post-transaction operations can receive `ROLLED_BACK` for a failed physical-transaction begin whose candidate connection
  Pyranid discarded before application transaction work could execute, even when no JDBC `rollback()` call was made. Treat
  `ROLLED_BACK` as a determinate guarantee that no application transaction work committed. `IN_DOUBT` remains reserved for
  failures where application transaction work could have executed and Pyranid cannot prove the final database outcome.

## 4.6.0

### Added

- Added generic notification APIs: `Notification`, `NotificationSession`,
  `NotificationSessionOperation`, `Database.sendNotification(...)`,
  `Database.withNotificationSession(...)`, and
  `Database.isNotificationListeningSupported()`. PostgreSQL `LISTEN`/`NOTIFY` is
  the only currently supported implementation. Listening uses one caller-owned,
  callback-scoped physical session with no automatic reconnect; applications
  own durable reconciliation, retry, supervision, and topology. Notification
  payloads are nullable, and their null/empty-string behavior remains
  database-specific.
- Added low-cardinality notification-session lifecycle callbacks and
  `NotificationSnapshot` to `MetricsCollector`.

### Fixed

- Fixed a transaction-completion data-integrity risk on rollback failure.
  Cleanup could restore JDBC auto-commit after rollback failed, which could
  implicitly commit still-active work that the caller expected to be rolled
  back even though the transaction reported failure. The failed-rollback route
  dates to Pyranid's original transaction implementation; an additional route
  through a pending thread interrupt was introduced in 4.5.0.
- Transaction completion now preserves pending interrupts while still running
  commit or rollback. Connections whose final outcome is indeterminate are
  aborted and closed without restoring auto-commit or other mutable state,
  post-transaction hooks receive `IN_DOUBT`, and retry policies do not replay
  the work. A commit-phase serialization failure remains eligible for a
  policy-approved retry only when Pyranid's follow-up rollback succeeds; a
  failed rollback remains `IN_DOUBT` and terminal. If connection-state
  restoration fails after an otherwise definite commit or rollback, Pyranid
  stops further restoration and conservatively discards that connection too.

### Changed

- Updated the provided pgjdbc dependency and PostgreSQL notification-receive
  baseline to 42.7.13.

### Migration Notes

- Treat `TransactionResult.IN_DOUBT` as terminal uncertainty, not as a synonym
  for rollback. It now includes rollback failures; reconcile authoritative
  state instead of running commit-only or rollback-only side effects.
  `transactionWithRetry(...)` never replays an `IN_DOUBT` attempt. A
  commit-phase serialization failure followed by a successful rollback is a
  definite `ROLLED_BACK` result and remains eligible for the configured retry
  policy.
- Transaction connections are now discarded after an indeterminate completion
  or failed connection-state restoration instead of being returned to the pool
  with uncertain state. Pools may create replacement connections if these
  failures occur.
- Notification delivery is lossy and non-durable. Treat notifications as hints
  to reconcile authoritative state. PostgreSQL receive support requires pgjdbc
  42.7.13 or newer at runtime; sending remains pure SQL and does not require the
  receive adapter.
- Listener connections require backend-session affinity. Direct PostgreSQL and
  PgBouncer session pooling are supported listener sources; PgBouncer transaction
  or statement pooling is unsupported and can appear to register successfully
  before notification delivery silently stops.
- On Java 21 or newer, interrupting a virtual thread during an applicable
  system-default socket read can close the listener connection and surface as a
  terminal `DatabaseException` instead of a clean `InterruptedException`.

## 4.5.0

### Fixed

- `DatabaseException` messages and DBMS metadata fields (e.g. `getDetail()`, `getDbmsMessage()`) now
  best-effort scrub verbatim occurrences of `SecureParameter` values echoed by the database driver
  (for example, PostgreSQL constraint-violation detail such as `Key (email)=(...) already exists`).
  The original driver exception remains fully intact as the `cause`: any sink that renders the stack
  trace or walks `getCause()` (log appenders, error trackers) can still contain the raw value - treat
  the cause chain as sensitive. The scrub is verbatim-only and skips `null`, `Boolean`, very short
  values (to avoid corrupting unrelated diagnostics), and vector parameters (drivers render vectors as
  literals that never match a Java rendering).
- `StatementLog` now carries Pyranid's wrapped `DatabaseException` on driver-failure paths (previously
  the raw driver exception on some paths), so statement logs render scrubbed, redaction-aware
  diagnostics consistently.
- Transaction retries no longer replay a closure after the database commit has succeeded but connection
  cleanup or a post-transaction callback fails. JDBC `Error` instances also remain the primary failure
  when connection cleanup produces a secondary exception.
- Automatic database-type detection now uses the active transaction connection, so transaction metrics
  and exception classification report the real dialect without borrowing a second connection.
- Transaction connection and savepoint lock acquisition is now interruptible. A failed rollback to a
  savepoint marks the transaction rollback-only instead of allowing a later commit attempt.
- Named-parameter parsing now handles MySQL `#` comments and backslash-escaped strings, Oracle alternative
  quoting, and whitespace before PostgreSQL array subscripts without misclassifying parameters. Ambiguous
  MySQL syntax is resolved after dialect detection and cached per lexical mode.
- Nested secure/optional IN-list values now unwrap consistently, reject null elements before JDBC work,
  and retain element-level diagnostic masks.
- Planned and non-planned row mapping now share additive column-alias semantics, unwrap driver wrapper
  objects before assigning `Object` properties, and fall back when typed temporal getters are unsupported.
- Guarded raw-connection vendor-interface unwrapping can no longer expose a lifecycle-capable physical
  `Connection`, and any returned proxy expires when the callback finishes.

### Added

- `SELECT` rows can now be fetched as insertion-ordered maps via the `Query.mapRowType()` result type
  token, e.g. `List<Map<String, Object>> rows = database.query("SELECT * FROM car").fetchList(Query.mapRowType())`.
  Raw `Map.class`/`LinkedHashMap.class` tokens are also accepted (yielding raw result types due to
  type erasure). Keys are normalized (lowercase) column labels so lookups are portable across all
  supported databases; values are extracted with the same dialect-aware logic as record/bean mapping.
  Duplicate column labels fail fast - use aliases to disambiguate.
- `Query.resultSetMapper(...)` and `Query.preparedStatementBinder(...)` for per-query overrides of the
  database-wide mapping/binding SPIs - for example, inline-mapping an ad-hoc join projection with a
  `ResultSetMapper` implementation without configuring it database-wide. Its generic map method cannot be implemented by a Java lambda.
- Added regression guards for Pyranid's virtual-thread story: a source-policy test banning `synchronized`
  from main source, and a JFR-based test asserting a concurrent virtual-thread workload produces no
  `jdk.VirtualThreadPinned` events attributable to Pyranid code.
- Added a portable integration test asserting microsecond timestamp precision survives round trips on
  every supported database (fractional-second columns such as `DATETIME(6)`/`DATETIME2(6)`).
- Added `java.time.Year` and `java.time.YearMonth` scalar support: `Year` binds as `INTEGER` and maps
  back from integer-like, string, or `DATE`-surfaced year columns (e.g. MySQL `YEAR`); `YearMonth` binds
  as its ISO-8601 string form (e.g. `2027-12`) and maps back from strings. Both work as single-column
  targets and record/bean properties.
- Vector columns (e.g. pgvector) now read back into `float[]` and `double[]` targets - Pyranid parses
  the vector literal (such as `[0.1,0.2,0.3]`) that drivers surface for vector columns. Vector support
  is now symmetric with the existing `Parameters.vectorOfFloats(...)`/`vectorOfDoubles(...)` bind side.

### Changed

- Preferred custom-column-mapper caching was removed because cache keys could not safely represent mapper
  applicability. The related 4.x builder setting and constant remain as deprecated no-ops for compatibility.
- CI now enforces instruction and branch coverage floors, validates JDK 21 virtual-thread pin detection with
  a positive control, and exposes the long-running heap-stability test through a manual workflow run.

### Migration Notes

- `StatementLog.getException()` on driver-failure paths now returns the Pyranid `DatabaseException`
  wrapper; the raw driver exception remains available via its `getCause()`.
- `Map.class` and `LinkedHashMap.class` result type tokens are now intercepted by the built-in map-row
  handling before custom row-level mapping runs: a `CustomColumnMapper` registered for raw `Map` targets
  is no longer consulted for these tokens, `LinkedHashMap.class` now returns populated rows (previously
  an empty bean-mapped instance), and the well-known JDK map tokens `HashMap.class`, `TreeMap.class`,
  `Hashtable.class`, `ConcurrentHashMap.class`, `SortedMap.class`, `NavigableMap.class`, and
  `ConcurrentMap.class` now fail fast with a clear `DatabaseException` (previously they bean-mapped to
  empty instances). Other `Map`-implementing classes keep their JavaBean-path behavior.
- The secure-parameter scrub applies to exceptions raised during statement execution. Exceptions raised
  outside a statement context - commit/rollback time (e.g. deferred constraint violations), connection
  acquisition, and raw-connection operations - are not scrubbed and may carry driver-echoed values in
  their message and DBMS metadata fields.
- `ResultSetMapper.Builder.preferredColumnMapperCacheCapacity(...)` and
  `DEFAULT_PREFERRED_COLUMN_MAPPER_CACHE_CAPACITY` are deprecated no-ops in 4.5.0 and are planned for
  removal in 5.0.0.

## 4.4.0

### Added

- Added `SecureParameter` and `Parameters.secure(...)` for display-only masking of sensitive bound parameter values in Pyranid diagnostics while preserving normal JDBC binding behavior.
- Added `ParameterRedactor`, `ParameterRedactor.redactAll()`, `Database.Builder.parameterRedactor(...)`, and `Database.getParameterRedactor()` for opt-in database-wide redaction of non-secure parameters.
- Added `StatementContext.getRedactedParameters()` for safe diagnostic rendering; `SecureParameter` masks take precedence over any configured redactor.
- Added `RetryPolicy` with explicit retry attempts, retry conditions, and fixed/exponential backoff strategies.
- Added `Database.transactionWithRetry(...)` overloads for retrying whole transaction closures after retryable database failures.
- Added `TransactionRetryResult` for successful retry diagnostics, including the successful value and failures recovered before success.
- Added `DatabaseException.isSerializationFailure()` and `DatabaseException.isTimeout()` classification predicates.

### Changed

- `DatabaseException` classification predicates now return non-null boxed `Boolean` values.
- `StatementContext.toString()` and `StatementLog.toString()` now render redacted parameters instead of raw parameter values.
- `DatabaseException` statement diagnostics now include bounded parameter display values in addition to SQL. Secure parameters are masked, and non-secure values are rendered through the configured `ParameterRedactor`.
- Default generated statement IDs now render as numeric counters instead of `com.pyranid.N` strings.
- Batch statement diagnostics now render a bounded batch summary instead of expanding every parameter group. Raw batch values remain available through `StatementContext.getParameters()` for trusted programmatic consumers.

### Migration Notes

- `DatabaseException` messages now include `parameters=[...]` instead of `parameterCount=...`. Under the default `ParameterRedactor.none()`, non-secure, non-batch values render verbatim and are bounded for size; wrap sensitive values with `Parameters.secure(...)` or configure `Database.Builder.parameterRedactor(ParameterRedactor.redactAll())` if exception text may leave a trusted boundary.
- `DatabaseException.isUniqueConstraintViolation()`, `isForeignKeyViolation()`, `isDeadlock()`, and `isTransient()` now return boxed `Boolean` instead of primitive `boolean`.
- Default generated statement IDs now render as numeric counters instead of `com.pyranid.N` strings. Update log parsers or assertions that match the old format.
- Batch diagnostics now render a bounded summary such as `<batch: 2000 groups x 3 parameters>` instead of individual group values. Use `StatementContext.getParameters()` only in trusted code that intentionally needs raw batch groups.

## 4.3.1

### Fixed

- Corrected a broken Maven Central direct-download link in the README.
- Fixed a non-compiling custom parameter binder code sample in the README.

## 4.3.0

### Added

- Added first-class database type detection and dialect behavior for MySQL, MariaDB, SQLite, and SQL Server, with more robust Oracle detection.
- Added conservative `DatabaseException` classification predicates for unique constraint violations, foreign-key violations, deadlocks, and transient failures across supported database types.
- Added dialect-specific UUID binding for MySQL, MariaDB, SQLite, SQL Server, Oracle, and PostgreSQL.
- Added guarded SQL ARRAY binding so unsupported databases fail with a clear Pyranid exception instead of leaking driver-specific failures.
- Added MySQL/MariaDB streaming setup, SQL Server `datetimeoffset` mapping, Oracle timestamp-with-time-zone handling, and stricter generated-key handling for Oracle.
- Added SQL Server, Oracle, and MariaDB integration-test profiles, plus broader portable integration coverage for vendor-specific JSON, UUID, temporal, generated-key, exception, numeric, and DML-returning behavior.

## 4.2.0

### Added

- Added the `MetricsCollector` API, disabled and in-memory collectors, statement result metadata, and build-time `Database.Builder.metricsCollector(...)` configuration.
- Added metrics callbacks for statement execution, statement/transaction connection acquisition and release, logical and physical transaction lifecycle, savepoints, streaming result sets, and post-transaction operations.

## 4.1.0

### Changed

- Updated the provided PostgreSQL JDBC driver dependency to `42.7.11`.
- `Database.build()` no longer opens a connection to detect database type when `databaseType(...)` is not explicitly configured. Automatic detection now happens lazily when `databaseType` is first requested.
- Numeric result mapping now rejects lossy narrowing for integer-like targets instead of silently truncating or overflowing.
- Numeric mapping to `Boolean` now treats fractional values between `-1` and `1`, excluding zero, as `true`; these previously mapped to `false` due to integer truncation.
- Database operation failures now include bounded SQL and parameter count context without logging raw parameter values.
- Rollback failures are now attached as suppressed exceptions when user transaction code has already thrown.
- Completed transaction handles now reject mutating and JDBC-touching operations with `IllegalStateException`.
- Internal LRU caches now force maintenance after a small bounded over-capacity window to avoid unbounded growth under bursty unique-key writes.

### Added

- Added `Transaction.withSavepoint(...)` helpers for closure-scoped partial rollback.
- Added `Transaction.releaseSavepoint(Savepoint)` for explicit raw-savepoint cleanup.

### Migration Notes

- Applications that relied on construction-time database connectivity validation should validate connectivity separately or explicitly call a database operation at startup.
- Applications that relied on lossy numeric narrowing should update target types or handle the new `DatabaseException`.
  Affected cases include:
  - `BIGINT`/`NUMERIC` values outside the destination primitive wrapper range, such as mapping `BIGINT` to `Integer`.
  - Fractional `NUMERIC`/`DECIMAL` values mapped to integer-like targets such as `Integer`, `Long`, or `BigInteger`.
  - Non-finite floating point values mapped to `Float` or `Double`.
  - Numeric-to-`Character` mappings outside the valid `char` range or with a fractional value.
- Applications that retain `Transaction` handles beyond the transaction closure should stop doing so; mutating and JDBC-touching methods now fail after completion.
