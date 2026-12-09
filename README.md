<a href="https://www.pyranid.com">
    <picture>
        <source media="(prefers-color-scheme: dark)" srcset="https://cdn.pyranid.com/pyranid-gh-logo-dark-v3.png">
        <img alt="Pyranid" src="https://cdn.pyranid.com/pyranid-gh-logo-light-v3.png" width="300" height="94">
    </picture>
</a>

### What Is It?

A zero-dependency JDBC interface for modern Java applications, powering production systems since 2015.

Pyranid takes care of boilerplate and lets you focus on writing and thinking in SQL.  It is not an ORM.

Pyranid makes working with JDBC pleasant and puts your relational database first. Writing SQL "just works". Closure-based transactions are simple to reason about. Modern Java language features are supported.

No new query languages to learn. No leaky object-relational abstractions. No kitchen-sink frameworks that come along for the ride. No magic.

Full documentation is available at [https://www.pyranid.com](https://www.pyranid.com).

See the [changelog](CHANGELOG.md) for release notes and upgrade guidance.

### Design Goals

* Small codebase
* Immutability/thread-safety
* Zero dependencies
* [DI-friendly](https://en.wikipedia.org/wiki/Dependency_injection)
* Contract/interface-driven: bring your own implementations for almost anything

Pyranid is designed to be small and easy to understand - auditable end-to-end by a human or AI agent.

Its [API design](https://javadoc.pyranid.com) aims for a minimal footprint with a high strength-to-weight ratio.

### License

[Apache 2.0](https://www.apache.org/licenses/LICENSE-2.0)

### Do Zero-Dependency Libraries Interest You?

Similarly-flavored commercially-friendly OSS libraries are available.

* [Soklet](https://www.soklet.com) - DI-friendly HTTP 1.1 (and SSE) server that supports [JEP 444 Virtual Threads](https://openjdk.org/jeps/444)
* [Lokalized](https://www.lokalized.com) - natural-sounding translations (i18n) via expression language

### Maven Installation

Java 17+

```xml
  <dependency>
  <groupId>com.pyranid</groupId>
  <artifactId>pyranid</artifactId>
  <version>4.10.0</version>
</dependency>
```

Java 8+ (legacy; only critical fixes will be applied)

```xml
<dependency>
  <groupId>com.pyranid</groupId>
  <artifactId>pyranid</artifactId>
  <version>1.0.17</version>
</dependency>
```

### Direct Download

You can download the Pyranid jar directly from [Maven Central](https://repo1.maven.org/maven2/com/pyranid/pyranid/4.10.0/pyranid-4.10.0.jar). No other dependencies are required.

## Configuration

[`Database`](https://javadoc.pyranid.com/com/pyranid/Database.html) instances are immutable, thread-safe, and intended to be shared. Mutable [`Query`](https://javadoc.pyranid.com/com/pyranid/Query.html) builders are single-use, single-thread objects. Application-supplied database-wide hooks can be invoked concurrently and must be thread-safe.

### Minimal setup

```java
// Create a Database backed by a PostgreSQL DataSource
DataSource dataSource = ...;
Database database = Database.with(dataSource, DatabaseType.POSTGRESQL).build();
```

Both the data source and database type are required and must be non-null. Choose the type that matches your database; use [`DatabaseType::GENERIC`](https://javadoc.pyranid.com/com/pyranid/DatabaseType.html#GENERIC) for a database without dedicated dialect support.

### Customized setup

```java
// Controls how Pyranid creates instances of objects that represent ResultSet rows
InstanceProvider instanceProvider = new InstanceProvider() {
  @Override
  @NonNull
  public <T> T provide(@NonNull StatementContext<T> statementContext,
                       @NonNull Class<T> instanceType) {
    // You might have your DI framework vend regular object instances
    return guiceInjector.getInstance(instanceType);
  }
  
  @Override
  @NonNull
  public <T extends Record> T provideRecord(@NonNull StatementContext<T> statementContext,
                                            @NonNull Class<T> recordType,
                                            Object @Nullable ... initargs) {
    // If you use Record types, customize their instantiation here.
    // Default implementation will use the canonical constructor
    return InstanceProvider.super.provideRecord(statementContext, recordType, initargs);
  }
};

// Handles copying data from a ResultSet row to an instance of the specified type.
// Supports JavaBeans, records, and standard JDK types out-of-the-box.
// Plan caching (on by default) trades memory for faster mapping of wide ResultSets.
// Normalization locale should match the language of your database tables/column names.
// CustomColumnMappers supply "surgical" overrides to handle custom types.
// If multiple mappers apply, Pyranid tries them in list order.
ResultSetMapper resultSetMapper = ResultSetMapper.withPlanCachingEnabled(false)
  .normalizationLocale(Locale.forLanguageTag("pt-BR"))
  .customColumnMappers(List.of(new CustomColumnMapper() {
    @NonNull
    @Override
    public Boolean appliesTo(@NonNull TargetType targetType) {
      // Can also apply to parameterized types, e.g.
      // targetType.matchesParameterizedType(List.class, UUID.class) for List<UUID>
      return targetType.matchesClass(Money.class);
    }

    @NonNull
    @Override
    public MappingResult map(
      @NonNull StatementContext<?> statementContext,
      @NonNull ResultSet resultSet,
      @NonNull Object resultSetValue,
      @NonNull TargetType targetType,
      @NonNull Integer columnIndex,
      @Nullable String columnLabel,
      @NonNull InstanceProvider instanceProvider
    ) {
      // Convert the ResultSet column's value to the "appliesTo" Java type.
      // Don't need null checks - this method is only invoked when the value is non-null
      String moneyAsString = resultSetValue.toString();
      Money money = Money.parse(moneyAsString);

      // Or return MappingResult.fallback() to let the next applicable custom mapper run.
      // If none handles the value, Pyranid continues with normal mapping behavior.
      return MappingResult.of(money);
    }
  }))
  .build();

// Binds parameters to a SQL PreparedStatement.
// CustomParameterBinders supply "surgical" overrides to handle custom types.
// If multiple binders apply, Pyranid tries them in list order.
// Here, we transform Money instances into a DB-friendly string representation 
PreparedStatementBinder preparedStatementBinder = PreparedStatementBinder.withCustomParameterBinders(List.of(
  new CustomParameterBinder() {
    @NonNull
    @Override
    public Boolean appliesTo(@NonNull TargetType targetType) {
      return targetType.matchesClass(Money.class);
    }		
			
    @NonNull
    @Override
    public BindingResult bind(
      @NonNull StatementContext<?> statementContext, 
      @NonNull PreparedStatement preparedStatement,
      @NonNull Integer parameterIndex,
      @NonNull Object parameter
    ) throws SQLException {
      // Convert Money to a string representation for binding.
      // Don't need null checks - this method is only invoked when the value is non-null
      Money money = (Money) parameter;
      String moneyAsString = money.stringValue();
			
      // Bind to the PreparedStatement
      preparedStatement.setString(parameterIndex, moneyAsString);

      // Or return BindingResult.fallback() to let the next applicable custom binder run.
      // If none handles the value, Pyranid's normal binding rules apply.
      return BindingResult.handled();
    }
  }  
));

// Optionally logs SQL statements
StatementLogger statementLogger = new StatementLogger() {
  @Override
  public void log(@NonNull StatementLog statementLog) {
    // Send to whatever output sink you'd like
    out.println(statementLog);
  }
};

// Match the zone of stored wall-clock values and configured database sessions.
// This does not change the JDBC connection or server session zone.
ZoneId timeZone = ZoneId.of("UTC");

Database customDatabase = Database.with(dataSource, DatabaseType.POSTGRESQL)
  .timeZone(timeZone)
  .ambiguousTimestampBindingStrategy(TIMESTAMP_WITH_TIME_ZONE)
  .instanceProvider(instanceProvider)
  .resultSetMapper(resultSetMapper)
  .preparedStatementBinder(preparedStatementBinder)
  .statementLogger(statementLogger)
  .queryTimeout(Duration.ofSeconds(30))
  .fetchSize(500)
  // Cache parsed SQL strings (0 disables caching).
  .parsedSqlCacheCapacity(1024)
  .build();
```

### Obtaining a DataSource

Pyranid works with any [`DataSource`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/javax/sql/DataSource.html) implementation. If you have the freedom to choose, [HikariCP](https://github.com/brettwooldridge/HikariCP) (application-level) and [PgBouncer](https://www.pgbouncer.org/) (external; Postgres-only) are good options.

```java
// HikariCP
DataSource hikariDataSource = new HikariDataSource(new HikariConfig() {{
  setJdbcUrl("jdbc:postgresql://localhost:5432/my-database");
  setUsername("example");
  setPassword("secret");
  setConnectionInitSql("SET TIME ZONE 'UTC'");
}});

// PgBouncer (using Postgres' JDBC driver-provided DataSource impl)
DataSource pgBouncerDataSource = new PGSimpleDataSource() {{
  setServerNames(new String[] {"localhost"});
  setPortNumber(5432);
  setDatabaseName("my-database");
  setUser("example");
  setPassword("secret");
  setPreferQueryMode(PreferQueryMode.SIMPLE);
}};
```

## Queries

Pyranid supports named parameters (e.g. `:id`) only; positional `?` parameters are not supported.

### SQL Parsing Rules

Pyranid scans SQL before handing it to JDBC so it can translate named parameters into [`PreparedStatement`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/PreparedStatement.html) placeholders. It ignores parameter-looking text inside string literals, quoted identifiers, comments, PostgreSQL dollar-quoted strings, and SQL Server-style bracket-quoted identifiers. For a configured DuckDB database, brackets are treated as list/subscript syntax instead, so list literals such as `[:first, :second]` can contain named parameters. Unterminated quotes, dollar-quoted strings, and block comments fail fast with an [`IllegalArgumentException`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/IllegalArgumentException.html).

Unquoted `?` placeholders are rejected for every database type except PostgreSQL's recognized operator forms, including a stray placeholder after an expression such as `'Hello, ' || ?`. The check runs before JDBC acquisition or execution, so positional slots cannot shift named bindings. Question marks inside the dialect's quoted text or comments remain literal text. Use named parameters with [`Query`](https://javadoc.pyranid.com/com/pyranid/Query.html); raw JDBC access retains JDBC's own parameter syntax.

In 4.10.0 each [`Database`](https://javadoc.pyranid.com/com/pyranid/Database.html) compiles SQL for its configured dialect. Use `:name` for every application binding. Pyranid rejects SQL that mixes a PostgreSQL or DuckDB native parameter such as `$1` with `:name`. A PostgreSQL or DuckDB `PREPARE` command may still use native markers when Pyranid binds no values. SQLite markers such as `@name`, `$name` and `:1`, and Oracle positional markers such as `:1`, fail during compilation.

Use an ordinary ASCII space after `--` to start a portable line comment on MySQL or MariaDB. Pyranid also recognizes an ASCII control character there. In `SELECT 10--:delta`, the two minus signs add the bound value to ten. With a MySQL `latin1` client character set, the server also accepts a nonbreaking space (U+00A0) after `--`. Pyranid uses the same ASCII rule for every client character set, so it can require a binding for a name such as `:example` inside that comment.

PostgreSQL JSONB/hstore `?`, `?|`, and `?&` operators are supported. When the [`Database`](https://javadoc.pyranid.com/com/pyranid/Database.html) is configured as PostgreSQL, Pyranid automatically emits pgjdbc's escaped `??` form for those operators while preserving named-parameter binding.

For SQL Server and SQLite, brackets always quote identifiers, including in predicates and implicit aliases such as `SELECT 1 [a:b]`. Other database types retain their existing subscript rules. Pyranid selects the lexical mode using the database type supplied to [`Database.with(dataSource, databaseType)`](https://javadoc.pyranid.com/com/pyranid/Database.html#with(javax.sql.DataSource,com.pyranid.DatabaseType)), including for `ARRAY[:a, :b]` and `arr[:i]`.

In PostgreSQL, `items[lo:hi]` slices an array using the SQL expressions `lo` and `hi`. To omit the lower bound and slice through the SQL column `hi`, write `items[: hi]` with a space after the colon. The compact form `items[:hi]` binds the named parameter `hi` and returns one element.

DuckDB SQL uses `:` inside struct literals (`{'key':expr}`) and list slicing (`list[a:b]`); when the character after `:` can start an identifier, Pyranid parses it as a named parameter. Write a space after the colon (`{'key': expr}` - bound parameters still work, e.g. `{'key': :value}`), or use `struct_pack(key := expr)` / `list_slice(...)`. DuckDB `::` casts and `->`/`->>` JSON operators need no escaping.

Suppose we have a custom `Car` like this:

```java
public enum Color { BLUE, RED }

// Follows JavaBean conventions for getters/setters
public class Car {
  private Long id;
  private Color color;

  public Long getId() { return this.id; }
  public void setId(Long id) { this.id = id; }

  public Color getColor() { return this.color; }
  public void setColor(Color color) { this.color = color; }
}
```

We might query for it like this:

```java
// A single car
Optional<Car> car = database.query("SELECT * FROM car LIMIT 1")
  .fetchObject(Car.class);

// A single car, binding named parameters
Optional<Car> specificCar = database.query("SELECT * FROM car WHERE id=:id")
  .bind("id", 123)
  .fetchObject(Car.class);

// Multiple cars
List<Car> blueCars = database.query("SELECT * FROM car WHERE color=:color")
  .bind("color", Color.BLUE)
  .fetchList(Car.class);

// In addition to custom types, you can map to primitives and many JDK builtins out of the box.
// See 'ResultSet Mapping' section for details
Optional<UUID> id = database.query("SELECT id FROM widget LIMIT 1").fetchObject(UUID.class);
List<BigDecimal> balances = database.query("SELECT balance FROM account").fetchList(BigDecimal.class);
```

[`Record`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Record.html) types are also supported:

```java
public record Employee(String name, @DatabaseColumn("email") String emailAddress) {}

Optional<Employee> employee = database.query("""
  SELECT *
  FROM employee
  WHERE email=:email
  """)
  .bind("email", "name@example.com")
  .fetchObject(Employee.class);
```

By default, Pyranid will invoke the canonical constructor for [`Record`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Record.html) types.

### Streaming Results

If you'd like to process large resultsets without loading everything into memory, use [`Query::fetchStream(Class<T>, Function<? super Stream<T>, ? extends R>)`](https://javadoc.pyranid.com/com/pyranid/Query.html#fetchStream(java.lang.Class,java.util.function.Function)). The [`Stream<T>`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/stream/Stream.html) passed to your callback is backed by the underlying [`ResultSet`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/ResultSet.html), and Pyranid closes JDBC resources automatically when the callback returns (or throws).

```java
List<Employee> employees = database.query("""
  SELECT *
  FROM employee
  WHERE department_id=:departmentId
  """)
  .bind("departmentId", 42)
  .fetchStream(Employee.class, stream ->
    stream.filter(employee -> employee.departmentId() == 42)
      .toList());
```

The stream must be consumed within the scope of the transaction or connection that created it. Do not let the stream escape from the callback.

When fetching or mapping a row fails, or closing the cursor after the last row fails, Pyranid closes the stream and throws that failure. A callback that catches the failure and stops iterating may return normally. The iterator’s next attempt to advance the cursor throws `IllegalStateException` with the failure as its cause.

If you close the stream before the iterator reports the end, `hasNext()` may already have buffered a row. After close, `hasNext()` can still return `true` and `next()` can deliver that row. A callback that stops there can return normally and its transaction can commit. The first attempt to advance the cursor after close throws `IllegalStateException` ("Stream is closed"), even if the iterator already delivered the last row. After either `IllegalStateException`, the iterator reports no more rows. If the callback catches that exception and returns normally, `fetchStream` throws `IllegalStateException` with the original failure, if any, as its cause. An enclosing transaction rolls back if the exception escapes its callback. Once `hasNext()` has returned `false`, it keeps returning `false`.

PostgreSQL and MariaDB streams default to a JDBC fetch size of 256, both inside and outside Pyranid transactions. PostgreSQL temporarily disables autocommit for a standalone stream when the borrowed connection has autocommit enabled. In 4.10.0 that private transaction commits after the callback and stream cleanup succeed. A callback failure rolls it back even after the last row was read. A stream inside an existing transaction uses its owner’s connection and completion rules. MariaDB uses forward-only/read-only statements and a positive fetch size instead of MySQL's streaming sentinel. Positive query/database settings take precedence, and a positive customizer value is retained. An explicit per-query [`fetchSize(0)`](https://javadoc.pyranid.com/com/pyranid/Query.html#fetchSize(java.lang.Integer)) requests the driver's default behavior, which can buffer the entire result.

A standalone PostgreSQL stream holds its connection and locks through the end of the callback, even after the last row or an explicit `stream.close()`. In 4.9, consuming the last row could commit `UPDATE … RETURNING` before the callback finished. A follow-up query in the callback now needs a second pooled connection. If that query waits for a row locked by the stream, the callback can block indefinitely with PostgreSQL’s default `lock_timeout=0`. Time spent idle in the callback also counts toward `idle_in_transaction_session_timeout`. To run both statements on the same connection, put the stream and follow-up inside `database.transaction(...)`. Otherwise, run the follow-up after `fetchStream` returns.

MySQL streams use Connector/J's row-streaming sentinel unless a positive fetch size, `useCursorFetch=true`, and a recognized server-prepared statement enable cursor fetching. A positive hint alone cannot enable a MySQL cursor, so Pyranid keeps row streaming instead of silently buffering; opaque wrappers also keep row streaming when the required driver evidence is unavailable. Supported connection/statement wrappers are unwrapped without inspecting JDBC URLs. For cursor-eligible queries, enable `useCursorFetch=true` on the JDBC connection and use a positive [`Query::fetchSize(...)`](https://javadoc.pyranid.com/com/pyranid/Query.html#fetchSize(java.lang.Integer)) or database default to choose a chunk size. Explicit per-query [`fetchSize(0)`](https://javadoc.pyranid.com/com/pyranid/Query.html#fetchSize(java.lang.Integer)) remains a deliberate request for driver-default behavior. A database-wide zero still receives the dialect streaming default.

Keep stream consumption inside the callback, including when stopping early. Close a MySQL/MariaDB stream before another statement uses the same connection: some drivers drain unread rows when closing, so an early return can still take time. Streaming bounds client-side driver buffering; collecting every row into a list still retains every mapped object, and the database may materialize work on the server. Dialect setup runs after the customizer; with no per-query fetch-size setting, a customizer's zero can receive the dialect default. Use an explicit [`fetchSize(0)`](https://javadoc.pyranid.com/com/pyranid/Query.html#fetchSize(java.lang.Integer)) when zero is intentional.

```java
List<Employee> employees = database.query("""
  SELECT *
  FROM employee
  ORDER BY employee_id
  """)
  .fetchSize(1_000)
  .fetchStream(Employee.class, stream ->
    stream.limit(10_000).toList());
```

### Raw JDBC Connection Access

If you need a JDBC escape hatch for driver-specific features, stored procedures, [`CallableStatement`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/CallableStatement.html), or other operations that do not fit Pyranid's query API, use [`Database::useRawConnection(...)`](https://javadoc.pyranid.com/com/pyranid/Database.html#useRawConnection(com.pyranid.RawConnectionOperation)).

```java
Optional<Integer> result = database.useRawConnection(connection -> {
  try (CallableStatement statement = connection.prepareCall("{ ? = call calculate_bonus(?) }")) {
    statement.registerOutParameter(1, Types.INTEGER);
    statement.setLong(2, employeeId);
    statement.execute();
    return Optional.of(statement.getInt(1));
  }
});
```

[`Database::useRawConnection(...)`](https://javadoc.pyranid.com/com/pyranid/Database.html#useRawConnection(com.pyranid.RawConnectionOperation)) automatically participates in an active Pyranid transaction. Outside a transaction, Pyranid borrows a connection for the raw connection callback and closes it when the callback returns.

```java
database.transaction(() -> {
  database.useRawConnection(connection -> {
    try (PreparedStatement statement = connection.prepareStatement("INSERT INTO audit_log VALUES (?)")) {
      statement.setString(1, "bonus calculated");
      statement.executeUpdate();
    }

    return Optional.empty();
  });
});
```

Both [`useRawConnection(callback)`](https://javadoc.pyranid.com/com/pyranid/Database.html#useRawConnection(com.pyranid.RawConnectionOperation)) and [`useRawConnection(Connection.class, callback)`](https://javadoc.pyranid.com/com/pyranid/Database.html#useRawConnection(java.lang.Class,com.pyranid.RawConnectionOperation)) give the callback a guarded JDBC connection. Pyranid owns the connection and its transaction settings. Use Pyranid’s transaction and savepoint APIs to commit, roll back, or create a savepoint. Close statements and result sets that you create before returning.

The guard follows JDBC references, including [`Statement.getConnection()`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Statement.html#getConnection()), [`DatabaseMetaData.getConnection()`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/DatabaseMetaData.html#getConnection()), [`ResultSet.getStatement()`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/ResultSet.html#getStatement()), metadata returned by statements and result sets, and result sets obtained from SQL arrays or cursor columns. Use these objects within the callback. Use an explicit driver-specific connection request for vendor methods and JDBC custom type maps. This also applies to [`SQLData`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/SQLData.html) readers and writers, which receive driver-created objects.

Use the connection and the JDBC objects obtained from it only on the thread that runs the callback. Calls from other threads throw [`IllegalStateException`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/IllegalStateException.html). The JDBC objects that mappers, binders, customizers and metadata readers receive follow the same rule, except that another thread may cancel a statement captured in [`Query.customize(...)`](https://javadoc.pyranid.com/com/pyranid/Query.html#customize(com.pyranid.PreparedStatementCustomizer)) until Pyranid starts closing the statement. To process a value on another thread, read it in the callback and pass the data.

One call may come from another thread: a watchdog may call [`Statement.cancel()`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Statement.html#cancel()) on a statement the callback created, until the callback calls that statement's [`close()`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Statement.html#close()) or returns. Statements a metadata reader creates through [`getConnection()`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/DatabaseMetaData.html#getConnection()) follow the same rule. After either event, [`cancel()`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Statement.html#cancel()) throws [`SQLException`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/SQLException.html) with the message "Statement is closed" and no SQLState. The call never reaches the driver. A statement the driver closes by itself, for example after [`closeOnCompletion()`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Statement.html#closeOnCompletion()), stays cancellable until then, and such a cancel still reaches the driver, so call its [`close()`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Statement.html#close()) first. While a cancel is in progress, the callback's [`close()`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Statement.html#close()) of any of its statements, and its return, wait for the driver to finish it, however long that takes.

What a cancel stops is up to the driver. SQLite's driver interrupts whatever the connection is running, and the interrupt stays pending while any statement on the connection is active, such as one the callback left open or a Pyranid stream open in the same transaction. MySQL and MariaDB drivers can send `KILL QUERY`, which stops whatever the session is running when it arrives.

A type map on the connection, such as one your data source registers, matters only if it maps a type name to a [`SQLData`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/SQLData.html) class or an Oracle factory. Pyranid then refuses the values the driver might convert with it, judged from JDBC metadata: structured, distinct, `REF` and `JAVA_OBJECT` columns, whatever their type name; columns whose SQL type name matches a map key; array, [`SQLXML`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/SQLXML.html), `OTHER` and vendor-typed columns whose type name the driver cannot report, such as Oracle collection and `XMLTYPE` columns in implicit results; and elements of SQL arrays whose element type is one of these or cannot be determined. Type names are compared without schema, quotes or case, whatever JDBC type the driver reports, so a key `app.point` also refuses PostgreSQL's built-in `point` columns.

Built-in mapping checks every column of a result before it maps any, so leave such columns out of queries you map. It checks an array's elements when it reads the array. An array it returns as a [`java.sql.Array`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Array.html), for example in an [`Object`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Object.html) result, would read its elements without the type map, so Pyranid refuses it if the map could convert its elements, if their type cannot be determined, or if they are arrays too. Map nested arrays to a nested Java array such as [`Object[][]`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Object.html) instead. Row mappers and custom result set mappers receive a guarded cursor that refuses the same [`getObject(...)`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/ResultSet.html#getObject(int)) and [`getArray(...)`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/ResultSet.html#getArray(int)) reads. The exception, or for built-in mapping and row mappers its cause, names a refused column, for example `column 2 (PT: STRUCT APP.PT)`, or a refused array's element type.

While such a map is set, guarded callbacks also refuse every overload of [`Struct.getAttributes(...)`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Struct.html#getAttributes()) and [`Ref.getObject(...)`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Ref.html#getObject()), and a procedure's [`getObject(...)`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/CallableStatement.html#getObject(int)) and [`getArray(...)`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/CallableStatement.html#getArray(int)), including for REF CURSOR and scalar OUT parameters. Typed getters such as [`getBigDecimal(...)`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/CallableStatement.html#getBigDecimal(int)), [`getString(...)`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/CallableStatement.html#getString(int)) and [`getSQLXML(...)`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/CallableStatement.html#getSQLXML(int)) still work. [`getObject(int, Class)`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/ResultSet.html#getObject(int,java.lang.Class)) is a `getObject` overload, so it is refused wherever [`getObject(int)`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/ResultSet.html#getObject(int)) is. Read the refused values through a typed raw connection, for example [`useRawConnection(OracleConnection.class, callback)`](https://javadoc.pyranid.com/com/pyranid/Database.html#useRawConnection(java.lang.Class,com.pyranid.RawConnectionOperation)). Other values, such as LOBs, vendor date-time types and SQL arrays of built-in types whose type name the driver reports, read as usual. [Raw JDBC API](https://javadoc.pyranid.com/com/pyranid/Database.html#useRawConnection(java.lang.Class,com.pyranid.RawConnectionOperation))

When a driver feature requires its concrete connection type, use [`Database::useRawConnection(Class<C>, RawConnectionOperation<? super C, ? extends T>)`](https://javadoc.pyranid.com/com/pyranid/Database.html#useRawConnection(java.lang.Class,com.pyranid.RawConnectionOperation)). For example, DuckDB's [Appender API](https://duckdb.org/docs/current/clients/java/data_import#appender) is available without a Pyranid-specific wrapper:

```java
database.useRawConnection(DuckDBConnection.class, connection -> {
  try (DuckDBAppender appender =
         connection.createAppender(DuckDBConnection.DEFAULT_SCHEMA, "employee")) {
    appender.beginRow()
      .append(1L)
      .append("Ada")
      .endRow();
    appender.flush();
  }

  return Optional.empty();
});
```

Requesting a driver-specific connection type such as `DuckDBConnection.class` gives the callback an unguarded handle. Inside a transaction, Pyranid supplies its connection. Each driver extension has its own transaction rules. The callback must not close, commit, roll back, retain, or change connection-wide state on the supplied connection. Close every derived Appender, statement, result set, Arrow reader, native result, or other driver resource before returning. Pyranid does not confine this handle to the callback's thread, and it does not wait for other threads that use it. Stop them before the callback returns, including a watchdog that may call [`cancel()`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Statement.html#cancel()): a late cancel can interrupt later work on the same connection. The driver-specific types must be on the application's compile classpath.

For PostgreSQL driver APIs such as `COPY`, request `org.postgresql.jdbc.PgConnection.class`. The typed overload requires a subtype of `java.sql.Connection`, which rules out `org.postgresql.PGConnection.class`. HikariCP can unwrap its pooled connection to `PgConnection` for this callback.

```java
// employeesCsv is a Reader containing CSV rows for the two columns.
long copied = database.useRawConnection(org.postgresql.jdbc.PgConnection.class, connection ->
  Optional.of(connection.getCopyAPI().copyIn(
    "COPY employee (id, name) FROM STDIN WITH (FORMAT csv)", employeesCsv))
).orElseThrow();
```

DuckDB JDBC starts a native transaction lazily when its first ordinary JDBC statement executes; creating an [Appender](https://duckdb.org/docs/current/clients/java/data_import#appender) does not trigger that step. If an [Appender](https://duckdb.org/docs/current/clients/java/data_import#appender) is the first operation inside [`Database::transaction(...)`](https://javadoc.pyranid.com/com/pyranid/Database.html#transaction(com.pyranid.TransactionalOperation)), first execute an ordinary Pyranid query (a `SELECT 1` is sufficient) so flushed Appender rows participate in commit or rollback. Without that primer, the driver can autocommit the append even though Pyranid supplied the transaction's connection.

## Statements

```java
// General-purpose DML statement execution (INSERTs, UPDATEs, DELETEs, functions...)
long updateCount = database.query("UPDATE car SET color=:color")
  .bind("color", Color.RED)
  .execute();

// Return single or multiple objects via database-native DML-returning syntax.
// PostgreSQL, SQLite, and DuckDB use RETURNING for DML. MariaDB supports INSERT ... RETURNING.
// SQL Server uses OUTPUT.
// Oracle users should prefer JDBC-generated keys with explicit key column names.
// DuckDB users must use RETURNING: its JDBC driver has no generated-key support, and
// executeReturningGeneratedKey(...) fails fast with a clear DatabaseException.
Optional<BigInteger> insertedCarId = database.query("""
  INSERT INTO car (id, color)
  VALUES (nextval('car_seq'), :color)
  RETURNING id
  """)
  .bind("color", Color.GREEN)
  .executeForObject(BigInteger.class);

List<Car> repaintedCars = database.query("""
  UPDATE car
  SET color=:newColor
  WHERE color=:oldColor
  RETURNING *
  """)
  .bind("newColor", Color.GREEN)
  .bind("oldColor", Color.BLUE)
  .executeForList(Car.class);

// For identity/auto-increment columns, use JDBC-generated keys.
// Oracle requires explicit generated-key column names.
Optional<BigInteger> generatedCarId = database.query("""
  INSERT INTO car (color)
  VALUES (:color)
  """)
  .bind("color", Color.GREEN)
  .executeReturningGeneratedKey(BigInteger.class);

// Some drivers require the generated-key column names to be specified.
Optional<BigInteger> generatedCarIdByColumn = database.query("""
  INSERT INTO car (color)
  VALUES (:color)
  """)
  .bind("color", Color.BLUE)
  .executeReturningGeneratedKey(BigInteger.class, "id");

// Batch operations can be more efficient than execution of discrete statements.
// Useful for inserting a lot of data at once
List<Map<String, Object>> parameterGroups = List.of(
  Map.of("id", 123, "color", Color.BLUE),
  Map.of("id", 456, "color", Color.RED)
);

// Insert both cars
List<Long> updateCounts = database.query("INSERT INTO car VALUES (:id, :color)")
  .executeBatch(parameterGroups);
```

MariaDB Connector/J returns only the first generated ID for a multi-row `INSERT` by default, including through the plural generated-key method or explicit key column names. To retrieve every inserted ID, use `INSERT ... RETURNING` with [`executeForList(...)`](https://javadoc.pyranid.com/com/pyranid/Query.html#executeForList(java.lang.Class)); see the [MariaDB recipe](https://www.pyranid.com/docs/database-specific-recipes#use-returning-on-maria-db). A single generated-key row does not establish that only one row was inserted. This differs from [`executeBatch(...)`](https://javadoc.pyranid.com/com/pyranid/Query.html#executeBatch(java.util.List)), which returns update counts.

SQL Server tables with enabled triggers need `OUTPUT ... INTO`. Keep the output table declaration, DML and final `SELECT` in one batch mapped with [`executeForList(...)`](https://javadoc.pyranid.com/com/pyranid/Query.html#executeForList(java.lang.Class)), using `SET NOCOUNT ON` so update counts do not precede the result set. A transaction keeps statements on one connection but does not extend a prepared batch's temp-table scope; see the [SQL Server recipe](https://www.pyranid.com/docs/database-specific-recipes#use-output-into-for-trigger-tables). For transaction-level SNAPSHOT isolation, configure a dedicated Microsoft JDBC 13.6+ source before it creates connections and use Pyranid `DEFAULT` isolation; a separate prepared `SET` query does not configure later batches reliably. See [isolation configuration](https://www.pyranid.com/docs/database-specific-recipes#configure-transaction-isolation-before-the-work).

MySQL `INSERT ... ON DUPLICATE KEY UPDATE` is not a reliable generated-key operation. Connector/J can synthesize extra keys from the affected-row count, even with `id = LAST_INSERT_ID(id)`; singular generated-key methods can throw after the update has succeeded, and plural methods can return an unrelated row's ID. For a single-row upserted ID, use [`execute()`](https://javadoc.pyranid.com/com/pyranid/Query.html#execute()) with that assignment, then immediately query `SELECT LAST_INSERT_ID()` inside the same [`Database.transaction(...)`](https://javadoc.pyranid.com/com/pyranid/Database.html#transaction(com.pyranid.TransactionalOperation)) so both statements use the same connection. Do not interleave another operation that changes the session's last-insert ID. See the [MySQL recipe](https://www.pyranid.com/docs/database-specific-recipes#retrieve-the-id-from-a-my-sql-upsert) for a complete example.

Each parameter group must provide a complete set of values after merging with any values bound on the query, and all groups must expand to the same number of JDBC parameters (e.g., IN-list sizes must match).

Use [`Query::batchChunkSize(Integer)`](https://javadoc.pyranid.com/com/pyranid/Query.html#batchChunkSize(java.lang.Integer)) to bound how many parameter groups Pyranid sends in each JDBC batch execution:

```java
List<Long> updateCounts = database.query("INSERT INTO car VALUES (:id, :color)")
  .batchChunkSize(500)
  .executeBatch(parameterGroups);
```

With [`Query::executeBatch(...)`](https://javadoc.pyranid.com/com/pyranid/Query.html#executeBatch(java.util.List)), the driver receives all parameter groups in one batch by default. Set [`batchChunkSize(...)`](https://javadoc.pyranid.com/com/pyranid/Query.html#batchChunkSize(java.lang.Integer)) to send smaller JDBC batches. Using this setting with a non-batch terminal operation throws [`IllegalStateException`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/IllegalStateException.html). For all-or-nothing behavior when a later chunk fails, wrap chunked batches in [`Database::transaction(...)`](https://javadoc.pyranid.com/com/pyranid/Database.html#transaction(com.pyranid.TransactionalOperation)); outside an explicit transaction, earlier chunks may already be committed depending on autocommit and driver behavior.

For large imports, 4.10.0 adds [`executeBatchIncrementally(Iterable, Consumer)`](<https://javadoc.pyranid.com/com/pyranid/Query.html#executeBatchIncrementally(java.lang.Iterable,java.util.function.Consumer)>). It reads and validates one chunk, executes it, then calls the consumer with that chunk’s immutable JDBC update counts before reading the next chunk. The default size is 500. Each chunk has its own statement, logging and resource cleanup. A producer, validation, execution or callback failure stops the import.

```java
// Reads rows lazily from a file. carParameters(String) returns a Map<String, Object>.
database.transaction(() -> {
  try (Stream<String> lines = Files.lines(carsCsv)) {
    database.query("INSERT INTO car (id, color) VALUES (:id, :color)")
      .batchChunkSize(250)
      .executeBatchIncrementally(lines.map(line -> carParameters(line))::iterator,
        counts -> progress.addAndGet(counts.size()));
  }
});
```

Here `progress` counts executed input groups. Commit happens when the enclosing transaction completes. For a retried transaction, open the input inside the attempt, as above. An `Iterable` that hands back the same iterator again resumes where the failed attempt stopped, so the retry skips the groups that attempt read. Retries can repeat the chunk callbacks. Publish external progress that represents committed work only after confirming the final commit.

With autocommit on, earlier chunks and part of the chunk that failed can already be committed. The consumer receives no counts for a chunk whose execution throws. Connector/J and the Microsoft SQL Server driver can commit rows after the failing row. With pgjdbc’s default settings, a 500-row insert that failed on row 300 committed its first 255 rows in a driver sub-batch. That boundary depends on the statement and driver settings. To resume, reconcile stable input keys with the database, or make writes idempotent and replay from the last confirmed checkpoint. A successful-chunk count alone cannot tell you which rows to skip.

Pyranid copies each input map as it reads it. Its values remain shared until the chunk executes. If the producer mutates the same `byte[]` or `Timestamp` for every row, all rows in the chunk can receive the last value. Copy mutable values for each row. A standalone incremental batch does not check the thread’s interrupt flag between chunks. For cooperative cancellation, check `Thread.currentThread().isInterrupted()` in the producer or chunk consumer and throw to stop. Autocommitted work stays committed.

For SQL ARRAY parameters, Pyranid releases resources from completed chunks when the JDBC driver supports clearing batch and parameter bindings. A driver that does not support parameter reset may retain arrays until the batch finishes or its statement closes. Other reset failures stop the batch, as do connection failures, rollback, or cancellation reported alongside an unsupported reset.

Pyranid will automatically determine if your JDBC driver supports "large" updates and batch operations
and uses them if available.

## Transactions

### Design goals

* Closure-based API: roll back if an exception escapes; a normal return attempts completion subject to rollback-only state and pre-commit validation
* Data access APIs (e.g. [`Database::query`](https://javadoc.pyranid.com/com/pyranid/Database.html#query(java.lang.String))) automatically participate in transactions
* No [`Connection`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Connection.html) is fetched from the [`DataSource`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/javax/sql/DataSource.html) until the first data access operation occurs
* Must be able to share a transaction across multiple threads

### Basics

Outside a Pyranid transaction, ordinary statements borrow a connection and use the pool or JDBC driver's autocommit setting. Configure the data source to return autocommit connections if standalone writes should commit immediately. PostgreSQL cursor streaming has its own transaction rules, described under [Streaming Results](#streaming-results).

```java
// Any code that runs inside of the closure operates within the context of a transaction.
// Pyranid will set autocommit=false for the duration of the transaction if necessary
database.transaction(() -> {
  // Apply arithmetic to the current database values instead of replacing earlier reads.
  long debited = database.query("UPDATE account SET balance=balance - :amount WHERE id=:id")
    .bind("amount", amount)
    .bind("id", 1)
    .execute();
  long credited = database.query("UPDATE account SET balance=balance + :amount WHERE id=:id")
    .bind("amount", amount)
    .bind("id", 2)
    .execute();

  if (debited != 1 || credited != 1)
    throw new IllegalStateException("Both accounts must exist");
});

// For convenience, transactional operations may return values
Optional<BigDecimal> newBalance = database.transaction(() -> {
  // Make some changes
  long debited = database.query("UPDATE account SET balance=balance - 10 WHERE id=1")
    .execute();
  long credited = database.query("UPDATE account SET balance=balance + 10 WHERE id=2")
    .execute();

  if (debited != 1 || credited != 1)
    throw new IllegalStateException("Both accounts must exist");

  // Return the new value
  return database.query("SELECT balance FROM account WHERE id=:id")
    .bind("id", 2)
    .fetchObject(BigDecimal.class);
});
```

Arithmetic updates avoid overwriting balances read earlier, and the row-count checks make a missing account fail the transaction. Business rules such as positive amounts, sufficient funds, or relationships across rows need their own constraints or conditional SQL; some workflows require explicit locking or Serializable isolation with retries.

In 4.10.0, Pyranid observes implicit SQLite rollbacks through Xerial’s native listener. If an earlier listener throws, Xerial can stop delivering the notification even though a constraint such as `ON CONFLICT ROLLBACK` has ended the transaction. After a failed operation or exposure to unguarded JDBC, Pyranid also checks the engine before admitting further managed work or commit. If the engine has returned to autocommit, further managed work is refused, reads included. After an inconclusive check, the same refusal applies until a successful rollback to an existing savepoint. A proven rollback reports `ROLLED_BACK`. A successful completion rollback after an inconclusive check also reports `ROLLED_BACK`, since SQLite accepts `ROLLBACK` only inside a transaction, provided Pyranid's rollback listener is installed, the transaction used no unguarded JDBC handle, and no guarded `Statement.executeUpdate` of SQL text failed with anything but a `SQLException`, as described below. Otherwise a `COMMIT` and `BEGIN` that Pyranid could not see may have run, so the outcome stays `IN_DOUBT`. Loss of the transaction without a rollback notification reports `IN_DOUBT` and blocks automatic retry, unless Pyranid's listener saw no commit either and could not have missed one, as described below for `explicit_readonly`.

The same listener sees commits. A commit before Pyranid's own ends the managed transaction and makes its work so far durable. That covers a `COMMIT` sent as SQL text through Pyranid or a raw connection, and Xerial's `commit()` or `setAutoCommit(true)` on an unguarded handle. Pyranid then refuses further managed work, reads included, and its own commit, without checking the engine, with the message "SQLite committed the transaction before completion". Every such refusal is the same exception, and if the transaction fails another way, that exception is suppressed onto the failure. At completion Pyranid rolls back whatever transaction is still open, which discards the work done after that commit, and reports `IN_DOUBT`, so [`transactionWithRetry`](https://javadoc.pyranid.com/com/pyranid/Database.html#transactionWithRetry(com.pyranid.RetryPolicy,com.pyranid.TransactionalOperation)) does not replay the attempt. SQLite reports only commits that wrote something, including to `TEMP` tables, so committing work that only read does not count. Without the listener, for example behind a connection wrapper that does not unwrap to Xerial's connection, Pyranid cannot see such a commit. A transaction whose callback received an unguarded JDBC handle then reports `IN_DOUBT` even after a successful rollback. Pyranid does not parse SQL, so without the listener a `COMMIT` and `BEGIN` sent as SQL text, through Pyranid or its guarded handle, go unseen, and a later failure reports `ROLLED_BACK`, as on other databases.

Xerial can also commit on its own. With `jdbc.explicit_readonly` enabled and the default `DEFERRED` `transaction_mode`, Xerial can commit a transaction's earlier writes partway through it, to begin again for writing, even inside a single `executeUpdate` of an `INSERT`. The listener sees such a commit, so Pyranid reports it as above. At the transaction's first statement, Xerial commits the still empty transaction and sends `BEGIN IMMEDIATE`, which another writer's lock can fail. SQLite calls the listener for every commit of a write and every rollback, so if it saw neither, nothing was written, provided it could not have missed a commit. A listener that Xerial calls before Pyranid's and that throws hides a commit from it, even if it then removes itself. So Pyranid's listener must have been the only commit listener on the connection when the transaction began and must still be at completion, the transaction must have used no unguarded JDBC handle, and no guarded `Statement.executeUpdate` of SQL text may have failed with anything but a `SQLException`. Pyranid then reports `ROLLED_BACK`, with the driver's transient `SQLITE_BUSY` as the failure, so [`transactionWithRetry`](https://javadoc.pyranid.com/com/pyranid/Database.html#transactionWithRetry(com.pyranid.RetryPolicy,com.pyranid.TransactionalOperation)) can replay the attempt. Otherwise the outcome is `IN_DOUBT`. Pyranid reads Xerial's listeners by reflection, which on the module path needs `--add-opens org.xerial.sqlitejdbc/org.sqlite.core=com.pyranid`; without it, the outcome is `IN_DOUBT`. Once a statement has run in the transaction, Xerial refuses that upgrade, failing the transaction's statements with "cannot upgrade to write transaction", and refuses to change the read-only setting. It counts a statement that ran while autocommit was on, such as HikariCP's validation query, so Pyranid forgets one when it begins a transaction on a connection acquired with autocommit enabled. Behind a wrapper that hides Xerial's connection it cannot, and the failure comes in a plain `executeUpdate` of an `INSERT` only after the row is written, so let such a failure escape. On a pool with autocommit disabled, HikariCP validates inside the transaction that Xerial keeps open, which under `DEFERRED` also takes the write lock until a transaction ends, and until then a read-only transaction fails to begin, in begin-failure phase `SET_READ_ONLY`. In a read-only transaction, Xerial turns on SQLite's `query_only` at the first statement and turns it off only when it upgrades a `DEFERRED` transaction. Left on, it would fail every later write on the connection until such an upgrade and, under `IMMEDIATE` or `EXCLUSIVE`, the `BEGIN` that Xerial sends after each commit or rollback, so Pyranid turns it off before completing a read-only transaction, whether the transaction or the pool made the connection read-only. Before returning the connection, Pyranid restores the `query_only` setting it had on checkout. On a pool with autocommit disabled, if Pyranid cannot read Xerial’s native statement and application objects occupy both `temp.pragma_query_only` and `main.pragma_query_only`, a read-only transaction fails at begin because it cannot determine that setting. To keep a connection from writing, open it read-only with `SQLiteConfig.setReadOnly`. Use a pool with autocommit enabled, and set `transaction_mode` to `IMMEDIATE`, when you enable `explicit_readonly`.

Xerial's `commit()` and `rollback()` begin the next transaction as soon as `COMMIT` or `ROLLBACK` succeeds. Under `IMMEDIATE` or `EXCLUSIVE`, that `BEGIN` takes a lock, so another writer can make it fail after SQLite has committed or rolled back. The listener shows what happened. If it saw the commit and no rollback, SQLite has no transaction open, and the failure is Xerial's own `SQLITE_BUSY`, `SQLITE_LOCKED`, `SQLITE_READONLY` or `SQLITE_INTERRUPT`, the commit applied, and Pyranid reports `COMMITTED`. A `BEGIN` that fails partway, for example on an attached database's lock after it locked the main database, rolls back what it began, so the listener also sees a rollback, and the outcome stays `IN_DOUBT`. If the listener saw a rollback during `rollback()`, the rollback applied, and Pyranid reports `ROLLED_BACK`. Either way Pyranid then resets the connection, as described below. SQLite calls the commit hook only once it holds the commit's lock, so a `COMMIT` that fails without the listener seeing a commit or rollback, and leaves the transaction open, applied nothing: for example, one that another connection's read blocks in rollback-journal mode, or one that a deferred foreign key violation fails. If the listener also could not have missed an earlier commit, under the conditions given above for `explicit_readonly`, nothing committed: the completion rollback discards the transaction, Pyranid reports `ROLLED_BACK`, and [`transactionWithRetry`](https://javadoc.pyranid.com/com/pyranid/Database.html#transactionWithRetry(com.pyranid.RetryPolicy,com.pyranid.TransactionalOperation)) can replay the attempt if its policy accepts the failure. Otherwise a failed commit reports `IN_DOUBT`, as it does without the listener, behind a wrapper that replaces Xerial's exceptions, and on other databases.

A commit listener that throws before Pyranid's hides the commit from it. Pyranid's checks then find the engine in autocommit, unless a new transaction began first. Only `Statement.executeUpdate` and `executeLargeUpdate` run every statement in their SQL text, so only they can begin one in the same call. When such a call on the guarded handle fails with anything but a `SQLException`, as it does when a commit listener throws an unchecked exception and the rest of the text runs without error, Pyranid reports a later successful rollback as `IN_DOUBT`. The listener's failure can also arrive as a `SQLException`: when the listener throws one itself, as Kotlin code can without declaring it, or when a later statement in the same text fails or calls a Java function, which replaces the listener's exception with SQLite's report. Pyranid cannot tell either from SQLite's own report on the text, so the commit goes unseen. Pyranid sees neither the calls nor the failures on an unguarded handle. A handle that runs such text, or catches the failure and begins a new transaction, can leave a commit unseen. So do not register commit listeners that throw.

Lock contention or a pending interrupt can keep that check from running. In rollback-journal mode, for example, a connection that has not yet loaded the schema cannot check while another connection holds an exclusive lock, as it does while committing. Pyranid then refuses each step that needs the check, before that step runs, and tries the check again at the next step. The refusal’s cause is the driver’s `SQLITE_BUSY`, `SQLITE_LOCKED` or `SQLITE_INTERRUPT` failure, so [`isTransient()`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html#isTransient()) still reports lock contention. A pending interrupt clears once every statement on the connection has been closed, for example after an enclosing stream closes.

A refusal undoes nothing. It can arrive after a statement has already run: before the next row of an `INSERT … RETURNING`, before its generated keys are fetched, or before a later batch chunk. That statement’s changes remain, so do not re-issue it in the same transaction. Let the transaction roll back, or roll back to a savepoint. Either rollback settles the check, because SQLite accepts `ROLLBACK` and `ROLLBACK TO` only inside a transaction. So Pyranid rolls back without checking first, which would wait out a lock a second time. Inside an unguarded JDBC callback, each managed step after a savepoint rollback still checks first, so a lock or interrupt that still blocks the check still refuses it. If a rollback fails in a way that can mean the transaction was gone, Pyranid then checks, to report whether SQLite had already ended it. Unless a commit ended the transaction first or could have gone unseen, as described above, a successful completion rollback reports `ROLLED_BACK`, and [`transactionWithRetry`](https://javadoc.pyranid.com/com/pyranid/Database.html#transactionWithRetry(com.pyranid.RetryPolicy,com.pyranid.TransactionalOperation)) can replay the attempt if its policy accepts the failure. A shared-cache lock, or an interrupt still pending under an open stream or statement, can make these rollbacks fail too. Such a failed savepoint rollback marks the transaction rollback-only, even if a later rollback to that savepoint succeeds. A failed completion rollback reports `IN_DOUBT`.

Both [`useRawConnection(callback)`](https://javadoc.pyranid.com/com/pyranid/Database.html#useRawConnection(com.pyranid.RawConnectionOperation)) and [`useRawConnection(Connection.class, callback)`](https://javadoc.pyranid.com/com/pyranid/Database.html#useRawConnection(java.lang.Class,com.pyranid.RawConnectionOperation)) check subsequent statement executions inside the SQLite callback. The same check applies to a connection reached through a statement customizer, binder, row mapper, or a nested JDBC object. A refusal there is Pyranid’s unchecked [`DatabaseException`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html), thrown from statement preparation, execution and result-set navigation, reads included. A JDBC loop that catches only [`SQLException`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/SQLException.html) does not see it. Let it escape: if the attempt then reports `ROLLED_BACK` and the retry policy accepts the failure, [`transactionWithRetry`](https://javadoc.pyranid.com/com/pyranid/Database.html#transactionWithRetry(com.pyranid.RetryPolicy,com.pyranid.TransactionalOperation)) can replay it. With the listener, a `COMMIT` sent as SQL text through the guarded handle ends the managed transaction too, and the handle refuses its next statement. Requesting Xerial’s `SQLiteConnection.class` explicitly gives the callback an unguarded handle. If a statement on that handle may have ended the transaction, let the failure escape immediately. A second write sent directly through the same handle can autocommit before Pyranid regains control.

An ordinary duplicate-key error leaves the transaction usable when Xerial confirms it is still active. HikariCP’s standard wrapper exposes the native connection. If a wrapper hides it, Pyranid restricts further managed work after a recorded JDBC failure. For recoverable writes, use [`withSavepoint(...)`](https://javadoc.pyranid.com/com/pyranid/Transaction.html#withSavepoint(com.pyranid.TransactionalOperation)) and catch the error outside the savepoint callback. A successful rollback to that savepoint establishes continuity.

Xerial keeps a transaction open whenever its JDBC autocommit setting is false. After SQLite ends a transaction on its own, or a `BEGIN IMMEDIATE` or `BEGIN EXCLUSIVE` that Xerial sends fails on a lock, the setting stays false with no transaction open. Xerial ignores JDBC `abort()`. HikariCP sends a rollback when it takes back a connection on which a statement such as a query has run since the last commit or rollback, and SQLite rejects that rollback. So in 4.9 such a connection could go back to the pool unchanged, and the next transaction on it never began, so each of its statements committed on its own. Pyranid now rolls back whatever is still open on a connection it would otherwise discard and, while the setting is false, begins an empty `DEFERRED` transaction. If the connection had autocommit enabled when Pyranid acquired it, restoring autocommit commits that transaction. Otherwise Pyranid sets autocommit to false again through the pool's connection. That restores the setting if an unguarded handle turned it on, and lets a pool that tracks such changes, as HikariCP does, restore its own setting when it takes the connection back. It sends the rollback and the `BEGIN` the way Xerial's own `rollback()` does, so they wait for no lock and leave Xerial ready for the next transaction, including its `explicit_readonly` checks. Behind a wrapper that hides Xerial's connection, it sends them through JDBC, and when the rollback fails, it asks SQLite whether a transaction is still open, since the wrapper may have replaced SQLite's error. Pyranid closes Xerial's connection beneath a pool wrapper that exposes it, as HikariCP's does, if that rollback fails for any reason but SQLite having no transaction open, if Pyranid cannot remove its rollback listener, or if restoring the connection's settings afterwards fails. In shared-cache mode, another connection's exclusive lock or uncommitted schema change in the same cache makes that rollback fail. The pool can hand that closed connection out until it validates it, and a transaction refuses it at begin, in begin-failure phase `INSTALL_SQLITE_ROLLBACK_LISTENER`. If the rollback fails behind a wrapper that hides Xerial's connection, the pool gets the connection back as it is.

A connection that Pyranid acquires with autocommit already disabled must hold a transaction, so Pyranid checks before it begins. If SQLite has none, Pyranid refuses to begin with "SQLite has no transaction open on a connection acquired with autocommit disabled". If a lock or interrupt blocks the check, or the check fails another way, Pyranid refuses with "Cannot verify that SQLite has a transaction open on a connection acquired with autocommit disabled", which is transient when a lock blocked it. Either refusal has begin-failure phase `CHECK_SQLITE_TRANSACTION`, reports `ROLLED_BACK`, and resets the connection. Behind a wrapper that hides Xerial's connection and replaces its exceptions, the check cannot show that a transaction is open, so every transaction on a pool with autocommit disabled is refused. A connection is left without a transaction by work outside a Pyranid transaction: a Pyranid statement run outside a transaction that makes SQLite end Xerial's transaction, such as a conflicting `INSERT OR ROLLBACK`; other code that shares the pool and ends the transaction with SQL text, has its own transaction ended by SQLite, or calls `setAutoCommit(false)` when a lock makes Xerial's `BEGIN IMMEDIATE` or `BEGIN EXCLUSIVE` fail; or HikariCP's own rollback when `transaction_mode` is `IMMEDIATE` or `EXCLUSIVE`, since Xerial's rollback then begins the next transaction, which can fail, for example on a lock, or under `explicit_readonly` after a read-only transaction that ran outside Pyranid.

A normal closure return or returned value does not prove commit: an explicit rollback-only flag can cause a
normal rollback, and PostgreSQL/DuckDB pre-commit validation can refuse an aborted or unverified transaction.
Traditional [`transaction(...)`](https://javadoc.pyranid.com/com/pyranid/Database.html#transaction(com.pyranid.TransactionalOperation)) throws on that refusal after attempting rollback. Use [`transactionWithOutcome(...)`](https://javadoc.pyranid.com/com/pyranid/Database.html#transactionWithOutcome(com.pyranid.ReturningTransactionalOperation))
when the owner needs the database result, normally returned callback value and final failure together. It runs
one independent attempt without retries; `COMMITTED` can still accompany a later cleanup/hook failure, and
`IN_DOUBT` requires reconciliation rather than automatic replay. See the
[transaction outcome guide](https://www.pyranid.com/docs/transactions#obtaining-a-transaction-outcome) for an example and the full contract.

### Context

```java
// Gets a handle to the current transaction, if any.
// The handle is useful for creating savepoints, forcing rollback, etc.
Optional<Transaction> transaction = database.currentTransaction();

// Output is "false"
out.println(transaction.isPresent());

database.transaction(() -> {
  // A transaction only exists for the life of the closure
  Optional<Transaction> actualTransaction = database.currentTransaction();

  // Output is "true"
  out.println(actualTransaction.isPresent());
});
```

Transaction handles are scoped to the transaction closure. After the closure completes, mutating or JDBC-touching methods on a captured [`Transaction`](https://javadoc.pyranid.com/com/pyranid/Transaction.html) handle throw [`IllegalStateException`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/IllegalStateException.html).

Admission closes before JDBC commit or rollback begins, including when the closure throws. A late rollback-only change or new [`participate(...)`](https://javadoc.pyranid.com/com/pyranid/Database.html#participate(com.pyranid.Transaction,com.pyranid.TransactionalOperation)) call is rejected during completion; it cannot cancel a commit already in progress. Join all participating work before returning from the owning closure.

### Multi-threaded Transactions

Use the [`Database::participate`](https://javadoc.pyranid.com/com/pyranid/Database.html#participate(com.pyranid.Transaction,com.pyranid.TransactionalOperation)) API to share an existing transaction across threads.

Transactions are scoped to the [`DataSource`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/javax/sql/DataSource.html) instance that created them. A second [`Database`](https://javadoc.pyranid.com/com/pyranid/Database.html) built with the same [`DataSource`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/javax/sql/DataSource.html) instance can participate in the transaction; a [`Database`](https://javadoc.pyranid.com/com/pyranid/Database.html) built with a different [`DataSource`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/javax/sql/DataSource.html) fails fast instead of silently joining the wrong connection.

Transaction context follows the current Java thread. Async frameworks that suspend work and resume it on another thread do not automatically carry the transaction context with them; this includes Kotlin coroutines when a suspension point resumes on a different dispatcher thread. Keep transactional database access on the transaction thread, or capture the current [`Transaction`](https://javadoc.pyranid.com/com/pyranid/Transaction.html) and call [`Database::participate(...)`](https://javadoc.pyranid.com/com/pyranid/Database.html#participate(com.pyranid.Transaction,com.pyranid.TransactionalOperation)) on the thread that performs the database work. All participating work must complete before the owning transaction closure returns.

If a participating thread is interrupted while waiting for another participant to release the transaction connection, Pyranid restores the interrupt flag and throws [`DatabaseException`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html). This makes blocked participants cancellable; the thread currently executing a JDBC call still relies on driver behavior, [`Query::queryTimeout(...)`](https://javadoc.pyranid.com/com/pyranid/Query.html#queryTimeout(java.time.Duration)), or application-managed [`Statement::cancel()`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Statement.html#cancel()).

For failure-derived interruption from a [`participate(...)`](https://javadoc.pyranid.com/com/pyranid/Database.html#participate(com.pyranid.Transaction,com.pyranid.TransactionalOperation)) callback, 4.9 restores the flag only after the borrowed context is removed and no Pyranid transaction remains bound on that thread. A worker with no prior transaction gets restoration; same-thread participation inside the owner does not newly publish the flag while that owner remains bound. Already-pending flags, including actual interrupted lock waits, are preserved. The failure still marks the owner rollback-only. If code handles the failure inside the owner and intends cancellation, rethrow or restore the flag explicitly; Pyranid does not queue restoration for a handled failure.

On Java 21+, a clean way to do this is with a virtual-thread executor:

```java
database.transaction(() -> {
  database.query("UPDATE account SET balance=balance - 10 WHERE id=1")
    .execute();

  // Get a handle to the current transaction
  Transaction transaction = database.currentTransaction().orElseThrow();

  try (ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
    CompletableFuture.runAsync(() -> {
      // In a different thread and participating in the existing transaction.
      // No commit or rollback will occur when the closure completes, but if an 
      // exception bubbles out the transaction will be marked as rollback-only
      database.participate(transaction, () -> {
        database.query("UPDATE account SET balance=balance + 10 WHERE id=2")
          .execute();
      });
    }, executor).join();
  }
});
```

### Rolling Back

```java
// Any exception that bubbles out will cause a rollback
database.transaction(() -> {
  database.query("UPDATE account SET balance=balance - 10 WHERE id=1")
    .execute();
  throw new IllegalStateException("Something's wrong!");
});

// You may mark a transaction as rollback-only, and it will roll back after the 
// closure execution has completed
database.transaction(() -> {
  database.query("UPDATE account SET balance=balance - 10 WHERE id=1")
    .execute();

  // Hmm...I changed my mind
  Transaction transaction = database.currentTransaction().orElseThrow();
  transaction.setRollbackOnly(true);
});

// You may roll back part of a transaction with a savepoint
database.transaction(() -> {
  Transaction transaction = database.currentTransaction().orElseThrow();

  try {
    transaction.withSavepoint(() -> {
      database.query("UPDATE account SET balance=balance - 10 WHERE id=1")
        .execute();

      // Hmm...I changed my mind about this part of the transaction
      throw new IllegalStateException("Undo the savepoint work");
    });
  } catch (IllegalStateException ignored) {
    // Work inside the savepoint was rolled back, and the outer transaction continues
  }
});
```

The lower-level [`Transaction::createSavepoint()`](https://javadoc.pyranid.com/com/pyranid/Transaction.html#createSavepoint()), [`Transaction::rollback(Savepoint)`](https://javadoc.pyranid.com/com/pyranid/Transaction.html#rollback(java.sql.Savepoint)), and [`Transaction::releaseSavepoint(Savepoint)`](https://javadoc.pyranid.com/com/pyranid/Transaction.html#releaseSavepoint(java.sql.Savepoint)) methods remain available for callers that need manual control. Prefer [`Transaction::withSavepoint(...)`](https://javadoc.pyranid.com/com/pyranid/Transaction.html#withSavepoint(com.pyranid.TransactionalOperation)) for common partial-rollback workflows because it handles rollback, release, and suppressed cleanup failures consistently.

Pass a savepoint from `transaction.createSavepoint()` back to that transaction’s `rollback(savepoint)` or `releaseSavepoint(savepoint)`. In 4.10 it wraps the driver’s savepoint. Calling a typed raw connection’s `rollback(savepoint)` with this wrapper fails with a `ClassCastException` on PostgreSQL and SQL Server. If you catch the callback failure, the transaction can still commit the work you meant to undo.

If a scoped rollback fails, or cleanup reports a failure that makes the transaction unsafe to continue, Pyranid marks the surrounding transaction rollback-only even when you handle the callback's exception. Cancellation and connection failures are examples. A driver reporting only that savepoint release is unsupported does not force rollback.

While [`withSavepoint(...)`](https://javadoc.pyranid.com/com/pyranid/Transaction.html#withSavepoint(com.pyranid.TransactionalOperation)) is active, only the thread running its callback may access that transaction's JDBC connection. Queries, raw connection operations, streams, and savepoint operations from other participating threads fail immediately when they acquire the connection lock. This prevents unrelated participants' writes from being rolled back by the scope. Nested scopes on the same thread remain supported; other participants can resume JDBC work after the scope and its cleanup finish. A participant may catch an ownership conflict and retry after the scope ends. As with any other participation failure, an exception escaping [`participate(...)`](https://javadoc.pyranid.com/com/pyranid/Database.html#participate(com.pyranid.Transaction,com.pyranid.TransactionalOperation)) marks the whole transaction rollback-only. Manual savepoints do not reserve a scope, so callers must coordinate their use across threads.

### Nesting

```java
// Each nested transaction is independent. There is no parent-child relationship
database.transaction(() -> {
  database.query("UPDATE account SET balance=balance - 10 WHERE id=1")
    .execute();

  // This transaction will commit
  database.transaction(() -> {
    database.query("UPDATE account SET balance=balance + 10 WHERE id=2")
      .execute();
  });

  // This transaction will not!
  throw new IllegalStateException("I should not have used nested transactions here...");
});
```

Nested transactions borrow separate physical connections and can pressure small connection pools. If your intent is to join work to an existing transaction, pass the current [`Transaction`](https://javadoc.pyranid.com/com/pyranid/Transaction.html) handle to [`Database::participate(...)`](https://javadoc.pyranid.com/com/pyranid/Database.html#participate(com.pyranid.Transaction,com.pyranid.TransactionalOperation)) instead of calling [`Database::transaction(...)`](https://javadoc.pyranid.com/com/pyranid/Database.html#transaction(com.pyranid.TransactionalOperation)) again.

### Isolation

```java
// You may specify the normal isolation levels per-transaction as needed:
// READ_COMMITTED, READ_UNCOMMITTED, REPEATABLE_READ, and SERIALIZABLE.
// If not specified, DEFAULT is assumed (whatever your DBMS prefers)
database.transaction(TransactionOptions.withIsolation(TransactionIsolation.SERIALIZABLE).build(), () -> {
  database.query("UPDATE account SET balance=balance - 10 WHERE id=1")
    .execute();
  database.query("UPDATE account SET balance=balance + 10 WHERE id=2")
    .execute();
});
```

### Read-Only Transactions

```java
database.transaction(TransactionOptions.withReadOnly(true).build(), () -> {
  List<Account> accounts = database.query("SELECT * FROM account")
    .fetchList(Account.class);
});

database.transaction(
  TransactionOptions.withIsolation(TransactionIsolation.REPEATABLE_READ)
    .readOnly(true)
    .build(),
  () -> {
    List<Account> accounts = database.query("SELECT * FROM account")
      .fetchList(Account.class);
  });
```

[`TransactionOptions::withReadOnly(true)`](https://javadoc.pyranid.com/com/pyranid/TransactionOptions.html#withReadOnly(java.lang.Boolean)) maps to JDBC [`Connection::setReadOnly(true)`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Connection.html#setReadOnly(boolean)) for the physical transaction connection. Pyranid restores the connection's original read-only setting before returning it to the pool. Read-only behavior is enforced, optimized, routed, or ignored by the JDBC driver and DBMS. SQL Server and Oracle drivers may treat it as advisory or ignore it for normal transactions. SQLite's default JDBC configuration rejects changing the read-only flag after opening a connection, so [`TransactionOptions.withReadOnly(true)`](https://javadoc.pyranid.com/com/pyranid/TransactionOptions.html#withReadOnly(java.lang.Boolean)) on an ordinary read-write source fails when the first statement begins the physical transaction. Open a separate read-only SQLite source, for example with `SQLiteDataSource.setReadOnly(true)`, and inherit that setting with default transaction options. DuckDB also rejects per-connection changes; configure its read-only mode when opening the database. Pyranid does not parse SQL to reject writes itself.

### Post-Transaction Operations

It is useful to be able to schedule code to run after a transaction has completed.  Often, transaction management happens at a higher layer of code than business logic (e.g. a transaction-per-web-request pattern), so it is helpful to have a mechanism to "warp" local logic out to the higher layer.

Without this, you might run into subtle bugs like

* Write to database
* Send out notifications of system state change
* (Sometime later) transaction is rolled back
* Notification consumers are in an inconsistent state because they were notified of a change that was reversed by the rollback

```java
// Business logic
class EmployeeService {
  public void giveEveryoneRaises() {
    database.query("UPDATE employee SET salary=salary * 2")
      .execute();
    payrollSystem.startLengthyWarmupProcess();

    // Only send emails after the current transaction ends
    database.currentTransaction().orElseThrow().addPostTransactionOperation((transactionResult) -> {
      if(transactionResult == TransactionResult.COMMITTED) {
        // Successful commit? email everyone with the good news
        for(Employee employee : findAllEmployees())
          sendCongratulationsEmail(employee);
      } else if(transactionResult == TransactionResult.ROLLED_BACK) {
        // Rolled back? We can clean up
        payrollSystem.cancelLengthyWarmupProcess();
      } else if(transactionResult == TransactionResult.IN_DOUBT) {
        // The final database outcome is unknown.
        // Avoid commit-only side effects and reconcile separately.
        payrollSystem.queueReconciliation();
      }
    });
  }

  // Rest of implementation elided
}

// Servlet filter which wraps requests in transactions
class DatabaseTransactionFilter implements Filter {
  @Override
  public void doFilter(ServletRequest servletRequest,
                       ServletResponse servletResponse,
                       FilterChain filterChain) throws IOException, ServletException {
    database.transaction(() -> {
      // Above business logic would happen somewhere down the filter chain
      filterChain.doFilter(servletRequest, servletResponse);

      // Business logic has completed at this point but post-transaction
      // operations will not run until the closure exits
    });

    // By this point, post-transaction operations will have been run
  }

  // Rest of implementation elided
}
```

Post-transaction callbacks receive a [`TransactionResult`](https://javadoc.pyranid.com/com/pyranid/TransactionResult.html) value:

* [`COMMITTED`](https://javadoc.pyranid.com/com/pyranid/TransactionResult.html#COMMITTED) if commit completed successfully.
* [`ROLLED_BACK`](https://javadoc.pyranid.com/com/pyranid/TransactionResult.html#ROLLED_BACK) if Pyranid can establish that no application transaction work committed. This also covers attempts that failed before application transaction work could execute.
* [`IN_DOUBT`](https://javadoc.pyranid.com/com/pyranid/TransactionResult.html#IN_DOUBT) if Pyranid cannot establish whether application transaction work committed, for example after a commit failure with an unknown outcome or a failed rollback after application transaction work could execute. Avoid commit-only side effects and reconcile authoritative state separately.

Post-transaction callbacks are fail-fast. If a callback throws, Pyranid wraps the failure in a [`PostTransactionOperationException`](https://javadoc.pyranid.com/com/pyranid/PostTransactionOperationException.html). When there is no other transaction or cleanup failure, [`Database::transaction(TransactionalOperation)`](https://javadoc.pyranid.com/com/pyranid/Database.html#transaction(com.pyranid.TransactionalOperation)) throws this exception as the primary failure. When the transaction operation, commit, rollback, or cleanup already failed, Pyranid suppresses it onto the primary exception. Check [`PostTransactionOperationException::getTransactionResult()`](https://javadoc.pyranid.com/com/pyranid/PostTransactionOperationException.html#getTransactionResult()) to distinguish a successful commit followed by callback failure from a failed or in-doubt transaction.

Pyranid treats connection health separately from transaction outcome. If a connection's state is uncertain or cleanup cannot restore it, Pyranid attempts to discard it with JDBC `abort()`. Xerial's SQLite driver ignores `abort()`, so on SQLite Pyranid rolls back whatever is still open and restores the connection instead, or closes the driver's connection if that fails, as described above. A cleanup failure after a successful commit does not undo that commit.

The [join/savepoint helper recipes](https://www.pyranid.com/docs/transactions#join-or-begin-and-savepoint-or-begin) show how to join the current owner or recover a savepoint. A caught joined-scope failure still rolls back its owner. Independent nested transactions require exclusive physical connection leases; Pyranid rejects proven reuse of an enclosing handle before touching it, while distinct wrappers and cross-thread leasing remain the DataSource's responsibility. See the [lease requirements](https://www.pyranid.com/docs/transactions#connection-lease-requirements).

### Retrying Serialization Failures

Use [`Database::transactionWithRetry(RetryPolicy, TransactionalOperation)`](https://javadoc.pyranid.com/com/pyranid/Database.html#transactionWithRetry(com.pyranid.RetryPolicy,com.pyranid.TransactionalOperation)) when concurrent database transactions may safely be re-run after the database rolls one of them back, such as serialization conflicts or deadlocks.

Retry behavior is explicit: you choose total attempts, the retry condition, and the backoff strategy.

```java
RetryPolicy retryPolicy = RetryPolicy.ofMaxAttempts(
  3,
  RetryPolicy.Backoff.fixed(Duration.ofMillis(25)),
  RetryPolicy.Condition.serializationFailureOrDeadlock());

TransactionRetryResult<Void> retryResult = database.transactionWithRetry(retryPolicy, () -> {
  database.query("""
      UPDATE account
      SET balance = balance - :amount
      WHERE account_id = :accountId
      """)
    .bind("accountId", accountId)
    .bind("amount", amount)
    .execute();
});
```

[`RetryPolicy::ofMaxAttempts(Integer, RetryPolicy.Backoff, RetryPolicy.Condition)`](https://javadoc.pyranid.com/com/pyranid/RetryPolicy.html#ofMaxAttempts(java.lang.Integer,com.pyranid.RetryPolicy.Backoff,com.pyranid.RetryPolicy.Condition)) means three total attempts in this example: the initial transaction plus up to two retries. Pyranid starts a fresh physical transaction for each attempt. The whole closure may run more than once, so keep non-idempotent external side effects outside the retried closure.

[`Database::transactionWithRetry(...)`](https://javadoc.pyranid.com/com/pyranid/Database.html#transactionWithRetry(com.pyranid.RetryPolicy,com.pyranid.TransactionalOperation)) owns the transaction it retries. It rejects a call when the innermost ambient transaction on the calling thread uses the same [`DataSource`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/javax/sql/DataSource.html) instance, including across different [`Database`](https://javadoc.pyranid.com/com/pyranid/Database.html) wrappers. It checks only that innermost transaction. If databases A and B use different sources, `A.transaction(() -> B.transaction(() -> A.transactionWithRetry(...)))` starts a new independent A transaction; its retries do not restart either surrounding transaction.

Pyranid consults your retry condition only when replay is known to be safe. Failures before application transaction work could execute may be eligible, as may serialization failures and body-level deadlocks after a successful rollback. A physical commit failure is eligible only with a direct readable SQLState `40001`, the dialect's serialization classification, no conflicting or unreadable cause/next/suppressed evidence, and acknowledged follow-up rollback. On SQLite, a commit failure is also eligible when SQLite shows that the `COMMIT` applied nothing and nothing committed before it, as described for SQLite under [Transactions](#transactions), and the follow-up rollback is acknowledged. Transport/I/O evidence, a missing or different subordinate SQLState, or vendor-only diagnostics such as Oracle `8177` and SQL Server `3960` prevent that proof. The currently tested DuckDB driver reports no SQLState for commit conflicts, so those are `IN_DOUBT` and are never automatically retried. Body-failure classification is unchanged. Other commit failures, rollback failures after application work could execute, and failures after a successful commit—including cleanup and post-transaction callback failures—are never replayed. Savepoint-scope ownership conflicts are not retried.

Pre-commit validation can also refuse completion after a callback returns normally. Its failure may inherit
classification from an earlier handled statement failure; after acknowledged rollback, an accepting retry policy
can therefore rerun that callback. Make the whole callback safe to replay, including independently committed
nested work, and keep non-idempotent external side effects outside it.

Unlike [`Database::transaction(ReturningTransactionalOperation<? extends T>)`](https://javadoc.pyranid.com/com/pyranid/Database.html#transaction(com.pyranid.ReturningTransactionalOperation)), [`Database::transactionWithRetry(RetryPolicy, TransactionalOperation)`](https://javadoc.pyranid.com/com/pyranid/Database.html#transactionWithRetry(com.pyranid.RetryPolicy,com.pyranid.TransactionalOperation)) returns a [`TransactionRetryResult`](https://javadoc.pyranid.com/com/pyranid/TransactionRetryResult.html) so callers can inspect failures recovered before success. [`TransactionRetryResult::getValue()`](https://javadoc.pyranid.com/com/pyranid/TransactionRetryResult.html#getValue()) contains the value returned by the final normally returning callback, and [`TransactionRetryResult::getFailures()`](https://javadoc.pyranid.com/com/pyranid/TransactionRetryResult.html#getFailures()) contains failed attempts that Pyranid retried before that final attempt.

Independently successful nested transactions remain side effects of the retried closure, so callers must still make them safe to repeat. Wrapping a committed transaction's cleanup failure in a [`DatabaseException`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html) does not make it eligible for replay.

```java
// Risky: the email may send more than once
database.transactionWithRetry(retryPolicy, () -> {
  database.query("UPDATE orders SET status = 'PAID' WHERE order_id = :orderId")
    .bind("orderId", orderId)
    .execute();

  emailClient.sendReceipt(orderId);
});
```

Write the receipt request to an outbox in the same transaction as the order update. Give the outbox a unique key for each logical receipt, such as `order_id` when each order has one payment.

```java
database.transactionWithRetry(retryPolicy, () -> {
  long updated = database.query("""
      UPDATE orders SET status = 'PAID'
      WHERE order_id = :orderId AND status = 'AWAITING_PAYMENT'
      """)
    .bind("orderId", orderId)
    .execute();
  if (updated != 1)
    throw new IllegalStateException("Expected one order awaiting payment");

  database.query("INSERT INTO receipt_outbox (order_id) VALUES (:orderId)")
    .bind("orderId", orderId)
    .execute();
});
```

A separate worker reads committed outbox rows and uses the receipt key to deduplicate delivery. If the attempt rolls back, the receipt request rolls back with it.

In 4.10.0, [`getCompletion()`](<https://javadoc.pyranid.com/com/pyranid/TransactionRetryResult.html#getCompletion()>) exposes the final attempt’s completion. For an in-process side effect, check for `COMMITTED` before using `retryResult.getValue()`. A rollback-only callback can return a value. Use the outbox when delivery must survive a process failure after commit.

[`RetryPolicy.Backoff::fixed(Duration)`](https://javadoc.pyranid.com/com/pyranid/RetryPolicy.Backoff.html#fixed(java.time.Duration)) and [`RetryPolicy.Backoff::exponential(Duration, Duration)`](https://javadoc.pyranid.com/com/pyranid/RetryPolicy.Backoff.html#exponential(java.time.Duration,java.time.Duration)) backoff strategies are built in:

```java
RetryPolicy exponentialRetryPolicy = RetryPolicy.ofMaxAttempts(
  5,
  RetryPolicy.Backoff.exponential(
    Duration.ofMillis(25),
    Duration.ofSeconds(1)),
  RetryPolicy.Condition.serializationFailureOrDeadlock());
```

Timeouts can be classified with [`DatabaseException::isTimeout()`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html#isTimeout()) and opted into with [`RetryPolicy.Condition::timeout()`](https://javadoc.pyranid.com/com/pyranid/RetryPolicy.Condition.html#timeout()), but Pyranid does not treat them as automatically safe to retry. A timeout may surface after the database has already performed part or all of the work.

Post-transaction operations registered with [`Transaction::addPostTransactionOperation(Consumer<? super TransactionResult>)`](https://javadoc.pyranid.com/com/pyranid/Transaction.html#addPostTransactionOperation(java.util.function.Consumer)) run per attempt and receive that attempt's [`TransactionResult`](https://javadoc.pyranid.com/com/pyranid/TransactionResult.html). A `ROLLED_BACK` result does not guarantee another attempt: retry eligibility and your policy are separate decisions. An `IN_DOUBT` attempt terminates without replay. An attempt that commits reports `COMMITTED`; a rollback-only attempt can return normally while reporting `ROLLED_BACK`, without triggering a retry.

## ResultSet Mapping

The out-of-the-box [`ResultSetMapper`](https://javadoc.pyranid.com/com/pyranid/ResultSetMapper.html) implementation supports user-defined types that follow the JavaBean getter/setter conventions, primitives, and some additional common JDK types.

[`Record`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Record.html) types are also supported.

### Standard Types

When querying for a single column, e.g. a SQL `COUNT`, it's often useful to map to a standard type like [`String`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/String.html), [`Integer`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Integer.html), or [`Boolean`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Boolean.html).

Boolean result targets use the same conversion rule for scalar results, record components, JavaBean properties, and typed array/list elements. Text accepts case-insensitive `true`/`false`, `yes`/`no`, `on`/`off`, and `1`/`0`, with surrounding whitespace ignored. Unambiguous word prefixes are also accepted, following [PostgreSQL's Boolean aliases](https://www.postgresql.org/docs/17/datatype-boolean.html): for example, `tr`, `y`, and `of`; `o` is ambiguous and rejected. Invalid text raises [`DatabaseException`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html) instead of silently becoming `false`. Native Boolean values and numeric zero/nonzero conversion retain their existing behavior: numeric `2` is true, while text `"2"` is invalid. Use a custom mapper for other conventions; custom mappers and native [`Object`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Object.html)/map results still receive the original JDBC values.

Floating-point targets preserve native JDBC [`Float`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Float.html)/[`Double`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Double.html) NaN, positive/negative infinity and signed zero across scalar, row and typed-container results. A finite source that overflows the requested floating type still fails; ordinary floating-point precision rounding is unchanged. Integer conversions retain their exactness checks, and vector text literals still require finite elements.

[`ResultSetMapper.Builder.detachLobValues(true)`](https://javadoc.pyranid.com/com/pyranid/ResultSetMapper.Builder.html#detachLobValues(java.lang.Boolean)) opts native Map/Object results and Object-valued properties into detached visible LOB values: Blob becomes byte[], and Clob/NClob/SQLXML become String. Existing LOB limits apply, including nested native Java containers, without mutating driver values. The default remains false. Explicit JDBC locator targets expose standard value interfaces subject to driver lifetimes. Built-in mapping rejects live JDBC cursors in scalar, map, and property values. Use a row mapper to read a nested cursor while its parent row is active. See [Large Object Values](https://www.pyranid.com/docs/resultset-mapping#large-object-values) for bounds, array representations and resource ownership. If the connection's type map maps a name to a [`SQLData`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/SQLData.html) class or an Oracle factory, built-in mapping refuses any result that contains values that map might convert. The guarded cursor that row mappers and custom result set mappers receive refuses [`getObject(...)`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/ResultSet.html#getObject(int)) and [`getArray(...)`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/ResultSet.html#getArray(int)) reads of those values, and typed getters such as [`getString(...)`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/ResultSet.html#getString(int)) still work. See [Raw JDBC Connection Access](https://www.pyranid.com/docs/queries#raw-jdbc-connection-access).

Mapped JDBC views use the driver's `toString()`. A PostgreSQL array read with `fetchObject(Object.class)` can therefore be passed to pgjdbc's `setArray` on a plain JDBC connection or a typed raw connection. Mapped `Array`, `Struct`, `Ref`, `Blob`, `Clob`, `NClob` and `SQLXML` views use the driver's hash code. Two such views compare using the driver's equality when their JDBC interface and driver class match. Driver values implemented as JDK proxies compare by the underlying proxy's identity. A mapped view's `equals` returns false for a native object, and the driver controls the reverse comparison. Compare values obtained through the same API. If two keys or set elements become equal when Pyranid converts a driver container, mapping fails with a `DatabaseException`. Callback-scoped views keep identity equality and their `Pyranid-managed` label. An ordinary `RowId`, including Oracle's `ROWID`, is returned directly and keeps its driver's value operations.

There's no need to create a custom "row" type to hold the result.

```java
// Returns Optional<Long>, which we immediately unwrap because COUNT(*) is never null
Long count = database.query("SELECT COUNT(*) FROM car")
  .fetchObject(Long.class).orElseThrow();

// Standard primitives and JDK types are supported by default
Optional<UUID> id = database.query("SELECT id FROM employee LIMIT 1")
  .fetchObject(UUID.class);

// Lists work as you would expect
List<String> names = database.query("SELECT name FROM employee")
  .fetchList(String.class);
```

### User-defined Types

The standard mapper matches result-column labels to writable JavaBean properties and record components. Bean property names come from public setters using JavaBeans capitalization; the mapper invokes setters rather than writing fields directly. [`@DatabaseColumn`](https://javadoc.pyranid.com/com/pyranid/DatabaseColumn.html) on a bean field supplies additional aliases for the associated property, while a record-component annotation supplies aliases for that component.

JavaBean and Record mapping require at least one selected column to match a writable property or record component. If no selected columns match, Pyranid raises a [`DatabaseException`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html) instead of returning an object with all default values. Use column aliases or a custom [`ResultSetMapper`](https://javadoc.pyranid.com/com/pyranid/ResultSetMapper.html) when the default property matching is not appropriate.

After that one-match minimum, matching is otherwise partial: Pyranid does not require every writable JavaBean property or Record component to have a selected column. Pyranid supplies `null` for an unmatched reference-type Record component; an unmatched primitive Record component raises a [`DatabaseException`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html). For an unmatched JavaBean property, Pyranid does not invoke its setter, so the instance supplied by the [`InstanceProvider`](https://javadoc.pyranid.com/com/pyranid/InstanceProvider.html) keeps its current value, including constructor or field-initializer values and primitive defaults such as `0` or `false`.

Opt into unmatched source-column detection when a projection should consume every selected column:

```java
ResultSetMapper mapper = ResultSetMapper.withPlanCachingEnabled(true)
  .failOnUnmappedColumns(true)
  .build();
```

The default is `false`. With strict mode enabled, a row target `record Account(Long accountId) {}` accepts `SELECT account_id`, but `SELECT account_id, display_name` fails because `display_name` has no mapped property. Validation happens while building the standard row plan, before built-in row binding reads values. Empty results do not invoke the row mapper and are not schema-validated by this option. Alias matching and one-column fan-out still work. Missing target members retain the existing partial-mapping rules; this option does not require every member to be selected. Scalars, whole-row Maps, handled whole-row custom mappings and the eligible direct single-STRUCT record fallback keep their own mapping contracts. A custom mapper attempt can read its input before built-in planning begins.

The built-in mapper does not support selected target shapes containing [`Optional<T>`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Optional.html) in their declared types, including nested typed containers or generic records. Without a whole-shape custom mapper, these targets fail during planning even when the selected SQL value is NULL. Direct Optional-valued properties always fail during planning. Use nullable underlying value types or a custom [`ResultSetMapper`](https://javadoc.pyranid.com/com/pyranid/ResultSetMapper.html) that defines the wrapper/null behavior. Unselected top-level members retain the existing partial-mapping defaults.

A [`CustomColumnMapper`](https://javadoc.pyranid.com/com/pyranid/CustomColumnMapper.html) may manually construct a complete row or a non-Optional container/record containing Optional values. If it declines a non-null value, built-in fallback still rejects the unsupported target shape. Column callbacks are skipped for SQL NULL: a nullable outer container/record remains null, and a directly mapped Optional property cannot receive [`Optional.empty()`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Optional.html#empty()) through this hook.

An omitted column differs from a selected column containing SQL `NULL`. A selected `NULL` is mapped as `null` for reference targets - including invoking a JavaBean setter with `null` - and raises a [`DatabaseException`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html) for a primitive target. Prefer a projection type whose members match the selected columns, or provide a custom [`ResultSetMapper`](https://javadoc.pyranid.com/com/pyranid/ResultSetMapper.html), when the application requires every target member to be populated.

The default [`InstanceProvider`](https://javadoc.pyranid.com/com/pyranid/InstanceProvider.html) uses public constructors and the standard mapper uses public JavaBean accessors. Define mapped beans, records, constructors, getters, and setters as public. An application-owned [`InstanceProvider`](https://javadoc.pyranid.com/com/pyranid/InstanceProvider.html) can instantiate an intentionally non-public record. Mapping a non-public JavaBean generally requires a custom [`ResultSetMapper`](https://javadoc.pyranid.com/com/pyranid/ResultSetMapper.html), because the standard mapper invokes the bean's setters itself.

Inherited JavaBean setter types resolve against the concrete fetched class. For example, `class Account extends Entity<Long>` makes an inherited `setId(ID)` target [`Long`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Long.html), including numeric conversion, rather than an erased [`Object`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Object.html). Nested collections and generic arrays retain their resolved element types. A selected property whose type variables remain unresolved fails clearly; use a concrete subclass, an intentional [`Object`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Object.html)/raw collection property, or a custom mapper. Unselected generic properties keep their existing defaults.

Default name candidates include the Java property spelling, conventional snake case, digit-to-word boundaries and acronym boundaries. For example, `employeeId` matches both `employee_id` and a quoted `employeeId` alias; `sha256Hash`, `s3Key`, `ipv4Address` and `oauth2Token` match `sha256_hash`, `s3_key`, `ipv4_address` and `oauth2_token`. `URLValue` and the JavaBeans property `XCoordinate` also match `url_value` and `x_coordinate`. Historical compact/acronym and digit-separated candidates remain supported.

Annotated fields follow the setter's property name even when the field spelling differs: `@DatabaseColumn("stored_active") boolean isActive` can identify `setActive(boolean)`, and an annotated `xCoordinate` field can identify `setXCoordinate(...)`. Only primitive boolean `isX` fields receive the boolean-prefix convention; boxed Boolean fields retain their normal property names. Unmatched, static or ambiguous annotated bean fields, and competing annotated fields for one property in the same class, raise a metadata error during standard mapping, even when their aliases are not selected. Provide an unambiguous public instance setter, correct the annotation, or use a custom result-set mapper. Record components do not require setters. The nearest annotated declaration supplies inherited aliases; an unannotated shadow does not erase an ancestor's annotation.

With default settings, matching remains partial after the existing one-match minimum. Aliases are additive, and existing fan-out and result-column assignment order are unchanged; newly recognized candidates can now populate properties that previously kept their defaults. Use a clear projection when multiple selected columns would match the same property. Ordinary named-column mapping still takes precedence over direct STRUCT mapping; give an outer STRUCT payload a distinct alias when its contents should form the whole record.

Name normalization first folds ASCII `A`–`Z` to `a`–`z`, then lowercases the whole label with [`normalizationLocale`](https://javadoc.pyranid.com/com/pyranid/ResultSetMapper.Builder.html#normalizationLocale(java.util.Locale)) (default [`Locale.ROOT`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Locale.html#ROOT)). This keeps ASCII identifiers such as `ID`/`id` stable under Turkish and Azerbaijani settings. The locale still affects non-ASCII letters; this two-pass identifier rule can differ from the previous locale-only treatment of mixed-language names. The same normalization is used for properties, aliases, Map keys, STRUCT attributes and duplicate-label detection.

For example:


```java
public class Car {
  private Long carId;
  private Color color;
  
  // For schema flexibility, Pyranid will match both "deposit_amount1" and "deposit_amount_1" column names
  private BigDecimal depositAmount1;
  
  // Use this annotation to specify variants if the field name doesn't match the column name
  @DatabaseColumn({"systok", "sys_tok"})
  private UUID systemToken;

  public Long getCarId() { return this.carId; }
  public void setCarId(Long carId) { this.carId = carId; }

  public Color getColor() { return this.color; }
  public void setColor(Color color) { this.color = color; }
  
  public BigDecimal getDepositAmount1() { return this.depositAmount1; }
  public void setDepositAmount1(BigDecimal depositAmount1) { this.depositAmount1 = depositAmount1; }

  public UUID getSystemToken() { return this.systemToken; }
  public void setSystemToken(UUID systemToken) { this.systemToken = systemToken; }
}

Car car = database.query("SELECT car_id, color, systok FROM car LIMIT 1")
  .fetchObject(Car.class).orElseThrow();

// Output might be "Car ID is 123 and color is BLUE. Token is d73c523a-8344-44ef-819c-40467662d619"
out.printf("Car ID is %s and color is %s. Token is %s\n",
                   car.getCarId(), car.getColor(), car.getSystemToken());

// Column names will work with wildcard queries as well
car = database.query("SELECT * FROM car LIMIT 1")
  .fetchObject(Car.class).orElseThrow();

// Column aliases work too
car = database.query("SELECT some_id AS car_id, some_color AS color FROM car LIMIT 1")
  .fetchObject(Car.class).orElseThrow();
```

### Rows As Maps

When you don't want to define a type at all - exploratory queries, admin tooling, dynamic-shape `SELECT *`, exports - fetch rows as maps with [`Query::mapRowType()`](https://javadoc.pyranid.com/com/pyranid/Query.html#mapRowType()):

```java
List<Map<String, Object>> rows = database.query("SELECT * FROM car").fetchList(Query.mapRowType());
Object make = rows.get(0).get("make");

Optional<Map<String, Object>> row = database.query("SELECT * FROM car WHERE id = :id")
  .bind("id", 123)
  .fetchObject(Query.mapRowType());
```

Each row is an insertion-ordered [`LinkedHashMap`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/LinkedHashMap.html) in column order. Keys are *normalized (lowercase)* column labels, so lookups behave identically across databases regardless of whether the driver reports unquoted labels uppercased (Oracle, HSQLDB), lowercased (PostgreSQL), or as written (MySQL, SQL Server). `AS` aliases are respected (and lowercased); `NULL` columns are present with a `null` value; values use the same dialect-aware extraction as record/bean mapping. Duplicate column labels - e.g. an unaliased multi-table join - fail fast with a [`DatabaseException`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html); use column aliases to disambiguate.

The raw [`Map`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Map.html)`.class` and [`LinkedHashMap`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/LinkedHashMap.html)`.class` tokens are also accepted anywhere a result type token is accepted, but Java's type erasure means they produce raw result types:

```java
List<Map> rows = database.query("SELECT * FROM car").fetchList(Map.class);
```

The well-known JDK map tokens ([`HashMap.class`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/HashMap.html), [`TreeMap.class`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/TreeMap.html), [`Hashtable.class`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Hashtable.html), [`ConcurrentHashMap.class`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/concurrent/ConcurrentHashMap.html), and the [`SortedMap`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/SortedMap.html)/[`NavigableMap`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/NavigableMap.html)/[`ConcurrentMap`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/concurrent/ConcurrentMap.html) interfaces) are rejected with a clear error; other classes that happen to implement [`Map`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Map.html) continue to map via the JavaBean path.

The special case lives in the default [`ResultSetMapper`](https://javadoc.pyranid.com/com/pyranid/ResultSetMapper.html) implementation only - a custom database-wide or per-query [`ResultSetMapper`](https://javadoc.pyranid.com/com/pyranid/ResultSetMapper.html) receiving the token decides for itself how to handle it.

### Supported Primitives

* [`Byte`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Byte.html)
* [`Short`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Short.html)
* [`Integer`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Integer.html)
* [`Long`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Long.html)
* [`Float`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Float.html)
* [`Double`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Double.html)
* [`Boolean`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Boolean.html)
* [`Character`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Character.html)
* [`String`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/String.html)
* [`byte[]`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Byte.html)

### Supported JDK Types

* [`Enum<E>`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Enum.html)
* [`UUID`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/UUID.html)
* [`BigDecimal`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/math/BigDecimal.html)
* [`BigInteger`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/math/BigInteger.html)
* [`Date`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Date.html)
* [`Instant`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/Instant.html)
* [`LocalDate`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/LocalDate.html) for `DATE`
* [`LocalTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/LocalTime.html) for `TIME`
* [`LocalDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/LocalDateTime.html) for `TIMESTAMP`
* [`OffsetTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/OffsetTime.html) for `TIME WITH TIMEZONE`
* [`OffsetDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/OffsetDateTime.html) for `TIMESTAMP WITH TIMEZONE`
* [`ZonedDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/ZonedDateTime.html) for `TIMESTAMP` and `TIMESTAMP WITH TIMEZONE`
* [`Year`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/Year.html) from `INTEGER`-like, string, or `DATE`-surfaced year columns (e.g. MySQL `YEAR`)
* [`YearMonth`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/YearMonth.html) from ISO-8601 string columns (e.g. `2027-12`); expanded positive years emitted by [`YearMonth.toString()`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/YearMonth.html#toString()) (for example `10000-02`) are readable alongside signed ISO forms
* [`java.sql.Timestamp`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Timestamp.html)
* [`java.sql.Date`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Date.html)
* [`ZoneId`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/ZoneId.html)
* [`ZoneOffset`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/ZoneOffset.html)
* [`TimeZone`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/TimeZone.html)
* [`Locale`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Locale.html) (IETF BCP 47 "language tag" format)
* [`Currency`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Currency.html)

Temporal result-set mapping uses JDBC [`ResultSetMetaData`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/ResultSetMetaData.html) for the returned column. Zone-less `TIMESTAMP` values are wall-clock values; when mapping them to [`Instant`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/Instant.html), [`OffsetDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/OffsetDateTime.html), [`ZonedDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/ZonedDateTime.html), or [`Date`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Date.html), Pyranid interprets that wall clock using [`Database.Builder::timeZone(...)`](https://javadoc.pyranid.com/com/pyranid/Database.Builder.html#timeZone(java.time.ZoneId)). Mapping a zone-less `TIMESTAMP` to [`LocalDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/LocalDateTime.html) keeps the wall clock unchanged. `TIMESTAMP WITH TIME ZONE` values already identify an instant; mapping to [`Instant`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/Instant.html) preserves that instant, and mapping to [`ZonedDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/ZonedDateTime.html) represents it in the configured [`timeZone(...)`](https://javadoc.pyranid.com/com/pyranid/Database.Builder.html#timeZone(java.time.ZoneId)).

Zoned timestamps mapped to [`LocalDate`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/LocalDate.html) or [`java.sql.Date`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Date.html) use the configured database time zone to choose the calendar date, consistently for scalar, record, and JavaBean results.

Zone-less timestamp text mapped to [`OffsetDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/OffsetDateTime.html) follows the same configured-zone resolution as [`Instant`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/Instant.html): a DST gap advances to a valid local time, and an overlap chooses the earlier offset. Explicit timestamp text offsets retain their offset and instant. A plain TIME or local-time string has no calendar date, so inferring an offset for [`OffsetTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/OffsetTime.html) requires a fixed-offset [`Database.timeZone`](https://javadoc.pyranid.com/com/pyranid/Database.html#getTimeZone()) such as UTC or [`ZoneOffset.of("+05:45")`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/ZoneOffset.html#of(java.lang.String)). Region zones with historical/DST changes fail clearly instead of borrowing a 1970 offset. Use [`LocalTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/LocalTime.html), an explicit-offset TIME value or a custom mapper when a calendar date is needed to choose an offset.

**4.9 read migration:** legacy temporal targets now fail for values they cannot represent safely, including PostgreSQL positive and negative infinity, rather than returning wrapped years or unusable legacy sentinels. [`java.sql.Date`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Date.html) requires years `0001`–`9999` and an unchanged calendar-date round trip; dates normalized by the legacy calendar also fail. [`java.sql.Timestamp`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Timestamp.html) requires a lossless instant round trip within its millisecond range, retaining nanoseconds, while [`java.util.Date`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Date.html) retains its existing millisecond precision and rejects overflow. These checks also apply within typed containers. For a native PostgreSQL temporal column containing infinity, use the matching [`java.time`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/package-summary.html) target: [`LocalDate`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/LocalDate.html) for DATE, [`LocalDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/LocalDateTime.html) for TIMESTAMP, or [`OffsetDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/OffsetDateTime.html) for TIMESTAMPTZ. These retain the driver's minimum/maximum sentinels; cross-type conversions remain subject to Java's calendar and zone bounds. Native [`Object`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Object.html) results retain their driver representations, and row maps retain their existing column-reader values. Custom mappers keep their existing column-reader inputs, and handled custom results bypass the built-in range checks.

Explicit [`java.sql.Timestamp`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Timestamp.html) targets follow instant semantics on both read and write. A zone-less timestamp is interpreted in [`Database.timeZone`](https://javadoc.pyranid.com/com/pyranid/Database.html#getTimeZone()) before constructing the [`Timestamp`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Timestamp.html); a zoned timestamp retains its instant. This applies to scalar, record, JavaBean and typed array results, with or without cached mapping plans, and prevents JVM-zone drift when a fetched value is bound again. Native [`Object`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Object.html)/map values and inputs exposed to custom mappers retain the driver's representation. Use [`LocalDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/LocalDateTime.html) when the desired result is the unchanged wall clock.

Explicit [`java.sql.Time`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Time.html) targets retain the millisecond portion of the driver's local time, consistently across supported scalar and structured mapping paths. [`java.sql.Time`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Time.html) cannot represent sub-millisecond precision; use [`LocalTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/LocalTime.html) to retain finer fractions supplied by the driver.

SQLite `TIMESTAMP` text is parsed strictly and retains fractional seconds when the driver uses its default JDBC date string format. With that default configuration, explicit offsets are preserved for [`OffsetDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/OffsetDateTime.html), and [`Instant`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/Instant.html) preserves the instant they identify. Local date/time targets use the configured database time zone; text without an offset is interpreted in that zone. Explicit custom SQLite JDBC date string formats retain JDBC driver conversion semantics, including their validation and precision limits. For a [`java.time`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/package-summary.html) scalar result, that also covers a `TEXT` column and an expression over a `TIMESTAMP` column, such as `MAX(...)` or `COALESCE(...)`, which SQLite reports as text. The driver's lenient parse can roll an invalid date forward and ignore trailing text, including a fraction the pattern has no field for. A fraction field reads all of its digits as a whole number of milliseconds, whatever its width, so only three-digit fractions read correctly: under `.SSS`, `.1` reads as `.001` and `.123456` reads 2 minutes 3.456 seconds late. Records and JavaBeans read such text columns with the ISO-8601 rules described below, so they reject invalid text. Under a custom format, text in the exact form that Pyranid's own [`java.time`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/package-summary.html) binding writes (ISO-8601 with a `T`, nine fractional digits and, for instants, a trailing `Z`) is read as ISO-8601 by date and timestamp targets, and [`LocalTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/LocalTime.html), [`OffsetTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/OffsetTime.html) and [`java.sql.Time`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Time.html) reject it. In a column declared `DATE`, though, [`LocalDate`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/LocalDate.html), [`java.sql.Date`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Date.html), [`java.sql.Timestamp`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Timestamp.html) and [`java.util.Date`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Date.html) results, records and JavaBeans keep the driver's reading, as in 4.9. If the format could produce the same text for any value, time zone or locale, the driver reads existing rows. For example, under `yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSS` the driver reads the nine digits as milliseconds. Pyranid treats an uncertain format as a possible match and refuses new built-in timestamp bindings under that format. Pyranid judges the text by the reading connection's current format, not by who wrote it. So text of that form that Xerial wrote under another format, such as an earlier `yyyy-MM-dd'T'HH:mm:ss.SSSSSSSSS` configuration that stored milliseconds as nine digits, is read as ISO-8601 and comes back up to 999 ms early. Read such rows with the format that wrote them, or rewrite them, before changing formats. Numeric timestamp storage also retains JDBC driver semantics.

Starting in 4.9, SQLite's built-in temporal writes use [fixed fractional-width text](https://www.pyranid.com/docs/parameter-binding#supported-jdk-types). Earlier text remains readable, but reading does not normalize storage. Equality lookups, joins, `UNIQUE`/`ON CONFLICT` keys, `GROUP BY`/`DISTINCT`, optimistic-lock predicates, textual ordering and ranges can distinguish legacy and canonical strings representing the same value. A fetched value rebound with 4.9 can miss the legacy row. Choose local-wall-clock versus instant semantics per column and use the [tested migration recipe](docs/sqlite-timestamp-migration.md) before mixing formats. Instant writes normalize to UTC; store an original offset separately if required. No automatic data migration occurs.

Some JDBC drivers expose temporal columns as strings instead of JDBC temporal objects. For JavaBean and record mapping, Pyranid parses ISO-8601 strings and common JDBC timestamp strings such as `2020-01-02 03:04:05` when the target property or component is [`LocalDate`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/LocalDate.html), [`LocalTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/LocalTime.html), [`LocalDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/LocalDateTime.html), [`Instant`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/Instant.html), [`OffsetDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/OffsetDateTime.html), or [`ZonedDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/ZonedDateTime.html).

Pyranid preserves the fractional-second precision returned by your JDBC driver; it does not round or truncate [`Instant`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/Instant.html), [`OffsetDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/OffsetDateTime.html), or [`ZonedDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/ZonedDateTime.html) values to milliseconds. The maximum precision is still determined by the database column and driver (for example, PostgreSQL timestamps are stored at microsecond precision).

In 4.10.0, scalar results, record components and JavaBean properties with java.time targets use the same calendar and clock checks when reading temporal text, except where a custom SQLite JDBC date string format keeps the driver's conversion. Invalid values such as `2025-02-29`, `24:00` and `23:59:60` raise a mapping error. JDBC literals with single-digit fields, such as `2026-1-9` and `9:5:3`, are accepted.

For a `java.time` scalar read from text, PostgreSQL’s `infinity` and `-infinity` spellings and unsigned years with five or more digits such as `12026-11-29` fail to parse. Select a native temporal column to keep the driver’s infinity handling. MySQL and MariaDB zero-date text also fails, regardless of the driver’s `zeroDateTimeBehavior` setting. Legacy `Timestamp`, `java.sql.Date` and `java.util.Date` scalar targets can still use the driver’s lenient conversion on PostgreSQL and MariaDB, including rolling `2025-02-29` forward.

When offset-bearing timestamp text maps to `LocalDate`, conversion to the database time zone can change the day. Time-only text such as `10:15:30+02:00` maps to `LocalTime` as `10:15:30`. Use `OffsetTime` to retain the offset. A malformed timestamp offset for a `LocalDate` or `LocalDateTime` result can name the intermediate `OffsetDateTime` parser in its error message.

Date-only text maps to a [`LocalDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/LocalDateTime.html) at midnight. For [`Instant`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/Instant.html), [`OffsetDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/OffsetDateTime.html) and [`ZonedDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/ZonedDateTime.html), Pyranid interprets that start of day in the configured database time zone. Offset-bearing timestamp text mapped to [`LocalDate`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/LocalDate.html) or [`LocalDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/LocalDateTime.html) uses that zone to obtain the local fields. A [`ZonedDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/ZonedDateTime.html) read from offset-only text keeps the supplied offset. For example, `2026-11-29T10:15:30Z` keeps `Z` even with `America/New_York` configured. Use [`withZoneSameInstant(...)`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/ZonedDateTime.html#withZoneSameInstant(java.time.ZoneId)) when a specific region is required.

An ISO timestamp with an offset and region, such as `2026-11-29T10:15:30-05:00[America/New_York]`, can be read as [`Instant`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/Instant.html), [`OffsetDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/OffsetDateTime.html) or [`LocalDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/LocalDateTime.html). To extract the time from timestamp text, read a [`LocalDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/LocalDateTime.html) and call [`toLocalTime()`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/LocalDateTime.html#toLocalTime()). A direct [`LocalTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/LocalTime.html) projection expects time-only text.

Exact conversion of floating-point values to integral targets uses the integer represented by the JDBC number, including values beyond `2^53`.

### SQL Interval Mapping

[`SqlInterval`](https://javadoc.pyranid.com/com/pyranid/SqlInterval.html) maps native interval columns into independent signed total months, calendar days and a [`Duration`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/Duration.html) time part. Scalar fetches return the existing outer Optional; nullable record components and bean properties use SqlInterval itself:

```java
record Policy(String name, SqlInterval timeout) {}

SqlInterval timeout = database.query("SELECT timeout FROM policy WHERE name = :name")
  .bind("name", "webhooks")
  .fetchObject(SqlInterval.class).orElseThrow();
Duration elapsed = timeout.toDuration();
```

[`toDuration()`](https://javadoc.pyranid.com/com/pyranid/SqlInterval.html#toDuration()) succeeds only when months and calendar days are zero. [`toPeriod()`](https://javadoc.pyranid.com/com/pyranid/SqlInterval.html#toPeriod()) succeeds only when elapsed time is zero and normalizes total months into years/months. These are explicit conservative conversions: a subtraction result such as `3 days 02:00:00` remains representable but cannot become Duration automatically. For elapsed time between original instants, use [`Duration.between(startedAt, finishedAt)`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/Duration.html#between(java.time.temporal.Temporal,java.time.temporal.Temporal)). SQL calendar arithmetic and Java can resolve DST overlaps differently; adding months, days and time in Java is an application policy, not guaranteed database emulation.

PostgreSQL reads support all four IntervalStyle formats and the pinned driver's 16-byte binary interval representation without converting through PGInterval. Stored infinities fail. DuckDB text is parsed as a native interval. Oracle uses native YEAR-MONTH/ DAY-SECOND typed getters; DAY-SECOND's fixed 24-hour days become elapsed time. GENERIC support is driver-specific (HSQLDB tested) and requires positive interval-family metadata. Character/numeric columns are not guessed to contain intervals. Returned values beyond the int32 total-month/day representation fail; for example, Oracle can return a wider leading-year range. Database coercion that changes fields before the read is subject to the storage caveats in the binding contract.

Field-wise equality distinguishes one calendar day from 24 elapsed hours and one month from 30 days; SQL equality may not. There is no ordering or TemporalAmount implementation. Optional-valued row properties remain unsupported, and interval ARRAY/STRUCT conversion is not included.

Custom column mappers run first and receive guarded views of JDBC handles. Scalar interval values retain their driver representation. Under forced binary transfer, the pinned PostgreSQL driver can return a non-null PGInterval whose getValue() is null; hooks still receive that actual object. After a valid raw read falls back, the built-in interval target reads safely from the ResultSet, including decoding binary bytes. If a new interval plan also requires an incapable raw getter for a custom/native fan-out target, its failure is preserved; a non-NULL raw null is not fabricated into SQL NULL. Standalone Map/Object paths retain their driver representations and existing limitations. Handled custom outputs and LOB ownership/cleanup remain unchanged; SqlInterval itself holds no JDBC resource. Existing native Duration/Period properties and SQL NULLs retain their behavior; no automatic SQL-interval coercion to those types is added.

### SQL ARRAY and JSON Results

SQL ARRAY columns can be mapped to Java array targets such as [`String[]`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/String.html) or [`UUID[]`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/UUID.html). They can also be mapped to [`List<T>`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/List.html) or [`Set<T>`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Set.html) when Pyranid can see the generic element type from a Record component or JavaBean setter, for example `record Row(List<String> tags, Set<String> labels) {}` or `void setTags(Set<String> tags)`. Raw scalar [`List.class`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/List.html) and [`Set.class`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Set.html) targets are supported too, but the element type is whatever the JDBC driver returns because Java's [`Class<List>`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Class.html) and [`Class<Set>`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Class.html) tokens carry no generic type argument. [`Set`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Set.html) targets use insertion order from the SQL ARRAY and apply normal Set semantics, so duplicates collapse and multiple SQL `NULL` elements become one `null`.

Typed temporal arrays follow scalar time-zone rules at every nesting level. PostgreSQL `timetz` scalars and arrays mapped to [`OffsetTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/OffsetTime.html) preserve their original offset and fractional seconds. If a driver exposes only lossy legacy time values and cannot provide typed array elements, built-in temporal mapping fails instead of inventing an offset.

PostgreSQL `JSON`/`JSONB` values returned by supported PostgreSQL JDBC drivers as [`PGobject`](https://jdbc.postgresql.org/documentation/publicapi/org/postgresql/util/PGobject.html), and DuckDB `JSON` values returned as driver nodes, map to [`String`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/String.html) by default. Pyranid does not parse JSON into application objects; register a [`CustomColumnMapper`](https://javadoc.pyranid.com/com/pyranid/CustomColumnMapper.html) when you want to inflate JSON into your own type.

Text-backed vector columns such as pgvector, which supported PostgreSQL JDBC drivers surface as literals like `[0.1,0.2,0.3]`, map to `float[]` and `double[]` targets by parsing that literal. DuckDB fixed-size vector ARRAYs use Pyranid's SQL ARRAY conversion path. See the Vector section in Parameter Binding for the bind side.

### SQL STRUCT Results

On databases whose dialects surface SQL STRUCT columns as attribute-name-to-value maps - currently DuckDB - STRUCT values map onto Java records, recursively. Attribute names follow the same matching rules as result columns: `camelCase` components match `snake_case` attributes, and [`@DatabaseColumn`](https://javadoc.pyranid.com/com/pyranid/DatabaseColumn.html) aliases apply.

A mapper that casts a JDBC value or its metadata to a driver type, such as `DuckDBStruct` or `PGResultSetMetaData`, can now fail with `ClassCastException`. Use the built-in STRUCT-to-record or map mapping for DuckDB attributes, or request a typed raw connection for driver methods.

On Oracle, a non-null BFILE, OPAQUE or ANYTYPE value delivered by the driver can fail an entire built-in `Object`, map or record result. Project the fields you need in SQL, or read the vendor value inside `useRawConnection(OracleConnection.class, ...)`. Oracle ANYDATA can still be read, but its vendor object can indirectly expose the physical connection. Keep that object within trusted code. To write it back, use the typed raw connection or construct the ANYDATA value in SQL from a bound scalar.

Typed DuckDB STRUCT timestamp attributes follow the scalar time-zone rules: zone-less timestamps use the configured database time zone, while timezone-bearing timestamps preserve their instant. This applies to nested records and records inside arrays; raw [`Map`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Map.html) and [`Object`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Object.html) attributes retain native values.

```sql
CREATE TABLE employee (
  employee_id BIGINT PRIMARY KEY,
  person STRUCT(name VARCHAR, email_address VARCHAR),
  badges STRUCT(label VARCHAR, level INTEGER)[]
);
```

```java
public record Person(String name, String emailAddress) {}
public record Badge(String label, Integer level) {}
public record Employee(Long employeeId, Person person, List<Badge> badges) {}

// STRUCT columns become record components; STRUCT lists become record lists
List<Employee> employees = database.query("SELECT * FROM employee")
  .fetchList(Employee.class);

// A single-column STRUCT result maps directly to a record target...
Optional<Person> person = database.query("SELECT person FROM employee WHERE employee_id=:id")
  .bind("id", 1L)
  .fetchObject(Person.class);

// ...including STRUCT projections built in SQL (note the space after ':' - see SQL Parsing Rules)
Optional<Person> projected = database.query("""
  SELECT {'name': name, 'email_address': email_address} AS person
  FROM legacy_employee
  WHERE employee_id=:id
  """)
  .bind("id", 1L)
  .fetchObject(Person.class);
```

Nested STRUCTs map to nested records to any depth, and a record component typed [`Map<String, Object>`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Map.html) receives the attribute map itself. [`Map`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Map.html) row targets surface STRUCT values as plain insertion-ordered maps with no driver-specific types, including elements of top-level STRUCT/JSON list columns. Ordinary by-name row mapping always takes precedence: the single-column direct mapping applies only when no result column matches a record component. A `NULL` STRUCT maps to a `null` component (or an empty [`Optional`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Optional.html) for single-column fetches). Top-level row records - the single-column direct mapping included - are constructed via the configured [`InstanceProvider`](https://javadoc.pyranid.com/com/pyranid/InstanceProvider.html); nested records are constructed via their canonical constructors, and [`CustomColumnMapper`](https://javadoc.pyranid.com/com/pyranid/CustomColumnMapper.html) instances are not consulted for individual STRUCT attributes.

Map-valued record components and JavaBean properties also convert visible generic key/value types recursively. For example, `record Row(Map<String, Long> counts) {}` converts DuckDB integer values to [`Long`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Long.html), while [`Map<UUID, List<Long>>`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Map.html) converts both UUID keys and nested elements. This includes maps nested in arrays, lists or STRUCTs, and inherited generic setters. Nested generic collections use declared [`List<T>`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/List.html)/[`Set<T>`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Set.html) interfaces or arrays; typed concrete collection targets such as [`ArrayList<T>`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/ArrayList.html) require a custom mapper. Converted maps use insertion-ordered [`LinkedHashMap`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/LinkedHashMap.html) instances; [`Map`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Map.html), [`HashMap`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/HashMap.html) and [`LinkedHashMap`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/LinkedHashMap.html) property types are compatible. Targets requiring another implementation, such as [`SortedMap`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/SortedMap.html), [`EnumMap`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/EnumMap.html) or a custom map subclass, fail clearly; use a custom mapper for those policies. Null keys/values are retained, and distinct source keys that become equal after conversion cause a mapping error instead of losing an entry. DuckDB legacy Timestamp entries require readable MAP/STRUCT type declarations to distinguish local from zoned timestamps; ambiguous entries fail rather than guessing a zone.

By default, raw Map properties, [`Map<Object, Object>`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Map.html), and native [`Object`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Object.html) targets retain native value semantics. [`Query.mapRowType()`](https://javadoc.pyranid.com/com/pyranid/Query.html#mapRowType()) still maps a whole row by column labels; it does not supply a generic type token for a single MAP-valued column. A custom column mapper for the property still receives the original JDBC value and can override the built-in conversion.

### Custom Mapping

Fine-grained control of mapping is supported by registering [`CustomColumnMapper`](https://javadoc.pyranid.com/com/pyranid/CustomColumnMapper.html) instances.  For example, you might want to "inflate" a `JSONB` column into a Java type:

When multiple custom column mappers apply, Pyranid tries them in the order supplied. Returning [`MappingResult::fallback()`](https://javadoc.pyranid.com/com/pyranid/CustomColumnMapper.MappingResult.html#fallback()) lets the next applicable mapper run; if none handles the value, normal mapping continues.

In 4.9, [`TargetType.getArrayComponentType()`](https://javadoc.pyranid.com/com/pyranid/TargetType.html#getArrayComponentType()) preserves the declared generic component before falling back to its erased class: [`List<String>[]`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/List.html) exposes [`List<String>`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/List.html), and generic bounds/type variables remain visible to custom hooks. Code that intentionally needs erasure should use [`getRawClass()`](https://javadoc.pyranid.com/com/pyranid/TargetType.html#getRawClass()); do not assume the returned [`getType()`](https://javadoc.pyranid.com/com/pyranid/TargetType.html#getType()) is always a [`Class`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Class.html). Non-generic arrays retain their ordinary component shape.

When mapping JavaBeans or records, custom column mappers run against matched properties or components. Row-type custom mapping is for single-column results that represent the target value itself.

```java
// Your application-specific type
class MySpecialType {
  List<UUID> uuids;
  Currency currency;	 
}
```

Just add a [`CustomColumnMapper`](https://javadoc.pyranid.com/com/pyranid/CustomColumnMapper.html) that handles it:

```java
ResultSetMapper resultSetMapper = ResultSetMapper.withCustomColumnMappers(List.of(new CustomColumnMapper() {
  @NonNull
  @Override
  public Boolean appliesTo(@NonNull TargetType targetType) {
    // Can also apply to parameterized types, e.g.
    // targetType.matchesParameterizedType(List.class, UUID.class) for List<UUID>
    return targetType.matchesClass(MySpecialType.class);
  }

  @NonNull
  @Override
  public MappingResult map(
    @NonNull StatementContext<?> statementContext,
    @NonNull ResultSet resultSet,
    @NonNull Object resultSetValue,
    @NonNull TargetType targetType,
    @NonNull Integer columnIndex,
    @Nullable String columnLabel,
    @NonNull InstanceProvider instanceProvider
  ) {
    // Pull JSON String data from the ResultSet and inflate it
    String json = resultSetValue.toString();
    MySpecialType mySpecialType = GSON.fromJson(json, MySpecialType.class);

    // Or return MappingResult.fallback() to let the next applicable custom mapper run.
    // If none handles the value, Pyranid continues with normal mapping behavior.
    return MappingResult.of(mySpecialType);
  }
}))
.build();

// Construct your database with the custom mapper
Database database = Database.with(dataSource, DatabaseType.POSTGRESQL)
  .resultSetMapper(resultSetMapper)
  .build();
```

With the custom mapper in place, and a table like this...

```sql
CREATE TABLE row (
  row_id UUID PRIMARY KEY,
  my_special_type JSONB NOT NULL
);

INSERT INTO row (row_id, my_special_type) VALUES (
  'aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa',
  '
    {
      "uuids": ["bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"],
      "currency": "BRL"
    }
  '::jsonb
);
```

...your application code might look like this:

```java
// A ResultSet row with our special type as a column 
public record MyRow(UUID rowId, MySpecialType mySpecialType) {}

// Query for data
List<MyRow> rows = database.query("SELECT * FROM row")
  .fetchList(MyRow.class);

// Examine the first row of the ResultSet
MyRow myRow = rows.get(0);
// Our custom mapper has instantiated this for us
MySpecialType mySpecialType = myRow.mySpecialType();
// Prints contents of List<UUID>, as expected
out.println(mySpecialType.uuids);
// e.g. "Real brasileiro" for Brazilian Real
out.println(mySpecialType.currency.getDisplayName(Locale.forLanguageTag("pt-BR")));
```

Your [`CustomColumnMapper`](https://javadoc.pyranid.com/com/pyranid/CustomColumnMapper.html) also works for the single-column "Standard Type" scenario.

```java
// Pull back the column for a single row
Optional<MySpecialType> mySpecialType =
  database.query("SELECT my_special_type FROM row LIMIT 1")
    .fetchObject(MySpecialType.class);

// Pull back a list of just the column values 
List<MySpecialType> mySpecialTypes = 
  database.query("SELECT my_special_type FROM row")
    .fetchList(MySpecialType.class);
```

### Mapping a row with a lambda

In 4.10.0, pass a [`RowMapper<T>`](https://javadoc.pyranid.com/com/pyranid/RowMapper.html) to [`fetchObject`](https://javadoc.pyranid.com/com/pyranid/Query.html#fetchObject(com.pyranid.RowMapper)), [`fetchList`](https://javadoc.pyranid.com/com/pyranid/Query.html#fetchList(com.pyranid.RowMapper)), [`fetchStream`](https://javadoc.pyranid.com/com/pyranid/Query.html#fetchStream(com.pyranid.RowMapper,java.util.function.Function)), [`executeForObject`](https://javadoc.pyranid.com/com/pyranid/Query.html#executeForObject(com.pyranid.RowMapper)) or [`executeForList`](https://javadoc.pyranid.com/com/pyranid/Query.html#executeForList(com.pyranid.RowMapper)) for a projection specific to one query. [`row.as(Class)`](<https://javadoc.pyranid.com/com/pyranid/Row.html#as(java.lang.Class)>) uses the effective result-set mapper, including per-query configuration.

```java
public class DepartmentReports {
  public record NameCount(String name, Long total) {}

  public static List<Map.Entry<String, Long>> countsByDepartment(Database database) {
    return database.query("""
        SELECT department AS name, COUNT(*) AS total
        FROM employee GROUP BY department
        """)
      .fetchList(row -> row.as(NameCount.class)
        .map(item -> Map.entry(item.name(), item.total())));
  }
}
```

`row.resultSet()` gives a guarded view of the current JDBC row. It and its JDBC children expire when the mapper returns. `row.statementContext()` provides statement metadata. Read all needed values within the callback on its calling thread. Leave cursor movement and closure to Pyranid. An empty mapper result contributes a null element to a list or stream. A single-object fetch still checks for a second physical row. An ordinary runtime exception thrown by the mapper is available as the cause of a statement-level [`DatabaseException`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html) in all five terminals.

A mapper may return a subtype's `Optional` where the terminal's result type is a supertype, so `List<Vehicle> vehicles = query.fetchList(row -> row.as(Car.class))` compiles: [`RowMapper.map`](https://javadoc.pyranid.com/com/pyranid/RowMapper.html#map(com.pyranid.Row)) returns `Optional<? extends T>`. Transaction and raw connection callbacks work the same way.

### Per-Query Mapping and Binding

The [`ResultSetMapper`](https://javadoc.pyranid.com/com/pyranid/ResultSetMapper.html) and [`PreparedStatementBinder`](https://javadoc.pyranid.com/com/pyranid/PreparedStatementBinder.html) SPIs are normally configured database-wide at build time. They can also be overridden for a single query via [`Query::resultSetMapper(...)`](https://javadoc.pyranid.com/com/pyranid/Query.html#resultSetMapper(com.pyranid.ResultSetMapper)) and [`Query::preparedStatementBinder(...)`](https://javadoc.pyranid.com/com/pyranid/Query.html#preparedStatementBinder(com.pyranid.PreparedStatementBinder)); the same contracts apply per query.

To map an ad-hoc projection (a join, computed columns, a tuple) without defining a database-wide mapper, supply an implementation for that query. The methods on these SPIs are generic, so Java lambdas cannot implement them. An anonymous implementation keeps this customization local to the query:

```java
public record NameCount(String name, Long total) {}

List<NameCount> counts = database.query("""
  SELECT name, COUNT(*) AS total
  FROM employee
  GROUP BY name
  """)
  .resultSetMapper(new ResultSetMapper() {
    @Override
    public <T> Optional<T> map(
      StatementContext<T> ctx,
      ResultSet rs,
      Class<T> type,
      InstanceProvider ip
    ) throws SQLException {
      return Optional.of(type.cast(new NameCount(rs.getString(1), rs.getLong(2))));
    }
  })
  .fetchList(NameCount.class);
```

The override applies to every row this query maps - including [`Query::fetchStream(...)`](https://javadoc.pyranid.com/com/pyranid/Query.html#fetchStream(java.lang.Class,java.util.function.Function)) rows and DML-returning results - and to every parameter this query binds, including expanded IN-list elements and each batch group. Other queries on the same [`Database`](https://javadoc.pyranid.com/com/pyranid/Database.html) are unaffected; passing `null` restores the database-wide instance. Metrics, statement logging, and exception diagnostics behave identically with an override present.

Custom binders receive bound-ready raw values: [`SecureParameter`](https://javadoc.pyranid.com/com/pyranid/SecureParameter.html) and [`Optional`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Optional.html) wrappers are unwrapped by Pyranid *before* the binder is invoked, and `null` parameters never reach the binder (Pyranid binds them via [`PreparedStatement::setNull(...)`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/PreparedStatement.html#setNull(int,int)) even when an override is present).

## Parameter Binding

The out-of-the-box [`PreparedStatementBinder`](https://javadoc.pyranid.com/com/pyranid/PreparedStatementBinder.html) implementation supports binding common JDK types and generally "just works" as you would expect.

For example:

```java
UUID departmentId = ...;
Long accountId = ...;

List<Employee> employees = database.query("""
  SELECT *
  FROM employee
  WHERE department_id=:departmentId
""")
  .bind("departmentId", departmentId)
  .fetchList(Employee.class);

database.query("""
  INSERT INTO account_award (
    account_id, 
    award_type
  ) VALUES (:accountId, :awardType)
  """)
  .bind("accountId", accountId)
  .bind("awardType", AwardType.BIG)
  .execute();
```

### Statement settings

Common JDBC statement settings are available directly on [`Query`](https://javadoc.pyranid.com/com/pyranid/Query.html):

```java
List<Employee> employees = database.query("""
  SELECT *
  FROM employee
  WHERE department_id=:departmentId
  """)
  .bind("departmentId", departmentId)
  .queryTimeout(Duration.ofSeconds(10))
  .fetchSize(500)
  .maxRows(1_000)
  .fetchList(Employee.class);
```

Use [`Database.Builder::queryTimeout(...)`](https://javadoc.pyranid.com/com/pyranid/Database.Builder.html#queryTimeout(java.time.Duration)), [`Database.Builder::fetchSize(...)`](https://javadoc.pyranid.com/com/pyranid/Database.Builder.html#fetchSize(java.lang.Integer)), and [`Database.Builder::maxRows(...)`](https://javadoc.pyranid.com/com/pyranid/Database.Builder.html#maxRows(java.lang.Integer)) to configure database-wide defaults. Per-query settings override database defaults. [`Query::customize(...)`](https://javadoc.pyranid.com/com/pyranid/Query.html#customize(com.pyranid.PreparedStatementCustomizer)) runs after those settings, so it can override them, and before Pyranid binds parameters.

[`Query::queryTimeout(...)`](https://javadoc.pyranid.com/com/pyranid/Query.html#queryTimeout(java.time.Duration)) maps to JDBC [`Statement::setQueryTimeout(...)`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Statement.html#setQueryTimeout(int)). A statement captured in [`Query.customize(...)`](https://javadoc.pyranid.com/com/pyranid/Query.html#customize(com.pyranid.PreparedStatementCustomizer)) supports [`Statement.cancel()`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Statement.html#cancel()) from another thread while the statement is active, including while Pyranid closes its results, which some drivers do by reading the rest of a result that a stream stopped early. All other JDBC operations on that view expire when the customizer returns. Once Pyranid starts closing the statement, [`cancel()`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Statement.html#cancel()) on that view throws [`SQLException`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/SQLException.html) without reaching the driver, as JDBC specifies for a closed statement, so a watchdog that catches [`SQLException`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/SQLException.html) can safely fire after the statement finished. Another thread may also cancel a statement that a raw connection callback creates, until the callback calls its [`close()`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Statement.html#close()) or returns; see [Raw JDBC Connection Access](https://www.pyranid.com/docs/queries#raw-jdbc-connection-access).

[`Query::maxRows(...)`](https://javadoc.pyranid.com/com/pyranid/Query.html#maxRows(java.lang.Integer)) maps to JDBC [`Statement::setMaxRows(...)`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Statement.html#setMaxRows(int)) and is enforced by the driver. DuckDB's driver accepts but ignores it - use SQL `LIMIT` there.

### [`PreparedStatementCustomizer`](https://javadoc.pyranid.com/com/pyranid/PreparedStatementCustomizer.html)

If you need to tweak the JDBC [`PreparedStatement`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/PreparedStatement.html) before execution beyond built-in statement settings, use [`Query::customize(...)`](https://javadoc.pyranid.com/com/pyranid/Query.html#customize(com.pyranid.PreparedStatementCustomizer)).

A statement customizer sees the standard JDBC interface. For a driver-specific type, `isWrapperFor(...)` and `instanceof` both return `false`, so conditional vendor configuration can silently stop running after an upgrade. This affects per-statement settings such as pgjdbc’s `setPrepareThreshold` and Oracle’s `defineColumnType` and `setLobPrefetchSize`. To use those methods, create and execute the statement inside a typed raw connection callback.

```java
List<Employee> employees = database.query("""
  SELECT *
  FROM employee
  WHERE department_id=:departmentId
  """)
  .bind("departmentId", departmentId)
  .customize((statementContext, preparedStatement) -> {
    preparedStatement.setPoolable(false);
  })
  .fetchList(Employee.class);
```

### IN-list parameters

Use [`Parameters::inList(...)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#inList(java.util.Collection)) to expand values into a SQL `IN (...)` list.
This is useful for SQL `IN` lists:

```java
List<String> emails = List.of("a@example.com", "b@example.com");

List<Employee> employees = database.query("""
  SELECT *
  FROM employee
  WHERE email IN (:emails)
""")
  .bind("emails", Parameters.inList(emails))
  .fetchList(Employee.class);
```

Notes:
* Empty collections/arrays throw [`IllegalArgumentException`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/IllegalArgumentException.html).
* `null` elements and empty [`Optional`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Optional.html) elements throw [`IllegalArgumentException`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/IllegalArgumentException.html). SQL `IN` does not match `NULL`; use an explicit `IS NULL` predicate when null matching is required.
* Expansion is context-agnostic; using it outside of `IN (...)` is allowed but may produce invalid SQL.
* Raw [`Collection`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Collection.html)/array values are rejected; use [`Parameters::inList(...)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#inList(java.util.Collection)).
* Primitive arrays are supported via overloads (e.g. `int[]`, `long[]`).
* If you want SQL ARRAY binding, use [`Parameters::sqlArrayOf(...)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#sqlArrayOf(java.lang.String,java.util.List)).
* If you want to bind a typed collection via a custom binder, use [`Parameters::listOf(...)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#listOf(java.lang.Class,java.util.List)) / [`Parameters::setOf(...)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#setOf(java.lang.Class,java.util.Set)).
* If you want to bind a typed array via a custom binder, use [`Parameters::arrayOf(Class, ...)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#arrayOf(java.lang.Class,java.lang.Object)).

Java enum parameters use [`name()`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Enum.html#name()) and bind as text by default. PostgreSQL native ENUM columns need an explicit parameter cast; see the [native ENUM recipe](https://www.pyranid.com/docs/database-specific-recipes#bind-native-enum-values). For MySQL/MariaDB `BINARY(16)` UUID columns, use matching binary conversions on writes and predicates and respect byte order on reads; see the [UUID storage recipe](https://www.pyranid.com/docs/database-specific-recipes#store-uuids-in-text-or-binary-columns).

For PostgreSQL tenant context and bulk IDs, see the tested [transaction-local tenant recipe](https://www.pyranid.com/docs/database-specific-recipes#set-transaction-local-tenant-context) and [bulk insert recipes](https://www.pyranid.com/docs/database-specific-recipes#retrieve-ids-from-bulk-inserts). Tenant settings must be initialized inside the physical transaction performing the work, including every retry attempt; returned IDs alone do not prove commit.

Additional tested recipes cover [fixed-time intervals and Duration](https://www.pyranid.com/docs/database-specific-recipes#store-fixed-elapsed-intervals-as-duration), [CALL OUT parameters](https://www.pyranid.com/docs/database-specific-recipes#call-procedures-with-out-parameters), [transaction-scoped refcursors](https://www.pyranid.com/docs/database-specific-recipes#fetch-a-refcursor-within-its-transaction), and [lists of complete SQL commands](https://www.pyranid.com/docs/database-specific-recipes#execute-a-list-of-complete-commands). [`Query`](https://javadoc.pyranid.com/com/pyranid/Query.html) is not a script runner; on SQLite a multi-statement query string executes only its first statement. For mapping extensions, see [bean hooks, record construction and immutable projections](https://www.pyranid.com/docs/resultset-mapping#run-a-bean-hook-after-mapping).


### Supported Primitives

* [`Byte`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Byte.html)
* [`Short`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Short.html)
* [`Integer`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Integer.html)
* [`Long`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Long.html)
* [`Float`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Float.html)
* [`Double`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Double.html)
* [`Boolean`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Boolean.html)
* [`Character`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Character.html)
* [`String`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/String.html)
* [`byte[]`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Byte.html)

### Supported JDK Types

* [`Enum<E>`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Enum.html)
* [`UUID`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/UUID.html)
* [`BigDecimal`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/math/BigDecimal.html)
* [`BigInteger`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/math/BigInteger.html)
* [`Date`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Date.html)
* [`Instant`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/Instant.html)
* [`LocalDate`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/LocalDate.html)
* [`LocalTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/LocalTime.html)
* [`LocalDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/LocalDateTime.html)
* [`OffsetTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/OffsetTime.html)
* [`OffsetDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/OffsetDateTime.html)
* [`ZonedDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/ZonedDateTime.html)
* [`Year`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/Year.html) (bound as `INTEGER`)
* [`YearMonth`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/YearMonth.html) (bound as its ISO-8601 string form, e.g. `2027-12`)
* [`java.sql.Timestamp`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Timestamp.html)
* [`java.sql.Date`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Date.html)
* [`java.sql.Time`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Time.html)
* [`ZoneId`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/ZoneId.html)
* [`TimeZone`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/TimeZone.html)
* [`Locale`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Locale.html) (IETF BCP 47 "language tag" format)
* [`Currency`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Currency.html)

[`Character`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Character.html) parameters bind as single-character text, including characters expanded by [`Parameters.inList(char[])`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#inList(char[])). Custom binders receive the original Character before default normalization. The same normalization applies to built-in SQL ARRAY elements and STRUCT attributes.

DuckDB decimal parameters with negative scale, such as [`new BigDecimal("1000").stripTrailingZeros()`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/math/BigDecimal.html#stripTrailingZeros()), bind through an exact scale-zero representation. Other dialects retain their decimal representation. DuckDB's current JDBC decimal representation must have precision and nonnegative scale no greater than [38](https://duckdb.org/docs/current/sql/data_types/numeric) after normalization. Unsupported representations fail before binding, avoiding the driver's silent SQL NULL behavior. This bound concerns the supplied representation: excess trailing zeros can exceed it even when the mathematical value could fit. Canonicalize with [`stripTrailingZeros()`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/math/BigDecimal.html#stripTrailingZeros()) when appropriate, or provide a custom binder for another representation. Custom binders receive the original value; caller-owned values and arrays are not modified.

Oracle UUID parameters use canonical 36-character text when parameter metadata identifies a character target (`CHAR`, `VARCHAR2`, `NCHAR`, `NVARCHAR2`, or a character LOB). Binary targets such as `RAW(16)`, and targets whose metadata is unavailable or inconclusive, retain the 16-byte UUID representation. For text storage with unknown metadata, bind `uuid.toString()` explicitly or provide a custom UUID binder. Custom binders receive the original UUID before default normalization. Existing 32-hex-digit character rows need an application migration to canonical UUID text, including referencing keys, or `WHERE id = :uuid` can stop matching. Widen `CHAR(32)`/`VARCHAR2(32)` columns before 36-character inserts to avoid `ORA-12899`; audit duplicate/case collisions and constraints as part of the migration. This change does not rewrite stored data.

Temporal binding uses JDBC [`ParameterMetaData`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/ParameterMetaData.html) when available to distinguish `TIMESTAMP` from `TIMESTAMP WITH TIME ZONE` targets. For known zone-less `TIMESTAMP` targets, Pyranid converts [`Instant`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/Instant.html) and [`OffsetDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/OffsetDateTime.html) parameters through [`Database.Builder::timeZone(...)`](https://javadoc.pyranid.com/com/pyranid/Database.Builder.html#timeZone(java.time.ZoneId)) and binds the resulting local timestamp. For known `TIMESTAMP WITH TIME ZONE` targets, Pyranid binds them as time-zone-aware timestamps. [`ZonedDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/ZonedDateTime.html) parameters are normalized to [`OffsetDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/OffsetDateTime.html) first and follow the same rules.

If parameter metadata is unavailable or identifies neither timestamp kind, [`Instant`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/Instant.html) and [`OffsetDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/OffsetDateTime.html) generally default to [`TIMESTAMP_WITH_TIME_ZONE`](https://javadoc.pyranid.com/com/pyranid/AmbiguousTimestampBindingStrategy.html#TIMESTAMP_WITH_TIME_ZONE). MySQL and MariaDB instead bind the local timestamp in [`Database.timeZone`](https://javadoc.pyranid.com/com/pyranid/Database.html#getTimeZone()), including with missing or generic parameter metadata. Their timestamp types do not carry an offset. For other drivers with ambiguous zone-less targets, configure [`Database.Builder::ambiguousTimestampBindingStrategy(TIMESTAMP_WITHOUT_TIME_ZONE)`](https://javadoc.pyranid.com/com/pyranid/Database.Builder.html#ambiguousTimestampBindingStrategy(com.pyranid.AmbiguousTimestampBindingStrategy)). That option also applies when metadata reports another type such as `VARCHAR` or `DATE`; positive `TIMESTAMP WITH TIME ZONE` metadata retains precedence.

Oracle's recognized internal metadata-parser NPE is a stricter case: if it removes identifying temporal target metadata, Pyranid refuses nonnull temporal binding instead of guessing and silently changing the stored instant. This also applies after an earlier NULL triggered the parser fallback, and to local dates/date-times and legacy temporal values after normalization. A timestamp type code obtained before a type-name failure remains sufficient. Use a cast matching the actual target column, such as `SELECT CAST(:at AS TIMESTAMP(9)) FROM dual` or `CAST(:at AS TIMESTAMP(9) WITH TIME ZONE)`, or a custom binder that selects the intended JDBC type. Changing the ambiguous strategy alone does not bypass this parser-failure check. Plain NULL and interval-zero behavior is described below.

Oracle `MERGE` can instead report ordinary unsupported or nonidentifying metadata, which retains the ambiguous strategy contract. For a known zone-less target, explicitly select `TIMESTAMP_WITHOUT_TIME_ZONE` or cast the parameter to the target timestamp family. The default zoned strategy is appropriate for zoned targets; Oracle's implicit conversion from a zoned bind into a zone-less column can preserve the input wall clock instead of the local timestamp in [`Database.timeZone`](https://javadoc.pyranid.com/com/pyranid/Database.html#getTimeZone()). Regressions verify the explicit strategies and casts using server-rendered wall-clock fields and UTC instants.

MySQL Connector/J’s [`connectionTimeZone`](https://dev.mysql.com/doc/connector-j/en/connector-j-time-instants.html) is separate from [`Database.timeZone`](https://javadoc.pyranid.com/com/pyranid/Database.html#getTimeZone()), whose default is the JVM zone. Setting the connection to UTC does not change a Database left at a non-UTC JVM default. Set [`Database.timeZone`](https://javadoc.pyranid.com/com/pyranid/Database.html#getTimeZone()) explicitly for the wall-clock policy used by the actual connection/session; `forceConnectionTimeZoneToSession=false` does not itself align the server session. Direct JDBC temporal getters and custom/raw work can also use the driver’s conversion settings. [MariaDB Connector/J](https://mariadb.com/docs/connectors/mariadb-connector-j/about-mariadb-connector-j) has version-specific time-zone options and defaults; configure the actual driver/session rather than assuming identical behavior.

Live regressions with MySQL Connector/J 26.10.0 and MariaDB Connector/J 4.0.0 cover client/server prepared statements, a New York JVM default, UTC sessions, and driver `connectionTimeZone` set to Los Angeles or UTC (`forceConnectionTimeZoneToSession=false`, `preserveInstants=true`). Explicit `Database.timeZone=UTC` preserves typed temporal round trips and the server’s `UNIX_TIMESTAMP`; raw JDBC `getTimestamp` follows the driver zone. Leaving Database at its New York default can still round-trip an [`Instant`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/Instant.html) while storing a server instant four hours early for a July value. Check the stored instant as well as Java round trips when qualifying your configuration.

[`LocalDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/LocalDateTime.html) and [`LocalDate`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/LocalDate.html) parameters use [`Database.timeZone`](https://javadoc.pyranid.com/com/pyranid/Database.html#getTimeZone()) when metadata identifies a zoned timestamp target. A date starts at the beginning of that day in the configured zone. Java's normal zone rules apply: gaps advance to a valid time, and overlaps select the earlier offset. When metadata cannot identify a zoned target, local inputs retain their local JDBC representation; keep the connection/session time zone consistent with [`Database.timeZone`](https://javadoc.pyranid.com/com/pyranid/Database.html#getTimeZone()) when the database must infer a zone.

[`java.sql.Timestamp`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Timestamp.html) parameters represent an instant and follow the same rules as [`Instant`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/Instant.html); use [`LocalDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/LocalDateTime.html) for a wall-clock value. [`java.sql.Time`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Time.html) parameters retain their millisecond fraction when converted to [`LocalTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/LocalTime.html). Oracle binds [`LocalTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/LocalTime.html) through its native, untyped JDBC path, preserving its clock and available fractional precision. SQL Server binds [`LocalTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/LocalTime.html) as ISO time text to avoid the driver's default `sendTimeAsDatetime` conversion; the target column still determines precision, up to seven fractional digits for `TIME`.

SQLite writes instant-bearing values as UTC text with nine fractional digits, such as `2024-01-02T03:04:05.000000000Z`. [`LocalDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/LocalDateTime.html), including an instant converted by `TIMESTAMP_WITHOUT_TIME_ZONE`, uses local text with nine fractional digits and no offset. For years `0000`–`9999`, these consistent formats preserve textual ordering within each representation; signed or expanded years do not have that guarantee. Older formats remain readable, but equality, uniqueness and optimistic-lock matches can fail across old and new strings for the same timestamp; joins, grouping and range/order behavior are affected too. UTC normalization also loses the original offset. Choose one representation per column and follow the [tested SQLite migration recipe](https://www.pyranid.com/docs/database-specific-recipes#migrate-sq-lite-timestamp-text-for-4-9), including collision checks, before mixing formats. Pyranid does not migrate stored values automatically.

Starting in 4.10.0, if the writing connection’s SQLite `date_string_format` could produce Pyranid’s nine-digit timestamp text, the built-in binder raises `DatabaseException` with the format and parameter. The affected types are `LocalDateTime`, `Instant`, `OffsetDateTime`, `ZonedDateTime`, `java.sql.Timestamp` and `java.util.Date`. The check requires the writing connection to expose Xerial’s configured format. With a wrapper that hides it, choose a distinguishable format or a custom binder that writes the representation your readers expect.

For SQL Server legacy `DATETIME` columns, configure [`datetimeParameterType=datetime`](https://learn.microsoft.com/en-us/sql/connect/jdbc/setting-the-connection-properties?view=sql-server-ver17#datetimeparametertype) in the JDBC URL or DataSource. The driver's default `datetime2` parameter type can make a fetched `DATETIME` value fail an equality predicate, causing an optimistic-lock update to affect zero rows. This connection setting also applies to other date/timestamp parameters and can reduce their precision; choose connections and column types accordingly.

### SQL Interval Binding

[`SqlInterval`](https://javadoc.pyranid.com/com/pyranid/SqlInterval.html) represents independent signed total months, calendar days and elapsed time. It does not assume a month is 30 days or a calendar day is 24 hours:

```java
SqlInterval elapsed = SqlInterval.of(Duration.ofDays(3)); // 72 elapsed hours
SqlInterval calendar = SqlInterval.of(Period.ofDays(3));  // 3 calendar days
SqlInterval mixed = SqlInterval.of(Period.ofMonths(1), Duration.ofHours(2));

database.query("UPDATE policy SET timeout = :timeout WHERE name = :name")
  .bind("timeout", SqlInterval.of(Duration.ofMinutes(90)))
  .bind("name", "webhooks").execute();
```

| Database | Built-in representation and limits |
| --- | --- |
| PostgreSQL | Typed native interval; preserves independent months/days/time through unrestricted targets. Time must fit an exact signed 64-bit number of microseconds. Sub-microsecond input, overflow and the two reserved infinity field combinations fail before binding. |
| DuckDB | Interval text accepted by native interval targets, with the same microsecond/range limits. Use `CAST(:value AS INTERVAL)` for operator expressions; some contexts cannot infer an interval from its bound string. |
| Oracle | Calendar-month-only values bind as YEAR TO MONTH; elapsed-time-only values use an exactly constructed driver-native DAY TO SECOND value. This avoids the pinned driver's direct Duration setter losing subsecond fractions or their signs. Nonzero calendar days and mixed months/time fail rather than being reinterpreted; supported nanoseconds are retained before column coercion. |
| GENERIC | Driver-specific native Period/Duration support using the same family split; HSQLDB is tested. JDBC 4.2 compliance alone does not establish interval support. |
| MySQL, MariaDB, SQL Server, SQLite | No native interval type; the default binder rejects SqlInterval. Choose an explicit representation through a custom binder. |

[`SqlInterval.ZERO`](https://javadoc.pyranid.com/com/pyranid/SqlInterval.html#ZERO) is the same value whichever factory created it, and so is any computed zero such as [`SqlInterval.of(Duration.between(start, start))`](https://javadoc.pyranid.com/com/pyranid/SqlInterval.html#of(java.time.Duration)). Oracle/GENERIC need recognizable parameter metadata to select YEAR TO MONTH versus DAY TO SECOND for zero. Missing, ambiguous or conflicting family metadata fails; Pyranid does not guess, and does not try a write with each type. An explicit SQL cast can help expose the target family but is not a universal conversion between families. PostgreSQL interval values, including zero, need no interval parameter describe; mixing them with other metadata-dependent values retains the shared protected snapshot. DuckDB also binds zero without metadata.

On Oracle (observed with ojdbc11 23.26), the driver reports the interval family when the parameter is assigned or compared directly to an interval column: `INSERT … VALUES`, `UPDATE … SET col = :v`, and comparisons such as `WHERE col = :v`, `BETWEEN` or `CASE`. Zero fails in uncast expressions such as `SYSTIMESTAMP + :v`, `COALESCE(col, :v)` and `SELECT :v FROM dual`; in uncast `MERGE`, both in a `USING` subquery and in `UPDATE SET col = :v`; in PL/SQL blocks; and in uncast `INSERT … SELECT`, where family metadata is unavailable. Pyranid recognizes the tested driver's internal metadata-parser NPE during type/name lookup as unavailable optional metadata, including its stackless fast-throw form on native Oracle metadata: plain NULL binding can use its existing fallback, while zero reports the interval-family error. Other runtime failures retain their normal failure behavior. Nonzero values bind in all of these, so a statement can pass tests with nonzero data and fail when a computed value is zero.

A matching explicit cast exposes the family in the tested SELECT, timestamp arithmetic, COALESCE, INSERT SELECT, MERGE USING and MERGE UPDATE shapes: use `INTERVAL YEAR TO MONTH` or `INTERVAL DAY TO SECOND` to match the actual target. For example:

```java
Optional<SqlInterval> zero = database.query("SELECT CAST(:amount AS INTERVAL DAY TO SECOND) FROM dual")
  .bind("amount", SqlInterval.ZERO)
  .fetchObject(SqlInterval.class);
```

Casts select metadata and remain subject to SQL coercion; they are not a universal conversion between families or a guarantee for PL/SQL. A DAY-SECOND cast assigned to a YEAR-MONTH column still fails with ORA-00932. For unsupported shapes, register a binder that selects the family your schema uses:

```java
// Binds SqlInterval.ZERO as DAY TO SECOND. Every other value falls back to Pyranid's built-in binding.
// Use Period.ZERO instead if your zero intervals target INTERVAL YEAR TO MONTH.
final class DaySecondZeroBinder implements CustomParameterBinder {
  @Override
  public Boolean appliesTo(TargetType targetType) {
    return targetType.matchesClass(SqlInterval.class);
  }

  @Override
  public BindingResult bind(StatementContext<?> context, PreparedStatement statement,
                            Integer index, Object parameter) throws SQLException {
    if (!SqlInterval.ZERO.equals(parameter)) return BindingResult.fallback();
    statement.setObject(index, Duration.ZERO);
    return BindingResult.handled();
  }
}

Database database = Database.with(dataSource, DatabaseType.ORACLE)
  .preparedStatementBinder(PreparedStatementBinder.withCustomParameterBinders(List.of(new DaySecondZeroBinder())))
  .build();
```

A zero of the wrong family is never stored silently: Oracle rejects it with ORA-00932. HSQLDB 2.7.4 supports direct interval-column targets, but bare `SELECT :v` and a MERGE USING bind report VARCHAR metadata and reject interval binding/mapping. Explicit matching-family casts are tested alternatives; zero and nonzero values both need appropriate target metadata on the generic path.

Nonzero Oracle/GENERIC values select their native family from their fields. Cached metadata rejects them only when it positively identifies the opposite interval family; an enclosing expression's TIMESTAMP metadata must not reject an interval input. Reads and zero-family selection still require unambiguous interval metadata.

Oracle also has a separate, pre-existing untyped-NULL limitation in expressions such as `SYSTIMESTAMP + :v`: the driver reports TIMESTAMP WITH TIME ZONE, so the default NULL binder supplies a datetime NULL and Oracle rejects the addition with ORA-30087. This also occurs with plain Duration batches on 4.8.0. If such an interval parameter can be SQL NULL, use a [`TypedParameter`](https://javadoc.pyranid.com/com/pyranid/TypedParameter.html) with a [`CustomParameterBinder.bindNull`](https://javadoc.pyranid.com/com/pyranid/CustomParameterBinder.html#bindNull(com.pyranid.StatementContext,java.sql.PreparedStatement,java.lang.Integer,com.pyranid.TargetType,java.lang.Integer)) that explicitly selects the schema's family ([`PreparedStatement.setNull(index, -104)`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/PreparedStatement.html#setNull(int,int)) for Oracle DAY TO SECOND, or `-103` for YEAR TO MONTH). Return [`fallback()`](https://javadoc.pyranid.com/com/pyranid/CustomParameterBinder.BindingResult.html#fallback()) for nonzero values to retain built-in exact interval binding. The zero-only binder above does not handle SQL NULL.

A bind/read [`equals`](https://javadoc.pyranid.com/com/pyranid/SqlInterval.html#equals(java.lang.Object)) round trip requires the target's field qualifier, precision and SQL coercions to preserve the fields. Restricted PostgreSQL interval columns can drop fields; Oracle can round fractions, and HSQLDB can truncate them. HSQLDB 2.7.4 also wraps some enormous YEAR(9) literals in the server before JDBC reads them; a wide declared year field is not an exactness guarantee. SQL normalization and triggers can change storage too. Pyranid preserves the stored value on read and does not promise to detect every column coercion.

Existing plain Duration/Period driver pass-through and custom binders remain unchanged. The new type does not make that pass-through portable. Custom binders receive the original SqlInterval before built-in handling; whole-container custom overrides retain their precedence. Built-in SQL ARRAY elements and STRUCT attributes of SqlInterval are outside this release's scope and fail clearly. Plain nulls follow the existing null-binding path rather than the non-null zero-family rule.

### Special Parameters

Special support is provided for secure diagnostics wrappers, IN-list, JSON/JSONB, vector, SQL ARRAY, and SQL STRUCT parameters.

#### JSON/JSONB

Useful for storing "stringified" JSON data by taking advantage of the DBMS' native JSON storage facilities, if available (for example, PostgreSQL `JSONB`, MySQL/MariaDB `JSON`, DuckDB `JSON`, SQLite JSON text, SQL Server `nvarchar` + `ISJSON`, or Oracle `JSON`/`CLOB` columns).

Supported methods:

* [`Parameters::json(String)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#json(java.lang.String))
* [`Parameters::json(String, BindingPreference)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#json(java.lang.String,com.pyranid.JsonParameter.BindingPreference))

You might create a JSONB storage table...

```sql
CREATE TABLE example (
  example_id UUID PRIMARY KEY DEFAULT uuid_generate_v4(),
  data JSONB NOT NULL
);
```

...and write JSON to it:

```java
String json = "{\"testing\": 123}";

database.query("INSERT INTO example (data) VALUES (:data)")
  .bind("data", Parameters.json(json))
  .execute();
```

By default, Pyranid prefers the database's native JSON parameter type when available and otherwise binds a text representation. On PostgreSQL, the default preference binds as `jsonb`; [`BindingPreference.TEXT`](https://javadoc.pyranid.com/com/pyranid/JsonParameter.BindingPreference.html#TEXT) binds as `json`. MySQL-family databases bind JSON as text.

To request text JSON parameter binding, specify a binding preference like this:

```java
database.query("INSERT INTO example (data) VALUES (:data)")
  .bind("data", Parameters.json(json, BindingPreference.TEXT))
  .execute();
```

The binding preference controls the parameter representation, not the table's column type. The example's `JSONB` column still normalizes JSON when `TEXT` is selected. To preserve original JSON formatting on PostgreSQL, use a `json` or text column with appropriate text binding; other databases have their own JSON storage rules.

#### Vector

Useful for storing vector embeddings, often used for Artificial Intelligence tasks - [`pgvector`](https://github.com/pgvector/pgvector) columns on PostgreSQL and fixed-size `FLOAT[n]`/`DOUBLE[n]` ARRAY columns on DuckDB. Currently supported for PostgreSQL and DuckDB.

Supported methods:

* [`Parameters::vectorOfDoubles(double[])`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#vectorOfDoubles(double%5B%5D))
* [`Parameters::vectorOfDoubles(List<Double>)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#vectorOfDoubles(java.util.List))
* [`Parameters::vectorOfFloats(float[])`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#vectorOfFloats(float%5B%5D))
* [`Parameters::vectorOfFloats(List<Float>)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#vectorOfFloats(java.util.List))
* [`Parameters::vectorOfBigDecimals(List<BigDecimal>)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#vectorOfBigDecimals(java.util.List))

You might create a vector storage table...

```sql
CREATE TABLE vector_embedding (
  vector_embedding_id UUID DEFAULT uuid_generate_v4() PRIMARY KEY,
  embedding VECTOR(1536) NOT NULL,
  content TEXT NOT NULL
);
```

...and write vector data to it:

```java
double[] embedding = ...;
String content = "...";

database.query("INSERT INTO vector_embedding (embedding, content) VALUES (:embedding, :content)")
  .bind("embedding", Parameters.vectorOfDoubles(embedding))
  .bind("content", content)
  .execute();
```

Vector columns also read back into `float[]` and `double[]` targets - Pyranid parses the vector literal (e.g. `[0.1,0.2,0.3]`) that drivers surface for vector columns:

```java
public record Document(Long documentId, float[] embedding) {}

Optional<Document> document = database.query("""
  SELECT document_id, embedding
  FROM vector_embedding
  ORDER BY embedding <-> :query
  LIMIT 1
  """)
  .bind("query", Parameters.vectorOfFloats(queryEmbedding))
  .fetchObject(Document.class);
```

On DuckDB, vectors bind to fixed-size ARRAY columns and read back as `float[]`/`double[]` targets. `INSERT` needs no cast, but comparison functions like [`array_cosine_distance`](https://duckdb.org/docs/stable/sql/functions/array.html) require an explicit cast of the bound parameter to the fixed-size ARRAY type:

```sql
CREATE TABLE vector_embedding (
  vector_embedding_id BIGINT PRIMARY KEY,
  embedding FLOAT[1536] NOT NULL,
  content TEXT NOT NULL
);
```

```java
Optional<Document> mostSimilarDocument = database.query("""
  SELECT *
  FROM vector_embedding
  ORDER BY array_cosine_distance(embedding, CAST(:query AS FLOAT[1536]))
  LIMIT 1
  """)
  .bind("query", Parameters.vectorOfFloats(queryEmbedding))
  .fetchObject(Document.class);
```

#### SQL ARRAY

In 4.10.0, use [`Parameters.sqlArrayOf("text", String.class, tags)`](<https://javadoc.pyranid.com/com/pyranid/Parameters.html#sqlArrayOf(java.lang.String,java.lang.Class,java.util.List)>) when a custom binder needs a runtime [`String[]`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/String.html). The two-argument list factory copies every non-null list into an [`Object[]`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Object.html), including a list of strings. The class-token overload returns the declared array type even for empty and all-null lists. Use [`getElementList()`](<https://javadoc.pyranid.com/com/pyranid/SqlArrayParameter.html#getElementList()>) for type-safe inspection across all factories. Its optional distinguishes SQL NULL from an empty array, and its list may contain null elements.

Built-in SQL ARRAY binding uses JDBC `Connection.createArrayOf(...)`. PostgreSQL and DuckDB support ordinary one-dimensional arrays, including DuckDB `LIST` and fixed-size `ARRAY` columns. On MySQL, MariaDB, SQLite, SQL Server and Oracle, the built-in SQL ARRAY binder throws `DatabaseException`. Use IN-list expansion or JSON when the query accepts those representations.

Supported methods:

* [`Parameters::sqlArrayOf(String, E[])`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#sqlArrayOf(java.lang.String,E%5B%5D))
* [`Parameters::sqlArrayOf(String, List<E>)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#sqlArrayOf(java.lang.String,java.util.List))
* [`Parameters::sqlArrayOf(String, Class<E>, List<? extends E>)`](<https://javadoc.pyranid.com/com/pyranid/Parameters.html#sqlArrayOf(java.lang.String,java.lang.Class,java.util.List)>)

You might create a table with some array columns...

```sql
CREATE TABLE product (
  product_id UUID DEFAULT uuid_generate_v4() PRIMARY KEY,
  name TEXT NOT NULL,
  vendor_flags INTEGER[] NOT NULL,
  tags VARCHAR[]
);
```

...and write array data to it:

```java
String name = "...";
Integer[] vendorFlags = { 1, 2, 3 };
List<String> tags = List.of("alpha", "beta");

database.query("""
  INSERT INTO product (
    name,
    vendor_flags,
    tags
  ) VALUES (:name, :vendorFlags, :tags)
""")
  .bind("name", name)
  .bind("vendorFlags", Parameters.sqlArrayOf("INTEGER", vendorFlags))
  .bind("tags", Parameters.sqlArrayOf("VARCHAR", tags))
  .execute();
```

Pyranid recursively materializes nested [`SqlArrayParameter`](https://javadoc.pyranid.com/com/pyranid/SqlArrayParameter.html) values. DuckDB supports multidimensional binding; other JDBC drivers may impose different element-type or nesting rules. Represent each dimension with its own [`Parameters::sqlArrayOf(...)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#sqlArrayOf(java.lang.String,java.util.List)), and make each containing level's [`SqlArrayParameter::getBaseTypeName()`](https://javadoc.pyranid.com/com/pyranid/SqlArrayParameter.html#getBaseTypeName()) name its element type. For example, the outer array below has `VARCHAR[]` elements and each inner array has `VARCHAR` elements:

```java
SqlArrayParameter<SqlArrayParameter<String>> matrix = Parameters.sqlArrayOf(
  "VARCHAR[]",
  List.of(
    Parameters.sqlArrayOf("VARCHAR", List.of("a", "b")),
    Parameters.sqlArrayOf("VARCHAR", List.of("c", "d"))));
```

For DuckDB elements represented by [`Instant`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/Instant.html), [`OffsetDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/OffsetDateTime.html), [`ZonedDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/ZonedDateTime.html), [`java.sql.Timestamp`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Timestamp.html), or [`java.util.Date`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Date.html), use an explicit `TIMESTAMP` or `TIMESTAMPTZ` base type. Pyranid uses it to apply the intended timestamp and configured [`Database.Builder::timeZone(...)`](https://javadoc.pyranid.com/com/pyranid/Database.Builder.html#timeZone(java.time.ZoneId)) semantics. A named DuckDB type alias does not expose its underlying timestamp type through this binding path, so Pyranid fails fast for these instant-bearing values instead of guessing.

For a SQL Server table-valued parameter, set the table type name on a populated `SQLServerDataTable`, for example `table.setTvpName("dbo.IdList")`, and bind the table with `.bind("ids", table)` or call `ps.setObject(index, table)` in a custom binder. A binder cannot unwrap its guarded statement to call `setStructured(...)`. For an Oracle named collection, run `useRawConnection(OracleConnection.class, …)` inside `database.transaction(...)`. Create the array with `connection.createOracleArray(...)`, execute the query in that callback on the same transaction connection, and call `array.free()` in a `finally` block. A query that accepts JSON can use `Parameters.json(...)` instead.

To match `Parameters.sqlArrayOf(...)` in a custom binder, use `SqlArrayParameter.class.isAssignableFrom(targetType.getRawClass())`. The factories return an implementation of `SqlArrayParameter`, so the exact-class check `targetType.matchesClass(SqlArrayParameter.class)` returns false.

#### SQL STRUCT

[`Parameters::sqlStructOf(...)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#sqlStructOf(java.lang.String,java.util.List)) binds positional attributes through JDBC [`Connection::createStruct(...)`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Connection.html#createStruct(java.lang.String,java.lang.Object%5B%5D)). SQL STRUCT binding is currently supported for DuckDB; other dialects fail fast rather than passing a driver-specific wrapper to JDBC.

Supported methods:

* [`Parameters::sqlStructOf(String, List<?>)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#sqlStructOf(java.lang.String,java.util.List))
* [`Parameters::sqlStructOf(String, Object[])`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#sqlStructOf(java.lang.String,java.lang.Object%5B%5D))

The type name is database-specific. DuckDB accepts the complete inline STRUCT declaration, and values must appear in the same order as its attributes:

```sql
CREATE TABLE person (
  person_id BIGINT PRIMARY KEY,
  details STRUCT(name VARCHAR, age INTEGER)
);
```

```java
database.query("""
  INSERT INTO person (person_id, details)
  VALUES (:personId, :details)
  """)
  .bind("personId", 1L)
  .bind("details", Parameters.sqlStructOf(
    "STRUCT(name VARCHAR, age INTEGER)",
    List.of("Ada", 36)))
  .execute();
```

For DuckDB attributes represented by [`Instant`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/Instant.html), [`OffsetDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/OffsetDateTime.html), [`ZonedDateTime`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/time/ZonedDateTime.html), [`java.sql.Timestamp`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Timestamp.html), or [`java.util.Date`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Date.html), always provide the complete inline STRUCT declaration. Pyranid uses it to distinguish `TIMESTAMP` from `TIMESTAMPTZ` and to apply the configured [`Database.Builder::timeZone(...)`](https://javadoc.pyranid.com/com/pyranid/Database.Builder.html#timeZone(java.time.ZoneId)) for zone-less timestamps. A named DuckDB `CREATE TYPE` alias does not expose its attribute types through this binding path, so Pyranid fails fast for these instant-bearing values instead of guessing. Named aliases remain usable for attributes that do not require instant-to-timestamp normalization.

Both overloads defensively copy their attributes. Attributes may be `null` and may include nested [`SqlStructParameter`](https://javadoc.pyranid.com/com/pyranid/SqlStructParameter.html) or [`SqlArrayParameter`](https://javadoc.pyranid.com/com/pyranid/SqlArrayParameter.html) values. Use the array overload when an attribute is null and [`List::of(...)`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/List.html#of(E...)) would reject it:

```java
Parameters.sqlStructOf(
  "STRUCT(name VARCHAR, nickname VARCHAR)",
  new Object[] { "Ada", null });
```

A null attribute array/list means the whole STRUCT is SQL `NULL`; cast the null to select the intended overload:

```java
Parameters.sqlStructOf(
  "STRUCT(name VARCHAR, age INTEGER)",
  (Object[]) null);
```

#### Secure Parameters

Use [`Parameters::secure(...)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#secure(java.lang.Object)) for sensitive values that should bind normally but render as a mask in Pyranid diagnostics.

For example, a logger that renders the full [`StatementLog`](https://javadoc.pyranid.com/com/pyranid/StatementLog.html) will include Pyranid's parameter diagnostics:

```java
Database database = Database.with(dataSource, DatabaseType.POSTGRESQL)
  .statementLogger(statementLog -> System.out.println(statementLog))
  .build();
```

Before wrapping a sensitive value, that log output can display the raw bound value:

```java
database.query("""
  INSERT INTO api_credential (account_id, token_hash)
  VALUES (:accountId, :tokenHash)
  """)
  .bind("accountId", accountId)
  .bind("tokenHash", tokenHash)
  .execute();
```

```text
parameters=[acct_123, token_hash_abc123]
```

After wrapping the value, Pyranid still binds `tokenHash` normally, but the same log output renders the mask:

```java
database.query("""
  INSERT INTO api_credential (account_id, token_hash)
  VALUES (:accountId, :tokenHash)
  """)
  .bind("accountId", accountId)
  .bind("tokenHash", Parameters.secure(tokenHash))
  .execute();
```

```text
parameters=[acct_123, <redacted>]
```

[`Parameters::secure(Object)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#secure(java.lang.Object)) renders as `<redacted>`. Use [`Parameters::secure(Object, String)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#secure(java.lang.Object,java.lang.String)) for a custom display token.
This is display-only: the underlying value is still passed to the JDBC [`PreparedStatement`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/PreparedStatement.html) as if it had not been wrapped.
[`Parameters::secure(...)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#secure(java.lang.Object)) composes with [`Parameters::inList(...)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#inList(java.util.Collection)), [`Parameters::json(...)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#json(java.lang.String)), vector parameters, [`Parameters::sqlArrayOf(...)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#sqlArrayOf(java.lang.String,java.util.List)), [`Parameters::sqlStructOf(...)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#sqlStructOf(java.lang.String,java.util.List)), typed parameters, [`Optional`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Optional.html) values, and `null` values.

For broader policies, configure a database-wide [`ParameterRedactor`](https://javadoc.pyranid.com/com/pyranid/ParameterRedactor.html):

```java
Database database = Database.with(dataSource, DatabaseType.POSTGRESQL)
  .parameterRedactor(ParameterRedactor.redactAll())
  .build();
```

The default redactor is [`ParameterRedactor::none()`](https://javadoc.pyranid.com/com/pyranid/ParameterRedactor.html#none()), which leaves non-secure, non-batch values unchanged. [`ParameterRedactor::redactAll()`](https://javadoc.pyranid.com/com/pyranid/ParameterRedactor.html#redactAll()) masks every non-secure value. [`SecureParameter`](https://javadoc.pyranid.com/com/pyranid/SecureParameter.html) always wins; its wrapped value is never passed to the redactor.

**Heads up: by default, non-secure parameter values render verbatim in statement logs and exception text.** If diagnostics may leave a trusted boundary, wrap sensitive values with [`Parameters::secure(...)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#secure(java.lang.Object)) or configure [`ParameterRedactor::redactAll()`](https://javadoc.pyranid.com/com/pyranid/ParameterRedactor.html#redactAll()).

##### What redaction does and does not cover

Because the real value is bound to the [`PreparedStatement`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/PreparedStatement.html), the database *driver* may echo it back in its own error text - for example, PostgreSQL constraint violations include `Key (email)=(...) already exists`. Pyranid's coverage:

| Surface | Covered? |
| --- | --- |
| Pyranid's `parameters=[...]` rendering ([`StatementContext`](https://javadoc.pyranid.com/com/pyranid/StatementContext.html)/[`StatementLog`](https://javadoc.pyranid.com/com/pyranid/StatementLog.html) diagnostics) | Yes - masks/redactor always apply |
| [`DatabaseException`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html) messages, [`toString()`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html#toString()), and DBMS text fields ([`getDetail()`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html#getDetail()), [`getDbmsMessage()`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html#getDbmsMessage()), ...) | Best-effort - verbatim occurrences of [`Parameters::secure(...)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#secure(java.lang.Object)) values are scrubbed and replaced with the mask |
| [`DatabaseException.getSqlState()`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html#getSqlState()) | Preserved verbatim when available, even if a secure parameter has matching text; operational codes remain usable by error-handling policies |
| The raw driver exception ([`getCause()`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Throwable.html#getCause())), stack traces, and anything that renders them (log appenders, Sentry, OpenTelemetry exception events) | **No - deliberately preserved unsanitized. Treat the cause chain as sensitive.** |
| Driver-transformed echoes (re-formatted numbers/temporals, truncated strings, encoded bytes), vector parameters; `null`/[`Boolean`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Boolean.html)/very short secure values | No - the scrub is verbatim-only and skips values that would corrupt unrelated diagnostics |
| Pyranid's own mapping-error messages (e.g. `Cannot map value '...'` when a value round-trips into a [`ResultSet`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/ResultSet.html)) | No |
| Exceptions raised outside statement execution - commit/rollback time (e.g. deferred constraint violations), connection acquisition, raw-connection operations | No - no statement context exists at those points |

Only values explicitly wrapped with [`Parameters::secure(...)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#secure(java.lang.Object)) trigger the driver-text scrub; a [`ParameterRedactor`](https://javadoc.pyranid.com/com/pyranid/ParameterRedactor.html) governs Pyranid's parameter-list rendering only.

[`DatabaseException.toString()`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html#toString()) omits server detail, hint, internal query and context fields; those remain available through explicit accessors. Record-construction failures report component names and types rather than row values. These protections do not sanitize arbitrary driver/application exception messages or cause chains, and parameter redaction does not generally redact fetched row data.

Name-aware display redaction uses the single three-argument [`ParameterRedactor.redactParameter(context, index, value)`](https://javadoc.pyranid.com/com/pyranid/ParameterRedactor.html#redactParameter(com.pyranid.StatementContext,java.lang.Integer,java.lang.Object)) method. Read the original binding name from `context.getParameterNames().get(index)`. Names have no leading colon; repeated/IN-list slots retain their original binding name, and unknown or conflicting batch names are null. Use a null-safe name check:

```java
ParameterRedactor redactor = (context, index, value) -> {
  String name = context.getParameterNames().get(index);
  return "password".equals(name) || "token".equals(name)
    ? Optional.of("<redacted>")
    : Optional.ofNullable(value);
};
```

Diagnostics, direct callers and forwarding lambda decorators all invoke this same complete policy. The method returns non-null [`Optional<Object>`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Optional.html) in 4.9.0. Custom implementations, lambdas and direct callers must be updated and recompiled; for example, return [`Optional.ofNullable(value)`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Optional.html#ofNullable(T)) instead of `value`, or [`Optional.of("<redacted>")`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Optional.html#of(T)) for a mask. A pre-typed [`Optional<String>`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Optional.html) needs widening, for example `display.map(value -> (Object) value)`. [`Optional.empty()`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Optional.html#empty()) displays null while retaining the slot. Secure masks take precedence, and batch values remain summarized. Name masking affects the parameter display; use [`Parameters.secure(...)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#secure(java.lang.Object)) for the separate best-effort driver-text scrub. See [Name-aware redaction](https://www.pyranid.com/docs/logging-and-diagnostics#redact-by-binding-name).

### Custom Parameters

You may register instances of [`CustomParameterBinder`](https://javadoc.pyranid.com/com/pyranid/CustomParameterBinder.html) to bind application-specific types to [`java.sql.PreparedStatement`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/PreparedStatement.html) however you like.

For implicit enum parameters, custom binder selection uses the declaring enum class even when a constant has its own class body. The binder receives the original enum value; explicit [`TypedParameter`](https://javadoc.pyranid.com/com/pyranid/TypedParameter.html) hints take precedence. Without a handling custom binder, the default remains [`Enum.name()`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Enum.html#name()).

This allows you to use your objects as-is with Pyranid instead of sprinkling "convert this object to database format" code throughout your system.

When multiple custom parameter binders apply, Pyranid tries them in the order supplied. Returning [`BindingResult::fallback()`](https://javadoc.pyranid.com/com/pyranid/CustomParameterBinder.BindingResult.html#fallback()) lets the next applicable binder run; if none handles the value, Pyranid's normal binding rules apply.

During a Pyranid query, a custom binder can create a temporary JDBC value through the statement’s connection. For example, create a Blob with `createBlob()`, fill it, then pass it to `setBlob(...)`. Leave the bound value open when the binder returns. Pyranid frees each Blob, Clob, NClob, SQLXML or Array the binder creates this way after the statement or batch chunk finishes. The binder’s JDBC views still expire when the callback returns.

Because a binder can be asked speculatively before falling back, only mutate the [`PreparedStatement`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/PreparedStatement.html) or other externally-visible state after you have decided to handle the value.

#### Arbitrary Types

Let's define a simple type.

```java
class HexColor {
  int r, g, b;

  HexColor(int r, int g, int b) {
    this.r = r; this.g = g; this.b = b;
  }

  String toHexString() {
    return String.format("#%02X%02X%02X", r, g, b);
  }

  static HexColor fromHexString(String s) {
    int r = Integer.parseInt(s.substring(1, 3), 16);
    int g = Integer.parseInt(s.substring(3, 5), 16);
    int b = Integer.parseInt(s.substring(5, 7), 16);
    return new HexColor(r, g, b);
  }
}
```

Then, we'll register a [`CustomParameterBinder`](https://javadoc.pyranid.com/com/pyranid/CustomParameterBinder.html) to handle binding it:

```java
PreparedStatementBinder preparedStatementBinder = PreparedStatementBinder.withCustomParameterBinders(List.of(
  new CustomParameterBinder() {
    @NonNull
    @Override
    public Boolean appliesTo(@NonNull TargetType targetType) {
      return targetType.matchesClass(HexColor.class);
    }		
			
    @NonNull
    @Override
    public BindingResult bind(
      @NonNull StatementContext<?> statementContext, 
      @NonNull PreparedStatement preparedStatement,
      @NonNull Integer parameterIndex,
      @NonNull Object parameter
    ) throws SQLException {
      HexColor hexColor = (HexColor) parameter; 

      // Bind to the PreparedStatement as a value like "#6a5acd"
      preparedStatement.setString(parameterIndex, hexColor.toHexString());

      // Or return BindingResult.fallback() to let the next applicable custom binder run.
      // If none handles the value, Pyranid's normal binding rules apply.
      return BindingResult.handled();
    }
  }  
));

Database database = Database.with(dataSource, DatabaseType.POSTGRESQL)
  .preparedStatementBinder(preparedStatementBinder)
  .build();
```

With the custom binder in place, your application code might look like this:

```java
// Given a reference to a hex color...
UUID themeId = ...;
HexColor backgroundColor = HexColor.fromHexString("#6a5acd");

// ...we use the reference as-is and Pyranid will apply the custom binder
database.query("""
  UPDATE theme
  SET background_color=:backgroundColor
  WHERE theme_id=:themeId 
""")
  .bind("backgroundColor", backgroundColor)
  .bind("themeId", themeId)
  .execute();
```

#### Standard Collections

Runtime binding of generic types is made difficult by type erasure.  For convenience, Pyranid offers special parameters that perform type capture for standard [`List<E>`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/List.html), [`Set<E>`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Set.html), and [`Map<K,V>`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/Map.html) types:

* [`Parameters::listOf(Class<E>, List<? extends E>)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#listOf(java.lang.Class,java.util.List))
* [`Parameters::setOf(Class<E>, Set<? extends E>)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#setOf(java.lang.Class,java.util.Set))
* [`Parameters::mapOf(Class<K>, Class<V>, Map<? extends K, ? extends V>)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#mapOf(java.lang.Class,java.lang.Class,java.util.Map))

This makes it easy to create custom binders for common scenarios.

Each factory copies your collection when you call it. Binders receive an unmodifiable `List`, `Set` or `Map` with the same elements, nulls included, in the same order, and later changes to your collection do not affect the statement. Because binders receive a copy, the collection may hold a subtype: `Parameters.listOf(Vehicle.class, cars)` accepts a `List<Car>`. `setOf` and `mapOf` copy with `equals` and `hashCode`, so a set holding two different elements, or a map holding two different keys, that are equal under `equals`, such as one backed by an `IdentityHashMap`, throws `IllegalArgumentException`. A `Collections.synchronizedSet` or `synchronizedMap` is copied under its lock.

For example, this code...

```java
List<UUID> ids = List.of(
  UUID.fromString("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"),
  UUID.fromString("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
);

database.query("INSERT INTO t(v) VALUES (:v)")
  .bind("v", Parameters.listOf(UUID.class, ids))
  .execute();
```

...would be handled by this custom binder, because [`targetType.matchesParameterizedType(List.class, UUID.class)`](https://javadoc.pyranid.com/com/pyranid/TargetType.html#matchesParameterizedType(java.lang.Class,java.lang.Class...)) returns `true` thanks to runtime type capturing:

```java
PreparedStatementBinder preparedStatementBinder = PreparedStatementBinder.withCustomParameterBinders(List.of(
  new CustomParameterBinder() {
    @NonNull
    @Override
    public Boolean appliesTo(@NonNull TargetType targetType) {
      // For Parameters::mapOf(Class<K>, Class<V>, Map<? extends K, ? extends V>), you'd say:
      // matchesParameterizedType(Map.class, MyKey.class, MyValue.class)
      return targetType.matchesParameterizedType(List.class, UUID.class);
    }		
			
    @NonNull
    @Override
    public BindingResult bind(
      @NonNull StatementContext<?> statementContext, 
      @NonNull PreparedStatement preparedStatement,
      @NonNull Integer parameterIndex,
      @NonNull Object parameter
    ) throws SQLException {
      // Convert UUIDs to a comma-delimited string, or null for the empty list 
      List<UUID> uuids = (List<UUID>) parameter;
      String uuidsAsString = uuids.isEmpty()
        ? null
        : uuids.stream().map(Object::toString).collect(Collectors.joining(","));

      // Bind to the PreparedStatement
      preparedStatement.setString(parameterIndex, uuidsAsString);
			
      return BindingResult.handled();
    }
  }  
));
```

##### Heads Up!

If you use [`Parameters::listOf(Class<E>, List<? extends E>)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#listOf(java.lang.Class,java.util.List)), [`Parameters::setOf(Class<E>, Set<? extends E>)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#setOf(java.lang.Class,java.util.Set)), or [`Parameters::mapOf(Class<K>, Class<V>, Map<? extends K, ? extends V>)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#mapOf(java.lang.Class,java.lang.Class,java.util.Map)), you must define a corresponding [`CustomParameterBinder`](https://javadoc.pyranid.com/com/pyranid/CustomParameterBinder.html) to handle them.  These special parameter types do not automatically work out-of-the-box because Pyranid cannot reliably guess how you intend to bind them.
This applies even when the wrapped value is `null`; implement [`CustomParameterBinder::bindNull(...)`](https://javadoc.pyranid.com/com/pyranid/CustomParameterBinder.html#bindNull(com.pyranid.StatementContext,java.sql.PreparedStatement,java.lang.Integer,com.pyranid.TargetType,java.lang.Integer)) if you want typed nulls to bind successfully.

Pyranid will detect this missing-binder scenario and throw an exception to indicate programmer error.

#### Typed Arrays

If you need array component types at runtime for a custom binder, use [`Parameters::arrayOf(Class, ...)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#arrayOf(java.lang.Class,java.lang.Object)).
This captures the array element type (including primitives) so your binder can match via [`TargetType::isArray()`](https://javadoc.pyranid.com/com/pyranid/TargetType.html#isArray()) / [`TargetType::getArrayComponentType()`](https://javadoc.pyranid.com/com/pyranid/TargetType.html#getArrayComponentType()).
Typed arrays require a corresponding [`CustomParameterBinder`](https://javadoc.pyranid.com/com/pyranid/CustomParameterBinder.html); otherwise binding fails fast.
This applies even when the wrapped value is `null`; implement [`CustomParameterBinder::bindNull(...)`](https://javadoc.pyranid.com/com/pyranid/CustomParameterBinder.html#bindNull(com.pyranid.StatementContext,java.sql.PreparedStatement,java.lang.Integer,com.pyranid.TargetType,java.lang.Integer)) if you want typed nulls to bind successfully.
For SQL ARRAY binding, use [`Parameters::sqlArrayOf(...)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#sqlArrayOf(java.lang.String,java.util.List)).

```java
String[] names = {"alpha", "beta"};

database.query("INSERT INTO t(v) VALUES (:v)")
  .bind("v", Parameters.arrayOf(String.class, names))
  .execute();
```

## Error Handling

In general, a runtime [`DatabaseException`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html) will be thrown when errors occur.  Often this will wrap the checked [`java.sql.SQLException`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/SQLException.html).

For convenience, [`DatabaseException`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html) exposes additional properties, which are populated if provided by the underlying [`java.sql.SQLException`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/SQLException.html):

* [`getErrorCode()`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html#getErrorCode()) (optional)
* [`getSqlState()`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html#getSqlState()) (optional)

It also exposes conservative classification predicates:

* [`isUniqueConstraintViolation()`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html#isUniqueConstraintViolation())
* [`isForeignKeyViolation()`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html#isForeignKeyViolation())
* [`isDeadlock()`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html#isDeadlock())
* [`isTransient()`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html#isTransient())
* [`isSerializationFailure()`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html#isSerializationFailure())
* [`isTimeout()`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html#isTimeout())

These predicates are intentionally conservative and database-type-aware. They recognize well-known SQLState and vendor error codes for PostgreSQL, MySQL, MariaDB, SQLite, SQL Server, Oracle, and generic JDBC transient/recoverable exception classes; they return `false` when Pyranid cannot reliably classify the failure. DuckDB's driver reports no SQLStates or vendor codes, so classification there matches DuckDB's stable diagnostic message shapes: `Constraint Error:` duplicate-key and foreign-key messages drive the constraint predicates, and optimistic-concurrency `TransactionContext Error: ... conflict` failures can satisfy the serialization/transient predicates. Classification alone does not authorize replay: with the current DuckDB driver, commit-time conflicts remain `IN_DOUBT` and do not automatically retry. Body-failure retry classification still integrates with [`RetryPolicy`](https://javadoc.pyranid.com/com/pyranid/RetryPolicy.html) subject to the transaction-outcome fences. DuckDB query timeouts surface as JDBC [`SQLTimeoutException`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/SQLTimeoutException.html) and classify generically.
The predicates return non-null [`Boolean`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/Boolean.html) values.

For PostgreSQL, the following properties are also available:

* [`getColumn()`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html#getColumn()) (optional)
* [`getConstraint()`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html#getConstraint()) (optional)
* [`getDatatype()`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html#getDatatype()) (optional)
* [`getDetail()`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html#getDetail()) (optional)
* [`getFile()`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html#getFile()) (optional)
* [`getHint()`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html#getHint()) (optional)
* [`getInternalPosition()`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html#getInternalPosition()) (optional)
* [`getInternalQuery()`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html#getInternalQuery()) (optional)
* [`getLine()`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html#getLine()) (optional)
* [`getDbmsMessage()`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html#getDbmsMessage()) (optional)
* [`getPosition()`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html#getPosition()) (optional)
* [`getRoutine()`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html#getRoutine()) (optional)
* [`getSchema()`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html#getSchema()) (optional)
* [`getSeverity()`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html#getSeverity()) (optional)
* [`getTable()`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html#getTable()) (optional)
* [`getWhere()`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html#getWhere()) (optional)

### Practical Application

Here we detect if a unique constraint was violated by examining [`DatabaseException`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html).
We then handle that case specially by rolling back to a known-good savepoint.

```java
// Gives someone at most one big award
database.transaction(() -> {
  Transaction transaction = database.currentTransaction().orElseThrow();
  Savepoint savepoint = transaction.createSavepoint();

  try {
    // We don't want to give someone the same award twice!
    // Let the DBMS worry about constraint checking to avoid race conditions
    database.query("INSERT INTO account_award (account_id, award_type) VALUES (:accountId, :awardType)")
      .bind("accountId", accountId)
      .bind("awardType", AwardType.BIG)
      .execute();
	  } catch(DatabaseException e) {
	    // Detect a unique constraint violation and gracefully continue on.
	    if(e.isUniqueConstraintViolation()) {
	      out.printf("The %s award was already given to account ID %s\n", AwardType.BIG, accountId);
      // Puts transaction back in good state (prior to constraint violation)
      transaction.rollback(savepoint);
    } else {      
      // There must have been some other problem, bubble out
      throw e;
    }
  }
});
```

## Logging and Diagnostics

### Statement Logging

You may customize your [`Database`](https://javadoc.pyranid.com/com/pyranid/Database.html) with a [`StatementLogger`](https://javadoc.pyranid.com/com/pyranid/StatementLogger.html).

Examples of usage include:

* Writing queries and timing information to your logging system
* Picking out slow queries for special logging/reporting
* Collecting a set of queries executed across a unit of work for bulk analysis (e.g. a [`ThreadLocal`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/ThreadLocal.html) scoped to a single web request)

```java
Database database = Database.with(dataSource, DatabaseType.POSTGRESQL)
  .statementLogger(new StatementLogger() {
    Duration SLOW_QUERY_THRESHOLD = Duration.ofMillis(500);

    @Override
    public void log(@NonNull StatementLog statementLog) {
      if(statementLog.getTotalDuration().compareTo(SLOW_QUERY_THRESHOLD) > 0)
        out.printf("Slow query: %s\n", statementLog);
    }
  }).build();
```

[`StatementLogger`](https://javadoc.pyranid.com/com/pyranid/StatementLogger.html) failures are intentionally fail-fast. If your logger throws after a statement otherwise succeeds, that exception propagates to the caller. Inside a Pyranid transaction, logger failures participate in normal transaction failure handling and cause rollback. If the statement itself failed, the logger failure is attached as a suppressed exception to the primary failure.

Keep logger implementations lightweight and failure-safe. If logging must never affect database writes, catch and handle exceptions inside your logger implementation, or use [`MetricsCollector`](https://javadoc.pyranid.com/com/pyranid/MetricsCollector.html) for best-effort observability.

[`StatementContext::toString()`](https://javadoc.pyranid.com/com/pyranid/StatementContext.html#toString()) and [`StatementLog::toString()`](https://javadoc.pyranid.com/com/pyranid/StatementLog.html#toString()) use [`StatementContext::getRedactedParameters()`](https://javadoc.pyranid.com/com/pyranid/StatementContext.html#getRedactedParameters()). Values wrapped with [`Parameters::secure(...)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#secure(java.lang.Object)) render as their mask:

```java
Database database = Database.with(dataSource, DatabaseType.POSTGRESQL)
  .statementLogger(statementLog -> System.out.println(statementLog))
  .build();

database.query("INSERT INTO api_credential (account_id, token_hash) VALUES (:accountId, :tokenHash)")
  .bind("accountId", "acct_123")
  .bind("tokenHash", Parameters.secure("token_hash_abc123"))
  .execute();
```

The logged [`StatementLog`](https://javadoc.pyranid.com/com/pyranid/StatementLog.html) includes a redacted parameter display:

```text
parameters=[acct_123, <redacted>]
```

Custom loggers can choose raw or display-safe parameters explicitly:

```java
statementLog.getStatementContext().getParameters();         // raw values, trusted code only
statementLog.getStatementContext().getRedactedParameters(); // safe display values
```

Pyranid exception messages use the same bounded parameter display. Under the default [`ParameterRedactor::none()`](https://javadoc.pyranid.com/com/pyranid/ParameterRedactor.html#none()), non-secure, non-batch values render verbatim; wrap sensitive bind values with [`Parameters::secure(...)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#secure(java.lang.Object)) or configure [`Database.Builder::parameterRedactor(...)`](https://javadoc.pyranid.com/com/pyranid/Database.Builder.html#parameterRedactor(com.pyranid.ParameterRedactor)) when exception text may leave a trusted boundary.

[`StatementLog`](https://javadoc.pyranid.com/com/pyranid/StatementLog.html) instances give you access to the following for each SQL statement executed:

* [`getStatementContext()`](https://javadoc.pyranid.com/com/pyranid/StatementLog.html#getStatementContext())
* [`getConnectionAcquisitionDuration()`](https://javadoc.pyranid.com/com/pyranid/StatementLog.html#getConnectionAcquisitionDuration()) (optional)
* [`getPreparationDuration()`](https://javadoc.pyranid.com/com/pyranid/StatementLog.html#getPreparationDuration()) (optional)
* [`getExecutionDuration()`](https://javadoc.pyranid.com/com/pyranid/StatementLog.html#getExecutionDuration()) (optional)
* [`getResultSetMappingDuration()`](https://javadoc.pyranid.com/com/pyranid/StatementLog.html#getResultSetMappingDuration()) (optional)
* [`getElapsedDuration()`](https://javadoc.pyranid.com/com/pyranid/StatementLog.html#getElapsedDuration()) (optional; executor entry through resource cleanup)
* [`getBatchSize()`](https://javadoc.pyranid.com/com/pyranid/StatementLog.html#getBatchSize()) (optional)
* [`getException()`](https://javadoc.pyranid.com/com/pyranid/StatementLog.html#getException()) (optional)

[`getTotalDuration()`](https://javadoc.pyranid.com/com/pyranid/StatementLog.html#getTotalDuration()) remains the sum of acquisition, preparation, execution, and mapping. [`getElapsedDuration()`](https://javadoc.pyranid.com/com/pyranid/StatementLog.html#getElapsedDuration())
also includes transaction lock waits, stream consumer time while the statement holds resources, and cleanup.
In 4.10.0, when a standalone PostgreSQL stream starts a private transaction, elapsed time includes callback work after
cursor exhaustion or early close and ends after transaction completion and connection release. Manually built logs
leave it absent unless supplied. The OpenTelemetry adapter uses the phase sum.

### Statement Identifiers

Use [`Query::id(...)`](https://javadoc.pyranid.com/com/pyranid/Query.html#id(java.lang.Object)) to associate an arbitrary identifier with a query's SQL. The identifier is available to logging, mapping, and binding hooks through the resulting [`Statement`](https://javadoc.pyranid.com/com/pyranid/Statement.html).

If you omit [`id(...)`](https://javadoc.pyranid.com/com/pyranid/Query.html#id(java.lang.Object)), Pyranid generates an identifier for the statement.

```java
// Regular SQL
database.query("SELECT * FROM car LIMIT 1").fetchObject(Car.class);

// Regular SQL with an explicit identifier
database.query("SELECT * FROM car LIMIT 1")
  .id("random-car")
  .fetchObject(Car.class);
```

This is useful for tagging queries that should be handled specially. Some examples are:

* Marking a query as "hot" so we don't pollute logs with it
* Marking a query as "known to be slow" so we don't flag slow query alerts for it
* Your [`InstanceProvider`](https://javadoc.pyranid.com/com/pyranid/InstanceProvider.html) might provide custom instances based on ResultSet data
* Your [`ResultSetMapper`](https://javadoc.pyranid.com/com/pyranid/ResultSetMapper.html) might perform special mapping
* Your [`PreparedStatementBinder`](https://javadoc.pyranid.com/com/pyranid/PreparedStatementBinder.html) might perform special binding

```java
// Custom tagging system
enum QueryTag {
  HOT_QUERY,
  SLOW_QUERY
};

// This query fires every 3 seconds - let's mark it HOT_QUERY so we know not to log it.
Executors.newScheduledThreadPool(1).scheduleAtFixedRate(() -> {
  database.transaction(() -> {
    List<Message> messages = database.query("""
      SELECT *
      FROM message_queue
      WHERE message_status_id=:messageStatusId
      LIMIT :batchSize
      FOR UPDATE
      SKIP LOCKED
    """)
      .id(QueryTag.HOT_QUERY)
      .bind("messageStatusId", MessageStatusId.UNPROCESSED)
      .bind("batchSize", BATCH_SIZE)
      .fetchList(Message.class);

    // Implementation not shown
    processMessages(messages);
  });
}, 0, 3, TimeUnit.SECONDS);
```

A corresponding [`Database`](https://javadoc.pyranid.com/com/pyranid/Database.html) setup:

```java
// Ensure our StatementLogger implementation takes HOT_QUERY into account 
Database database = Database.with(dataSource, DatabaseType.POSTGRESQL)
  .statementLogger(new StatementLogger() {
    @Override
    public void log(@NonNull StatementLog statementLog) {
      // Log everything except HOT_QUERY
      if(statementLog.getStatementContext().getStatement().getId() != QueryTag.HOT_QUERY)
        out.println(statementLog);
    }
  }).build();
```

## Contributing

For contribution requirements, local verification, and benchmarks, see [CONTRIBUTING.md](CONTRIBUTING.md). Maintainer release preparation and publishing instructions are in [RELEASING.md](RELEASING.md).

## Production Notes

Pyranid is a zero-runtime-dependency library, but applications still need to provide the JDBC driver for their database. PostgreSQL-specific helpers such as JSONB, `text[]`, and pgvector parameters require pgjdbc or the explicitly supported YugabyteDB smart driver on the application classpath; pgvector also requires the database extension to be installed. PostgreSQL notification receive supports pgjdbc 42.7.13 or newer and the YugabyteDB smart driver, while notification sending remains pure SQL and does not require the receive adapter. Pyranid does not promise compatibility with arbitrary repackaged pgjdbc forks.

### SQL Injection and Dynamic SQL

Pyranid named parameters bind SQL values through JDBC [`PreparedStatement`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/PreparedStatement.html) placeholders. Use them for values such as IDs, names, timestamps, limits, and status codes.

Named parameters do not bind SQL structure. Table names, column names, sort directions, operators, and other SQL syntax must not be built from untrusted input. If SQL structure needs to vary, map application-level choices to hardcoded SQL fragments with an allowlist.

```java
String orderBy = switch (sort) {
  case NAME -> "name";
  case CREATED_AT -> "created_at";
};

String direction = descending ? "DESC" : "ASC";

List<Employee> employees = database.query("""
  SELECT *
  FROM employee
  ORDER BY %s %s
  """.formatted(orderBy, direction))
  .fetchList(Employee.class);
```

Pyranid exception messages include bounded SQL and bounded parameter display values. Under the default [`ParameterRedactor::none()`](https://javadoc.pyranid.com/com/pyranid/ParameterRedactor.html#none()), non-secure, non-batch values render verbatim. Wrap sensitive bind values with [`Parameters::secure(...)`](https://javadoc.pyranid.com/com/pyranid/Parameters.html#secure(java.lang.Object)) or configure [`Database.Builder::parameterRedactor(...)`](https://javadoc.pyranid.com/com/pyranid/Database.Builder.html#parameterRedactor(com.pyranid.ParameterRedactor)) when values should not appear in diagnostics. Custom [`StatementLogger`](https://javadoc.pyranid.com/com/pyranid/StatementLogger.html) implementations that read [`StatementContext::getParameters()`](https://javadoc.pyranid.com/com/pyranid/StatementContext.html#getParameters()) receive raw values; use [`StatementContext::getRedactedParameters()`](https://javadoc.pyranid.com/com/pyranid/StatementContext.html#getRedactedParameters()) for safe display.

### Startup and Database Type

[`Database::with(DataSource, DatabaseType)`](https://javadoc.pyranid.com/com/pyranid/Database.html#with(javax.sql.DataSource,com.pyranid.DatabaseType)) requires a non-null data source and database type. Supported types are PostgreSQL, Oracle, MySQL, MariaDB, SQLite, SQL Server, and DuckDB. Select [`DatabaseType::GENERIC`](https://javadoc.pyranid.com/com/pyranid/DatabaseType.html#GENERIC) explicitly for a database without dedicated dialect support. Pyranid uses the configured type for binding, mapping, SQL parsing, streaming, and exception classification; it does not autodetect or validate the database product.

[`Database.Builder::build()`](https://javadoc.pyranid.com/com/pyranid/Database.Builder.html#build()) does not acquire a connection or validate connectivity. [`Database::getDatabaseType()`](https://javadoc.pyranid.com/com/pyranid/Database.html#getDatabaseType()) returns the configured type without connecting to the database.

Use [`Database::performHealthCheck(Duration)`](https://javadoc.pyranid.com/com/pyranid/Database.html#performHealthCheck(java.time.Duration)) when you want an explicit startup or readiness validation step:

```java
database.performHealthCheck(Duration.ofSeconds(2));
```

This borrows a fresh connection, calls JDBC [`Connection::isValid(int)`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Connection.html#isValid(int)), closes the connection, and throws [`DatabaseException`](https://javadoc.pyranid.com/com/pyranid/DatabaseException.html) if acquisition or validation fails. It does not execute SQL, so it is portable across JDBC drivers that implement the standard validation API. It does not participate in an active Pyranid transaction.

### Timestamp Time Zone Handling

[`Database.Builder::timeZone(...)`](https://javadoc.pyranid.com/com/pyranid/Database.Builder.html#timeZone(java.time.ZoneId)) controls how zone-less `TIMESTAMP` values are interpreted when mapping to instant-based Java types. It also controls binding if [`Database.Builder::ambiguousTimestampBindingStrategy(...)`](https://javadoc.pyranid.com/com/pyranid/Database.Builder.html#ambiguousTimestampBindingStrategy(com.pyranid.AmbiguousTimestampBindingStrategy)) is configured with [`TIMESTAMP_WITHOUT_TIME_ZONE`](https://javadoc.pyranid.com/com/pyranid/AmbiguousTimestampBindingStrategy.html#TIMESTAMP_WITHOUT_TIME_ZONE) for drivers that cannot report identifying timestamp parameter metadata.

A [`Database`](https://javadoc.pyranid.com/com/pyranid/Database.html) instance has one effective [`DatabaseType`](https://javadoc.pyranid.com/com/pyranid/DatabaseType.html). If one application talks to multiple database products, create one [`Database`](https://javadoc.pyranid.com/com/pyranid/Database.html) per product and configure each explicitly.

### Transaction Boundaries

Each call to [`Database::transaction(...)`](https://javadoc.pyranid.com/com/pyranid/Database.html#transaction(com.pyranid.TransactionalOperation)) opens an independent transaction with its own physical connection. Nested [`Database::transaction(...)`](https://javadoc.pyranid.com/com/pyranid/Database.html#transaction(com.pyranid.TransactionalOperation)) calls do not auto-join an outer transaction and can pressure small pools. Use [`Database::participate(...)`](https://javadoc.pyranid.com/com/pyranid/Database.html#participate(com.pyranid.Transaction,com.pyranid.TransactionalOperation)) to run work on an existing transaction from another thread, and make sure participating workers complete before the owning transaction closure returns; coordinate with application primitives such as [`CompletableFuture::join`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/concurrent/CompletableFuture.html#join()), [`ExecutorService::awaitTermination`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/concurrent/ExecutorService.html#awaitTermination(long,java.util.concurrent.TimeUnit)), or [`CountDownLatch`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/util/concurrent/CountDownLatch.html).

Because transaction context is thread-local, async frameworks that resume work on a different thread do not automatically carry a Pyranid transaction with them. Pin transactional database work to the transaction thread, or explicitly rejoin with [`Database::participate(...)`](https://javadoc.pyranid.com/com/pyranid/Database.html#participate(com.pyranid.Transaction,com.pyranid.TransactionalOperation)) on the thread that performs the database work.

### Streaming Results

[`Query::fetchStream(...)`](https://javadoc.pyranid.com/com/pyranid/Query.html#fetchStream(java.lang.Class,java.util.function.Function)) streams rows only for as long as the callback is executing. Do not return the stream or consume it asynchronously after the callback returns. PostgreSQL streams automatically use an autocommit-disabled connection and a positive fetch size outside explicit Pyranid transactions. MySQL streams use forward-only/read-only statements and Connector/J's streaming fetch-size sentinel; MariaDB streams use forward-only/read-only statements without that sentinel. [`Query::fetchSize(...)`](https://javadoc.pyranid.com/com/pyranid/Query.html#fetchSize(java.lang.Integer)) can override the dialect default, including `0` when you deliberately want the driver default.

Inside a Pyranid transaction, the stream must be closed by the thread that opened it. Do not hand a transactional stream to another thread for closing or asynchronous consumption.

### Savepoints

DuckDB's JDBC driver does not support savepoints. Savepoints are stack-like on most drivers. Prefer [`Transaction::withSavepoint(...)`](https://javadoc.pyranid.com/com/pyranid/Transaction.html#withSavepoint(com.pyranid.TransactionalOperation)) for nested savepoint workflows, and avoid manual out-of-order [`Transaction::rollback(Savepoint)`](https://javadoc.pyranid.com/com/pyranid/Transaction.html#rollback(java.sql.Savepoint)) / [`Transaction::releaseSavepoint(Savepoint)`](https://javadoc.pyranid.com/com/pyranid/Transaction.html#releaseSavepoint(java.sql.Savepoint)) calls unless your driver documents the behavior you need.

### Large Update Counts

Pyranid uses JDBC [`PreparedStatement::executeLargeUpdate()`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/PreparedStatement.html#executeLargeUpdate()) / [`Statement::executeLargeBatch()`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Statement.html#executeLargeBatch()) when supported and falls back to standard update APIs when the driver reports lack of support. That support decision is cached per [`Database`](https://javadoc.pyranid.com/com/pyranid/Database.html) instance.

Fallback requires an explicit [`SQLFeatureNotSupportedException`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/SQLFeatureNotSupportedException.html), [`UnsupportedOperationException`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/UnsupportedOperationException.html) or legacy
[`AbstractMethodError`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/AbstractMethodError.html), without conflicting SQLState, interruption, connection or transaction-outcome evidence.
General [`SQLException`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/SQLException.html)s propagate even if their SQLState is `0A`/`HYC00`, their cause mentions an unsupported method,
or their message contains "unsupported", "not supported" or "not implemented". Those diagnostics can describe a
statement that already executed; they cannot authorize executing it again. Drivers that report unavailable large
methods only through general SQL exceptions now surface that failure rather than falling back.
[`BatchUpdateException`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/BatchUpdateException.html) evidence also prevents fallback, including when it is nested under an unsupported-method
signal or has no SQLState. Interruption and unsafe transaction outcomes observed while inspecting that signal
remain available to the existing transaction retry guards even if later diagnostic reads return different values.

### Notifications

Pyranid provides a database-neutral API for transient named notifications. PostgreSQL `LISTEN`/`NOTIFY` is the only currently supported implementation. Notifications are lossy hints: applications remain responsible for bounded, repeatable reconciliation of authoritative durable state. Core [`NotificationSupervisor`](https://javadoc.pyranid.com/com/pyranid/NotificationSupervisor.html) manages listener reconnection and optional independent reconciliation polling, or applications can supervise callback-scoped sessions directly.

YugabyteDB exposes `LISTEN`/`NOTIFY` as an Early Access feature in v2025.2.3 and later. It is disabled by default and requires `ysql_yb_enable_listen_notify=true` on both Masters and TServers. Pyranid's capability query checks the dialect and runtime driver adapter; it cannot inspect this server flag. If the feature is disabled or unavailable in the current server version, notification setup or sending fails with [`UnsupportedOperationException`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/UnsupportedOperationException.html). See the [YugabyteDB documentation](https://docs.yugabyte.com/stable/api/ysql/the-sql-language/statements/cmd_listen_notify/).

In 4.10.0, listener setup also reports [`UnsupportedOperationException`](https://docs.oracle.com/en/java/javase/26/docs/api/java.base/java/lang/UnsupportedOperationException.html) when the server rejects the initial `UNLISTEN *` because it lacks the feature.

Each listener holds one backend session for the callback lifetime. Use a direct or session-pooled listener source; PgBouncer transaction and statement pooling are unsupported for listeners and can appear to register before delivery silently stops. See the [Notifications guide](https://www.pyranid.com/docs/notifications) for the API, topology, interruption, and reconciliation contracts. PostgreSQL's `idle_session_timeout` can terminate an otherwise healthy waiting listener with SQLState `57P05`. Include that state in the listener reconnect policy; where supported, configure the dedicated listener source with `options=-c idle_session_timeout=0`. Polling on another connection does not keep the listener session active.

### Metrics Collection

Metrics collection is disabled by default. Configure a [`MetricsCollector`](https://javadoc.pyranid.com/com/pyranid/MetricsCollector.html) at build time to collect statement, transaction, connection, savepoint, stream, post-transaction, and notification-session metrics.

```java
MetricsCollector metricsCollector = MetricsCollector.inMemoryInstance();

Database database = Database.with(dataSource, DatabaseType.POSTGRESQL)
  .metricsCollector(metricsCollector)
  .build();
```

Commit/rollback callbacks' `physicalDuration` measures the completion attempt around JDBC [`commit()`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Connection.html#commit()) or [`rollback()`](https://docs.oracle.com/en/java/javase/26/docs/api/java.sql/java/sql/Connection.html#rollback()), including immediate bookkeeping before metric dispatch. It excludes prior transaction work, so it does not measure transaction lifetime or time holding locks. The closure callback's `logicalDuration` covers the broader logical operation, including cleanup and post-transaction operations; connection-release `heldDuration` measures connection use. See [Metrics Collection](https://www.pyranid.com/docs/metrics-collection) for the timing boundaries.

Statement metrics pair [`willExecuteStatement`](https://javadoc.pyranid.com/com/pyranid/MetricsCollector.html#willExecuteStatement(com.pyranid.StatementContext)) at executor entry with one success/failure callback, including acquisition and preparation failures. A stream usually reports at cursor exhaustion or early close. In 4.10.0, if a standalone PostgreSQL stream starts a private transaction, its statement metrics and log wait for transaction completion and connection release. Stream lifecycle events are additional, and they report consumer failures. Each retry attempt has its own statement pair. The first statement in a lazy transaction includes acquisition and begin time, even on failure. See [Metrics Collection](https://www.pyranid.com/docs/metrics-collection) for callback, cleanup and elapsed-time boundaries.

Use `com.pyranid:pyranid-otel` for OpenTelemetry export:

```xml
<dependency>
  <groupId>com.pyranid</groupId>
  <artifactId>pyranid-otel</artifactId>
  <version>1.4.1</version>
</dependency>
```

OTel support is optional; the core Pyranid jar remains dependency-free. The `pyranid-otel` adapter exports notification-session lifecycle, delivery, and connection-loss metrics.

OpenTelemetry adapter 1.4.1 recovers SQLSTATE from wrapped and chained JDBC errors. With collection names enabled, it recognizes PostgreSQL's `ONLY` modifier and omits the collection name for joined updates.

## About

Pyranid was created by [Mark Allen](https://www.revetkn.com) and sponsored by [Transmogrify LLC](https://www.xmog.com) and [Revetware LLC](https://www.revetware.com).
