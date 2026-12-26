# neon

This [dbdcx](https://github.com/dbdcx/dbdc-extension-sdk) extension exports the table function
`neon(sql, connection_string)`. It runs a read-only query on Neon Postgres over HTTP and returns typed Arrow batches.

## Arguments

| Argument | Value |
| --- | --- |
| `sql` | One `SELECT` or `WITH` query that PostgreSQL accepts inside a subquery |
| `connection_string` | A `postgres://` or `postgresql://` URL from Neon with percent-encoded credentials |

Use a restricted read-only role. The host can expose function arguments in plans and logs, including the password in the connection string. The driver sends the URL in the `Neon-Connection-String` header and reports HTTP status and SQLSTATE without echoing response bodies. Keep real credentials out of the repository.

## Using Neon in Hyper

Mount the Wasm component and register the `neon` table function. The driver uses the [serverless client's endpoint convention](https://github.com/neondatabase/serverless/blob/f5efb67c5ddbb3ff7425d0d0b77cfdec4fc00d19/src/shims/net/index.ts#L119-L130). For example, a database at `ep-example.eu-central-1.aws.neon.tech` requires the HTTP origin `https://api.eu-central-1.aws.neon.tech`.

```sql
CREATE TEMPORARY FUNCTION neon(
    "sql" text, "connection_string" text
) RETURNS TABLE
AS $${
    "module_path": "/mnt/external/driver/neon.wasm",
    "function": "neon",
    "http_allowed_origins": ["https://api.eu-central-1.aws.neon.tech"]
}$$ LANGUAGE wasm STABLE;

SELECT * FROM neon(
    'SELECT n, (n * 1.25)::numeric(8,2) AS price FROM generate_series(1, 3) AS n',
    'postgresql://role:<password>@ep-example.eu-central-1.aws.neon.tech/neondb?sslmode=require'
);
```

## Query federation

In a host with query federation enabled, use the registered SQL name as `driver_udf`. This example reads the
PostgreSQL catalog and requires no user tables. Replace `<NEON_URL>` with the connection string.

```sql
SELECT schemaname, viewname
FROM foreign_table(
    driver_udf => 'neon',
    table_name => 'pg_views',
    driver_args => ROW('<NEON_URL>' AS connection_string)
)
WHERE schemaname = 'pg_catalog'
LIMIT 10;
```

Use `raw_sql_subquery` with `raw_sql` in place of `foreign_table` with `table_name` to supply a query.

* [Neon](../src/lib.rs) quotes table name components separately. For SQL sources, supply one query that PostgreSQL accepts in a subquery. Planning wraps the source in a SELECT with `LIMIT 0` to obtain its fields.
* The driver advertises `postgresql_15`. The full connection string participates in target matching. A host can combine compatible scans, including a table and a SQL source. The driver validates the returned types in column order before emitting rows. Host aliases take precedence.
* [HTTP requests](../src/http.rs) use a single-query batch so that Neon applies the read-only transaction flag. The driver sends the JSON body as `text/plain;charset=UTF-8` to avoid an extra CORS permission for `Content-Type` in browsers. The proxy returns arrays of text values and nulls. The reader expects the [proxy's field order](https://github.com/neondatabase/neon/blob/fa504217c61bbcaf5c512d75830564541f917f8f/proxy/src/serverless/sql_over_http.rs#L882-L962), with column metadata before rows and the command tag after them.
* [Arrow conversion](../src/types.rs) preserves integer widths, floating-point widths, booleans, bytea, dates, microsecond times and timestamps, and fixed-precision decimals. It returns UUID and string types as UTF-8, and JSON and JSONB as UTF-8 with JSON metadata. Timestamps with time zones are UTC instants.

## Limits

Keep each HTTP request and response below [Neon's 64 MB limit](https://neon.com/docs/serverless/serverless-driver#use-the-driver-over-http). Push filters, projections and aggregates down to PostgreSQL. The driver reads the JSON incrementally and emits up to 4,096 rows per batch. A single encoded row or field list must fit in 2 MiB.

For numeric expressions without a declared precision and scale, cast the whole expression, e.g. `(-42.125)::numeric(8,3)`. A pushed query can also obtain its decimal type from the host. The supported range is `0 <= scale <= precision <= 38` with positive precision. Cast unsupported PostgreSQL types such as arrays and intervals to text. Temporal values assume ISO output, and bytea uses PostgreSQL's hex format.

## Logo

The logo is [Neon's logomark](https://neon.com/brand), a trademark of Neon, and shows which service the extension queries.
The extension is not made or endorsed by Neon.

## Build and test

```sh
bazel build //:neon         # bazel-bin/neon.wasm
bazel test //...            # native host, browsers, Clippy and rustfmt
bazel run @dbdcx//bazel:rustfmt
```

The default tests need no Neon account. [Hyper tests](../tests/hyper) run SQL on the extension in Hyper. [Browser tests](../tests/browser.mjs) run the component in Chromium,
Firefox and WebKit against a [loopback SQL endpoint](../tests/server.rs). The SDK's browser build requires Bash
4 or newer and a supported Playwright build for each browser. On macOS 27 the pinned SDK has no WebKit archive.
To run the checks that need no browser, use `bazel test //:query_test //:clippy_test //:rustfmt_test`.

### Local PostgreSQL and live Neon

[Docker Compose](../tests/local/compose.yaml) starts PostgreSQL 15 with temporary storage and the [community Neon proxy](https://github.com/TimoWilhelm/local-neon-http-proxy) on loopback.
Wait for the proxy to accept requests before running the test.

```sh
docker compose -p dbdc-neon-dev -f tests/local/compose.yaml up -d --wait
env -u NEON_DATABASE_URL bazel test //:live_test --nocache_test_results
docker compose -p dbdc-neon-dev -f tests/local/compose.yaml down
```

The [live test](../tests/live.rs) runs the compiled component in the SDK's native host. It checks 10,000 rows, discovers `pg_catalog.pg_views` and a SQL source, then supplies a combined join and its output schema to the executor. The test supplies the SQL that an optimizer would normally generate. It creates no database objects.

For manual calls, grant `http://127.0.0.1:4444` and use `postgres://postgres:postgres@db.localtest.me:5432/main`.
The driver maps `db.localtest.me` to loopback HTTP on port 4444 when the port is omitted or 5432. The browser
fixture uses an explicit ephemeral port. Use only disposable test credentials on this route.

To test against Neon, set `NEON_DATABASE_URL` in the environment and run
`bazel test //:live_test --nocache_test_results`. The old label `//:roundtrip_test` also works.

### How this repository uses the SDK

[MODULE.bazel](../MODULE.bazel) pins the SDK and repeats its Rust toolchain settings because Bazel takes them
from the root module. Update the SDK commit in the [build](../.github/workflows/build.yml) and
[release](../.github/workflows/release.yml) workflows at the same time. To use a local checkout, put
`common --override_module=dbdcx=/absolute/path/to/checkout` in `.bazelrc.user`.
