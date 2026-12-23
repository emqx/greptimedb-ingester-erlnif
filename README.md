# GreptimeDB Ingester Erlang Library (NIF)

High-performance Erlang client for [GreptimeDB](https://greptime.com/), built on top of the official Rust Ingester SDK using NIFs (Native Implemented Functions). This library is designed to offer superior performance by leveraging the Rust SDK's efficiency while providing a friendly Erlang API.

## Features

- **High Performance**: Direct binding to the Rust Ingester SDK with one shared Tokio runtime and asynchronous network tasks.
- **Async & Sync API**: Flexible API supporting both blocking calls and non-blocking async callbacks.
- **Stream Ingestion**: Efficient streaming support for high-throughput data ingestion.
- **Connection Pooling**: Robust connection management implemented in Erlang using ecpool.
- **SQL Execution**: Execute DDL and SQL queries directly.
- **Full Type Support**: Supports all GreptimeDB data types including Int8-64, Float32/64, Boolean, String, Binary, Date, Datetime, JSON/JSON2, and Timestamps with various precisions.

## Compatibility

This branch is tested against GreptimeDB **v1.2.1**. JSON2 support requires
GreptimeDB v1.2.1 or newer; older server versions are not covered by CI.

## Installation

Add `greptimedb_rs` to your `rebar.config` dependencies:

```erlang
{deps, [
    {greptimedb_rs, {git, "https://github.com/emqx/greptimedb-ingester-erlnif", {branch, "main"}}}
]}.
```

## Basic Usage

### 1. Start the Application

Ensure the application is started before using it:

```erlang
application:ensure_all_started(greptimedb_rs).
```

### 2. Connect to GreptimeDB

Initialize the client with your GreptimeDB endpoint configuration.

**Basic Connection:**

```erlang
Opts = #{
    endpoints => [<<"127.0.0.1:4001">>], % List of gRPC endpoints
    dbname => <<"public">>,
    pool_size => 8,       % Optional: Number of pooled client instances
    pool_type => random   % Optional: 'random' or 'round_robin'
},
{ok, Client} = greptimedb_rs:start_client(Opts).
```

**Additional Insert Options:**

`start_client/1` also accepts:

- `ts_column` (optional): Timestamp column name used when auto-creating tables. Default is `<<"ts">>`.
- `ttl` (optional): TTL hint for auto-created tables. Example: `<<"3 days">>`.

**Operation Timeouts:**

- `request_timeout`: Positive milliseconds for query and insert; default `10000`.
- `stream_timeout`: Positive milliseconds for stream start, write and close; default `30000`.

RPC timeouts are controlled by the operation deadline rather than the SDK's default 10-second request timeout. The SDK retains its connection establishment timeout. The streaming writer's internal timeout follows `stream_timeout`; the operation deadline also includes queueing and conversion time.

The deadline starts when the public API accepts the call and includes library queueing, schema discovery, RPC and response consumption. Query/insert/write timeouts return `{error, timeout}` or invoke the existing asynchronous callback with that result. Stream start and close retain their existing best effort public return semantics.

The deadline also includes input submission, but copying terms into `OwnedEnv`
is synchronous and cannot be interrupted. Large inputs can delay timeout delivery
until the NIF returns, even on a dirty CPU scheduler. Callers should bound each
submitted batch; the timeout is not a hard wall-clock bound for input copying.

Timeouts cancel local work and do not undo writes already accepted by the server. Uncertain writes are not automatically retried. After a streaming write timeout or error, establish a new writer using `stream_start/3` before writing again.

### Shared runtime

All pools share one Tokio runtime. Queries, inserts and streaming requests run as `Send` tasks on Tokio workers. Defaults are two Tokio workers, one runtime lifecycle thread, and two codec workers for row conversion and large query result encoding. Structurally bounded small submissions (at most 128 rows and 16 KiB of binary data) avoid a dirty CPU scheduler handoff. Small inserts and streaming batches against schemas of at most eight short column names can convert inline in their Tokio task; other conversions use codec workers. The lifecycle thread handles shutdown and writer draining.

Configure worker counts before starting the application:

```erlang
application:load(greptimedb_rs),
application:set_env(greptimedb_rs, runtime_workers, 2),
application:set_env(greptimedb_rs, codec_workers, 2),
application:ensure_all_started(greptimedb_rs).
```

Both settings accept 1–64 and take effect on application restart. The codec pool accepts at most `2 * codec_workers` queued and running jobs; additional operations wait asynchronously within their deadline. Running codec work finishes before its client slot is released after cancellation.

Query replies encode inline only within a budget of 256 rows in total, eight
columns per batch and 16 KiB of estimated Arrow array memory. The budget check
examines at most 256 batches and only flat array types; other replies use codec
workers. Shared buffer capacity can conservatively select the codec path even
when the returned values are small.

Application startup returns an error when native runtime creation fails. Connections
attempted during runtime startup or shutdown fail promptly rather than waiting for
native threads to start or exit. A poisoned native client state lock closes that
client and cancels its active request while retaining codec work until reclamation.
The affected pool connection must be recreated. Async callback exceptions are logged
as `greptimedb_callback_failed`; the worker continues processing requests.

Stopping a pool rejects new requests, cancels active queries and inserts, and lets
active stream writes/closes finish before flushing remaining writers. These waits
share one `stream_timeout` deadline; expiry cancels unfinished work. ecpool
can force termination earlier (currently about 300ms per connection). Call
`stream_close/1` explicitly before stopping when more time is needed; its existing
public return value still suppresses finish errors.

Normal application shutdown finishes idle stream writers alongside active stream
operations, including writers returned by those operations, before closing the
runtime. The application setting `shutdown_timeout` provides one total
deadline starting when native shutdown is signalled (default `5000`ms, range
`1`–`30000`ms). In-flight stream write/close operations share this deadline;
queries and inserts are cancelled. Expiry cancels unfinished drains; failed writes
are not retried.
Running codec jobs still need to finish safely, so this setting does not impose a
hard limit on total shutdown time. Abnormal runtime owner exits skip writer draining.
Clients with `auto_reconnect` can reconnect after a runtime owner restart.

**Connection with Authentication:**

```erlang
Opts = #{
    endpoints => [<<"127.0.0.1:4001">>],
    dbname => <<"public">>,
    username => <<"greptime_user">>,
    password => <<"greptime_pwd">>
},
{ok, Client} = greptimedb_rs:start_client(Opts).
```

**Connection with TLS:**

```erlang
Opts = #{
    endpoints => [<<"127.0.0.1:4001">>],
    dbname => <<"public">>,
    tls => true,
    % Optional: Paths to certificates
    ca_cert => <<"/path/to/ca.crt">>,
    client_cert => <<"/path/to/client.crt">>,
    client_key => <<"/path/to/client.key">>
},
{ok, Client} = greptimedb_rs:start_client(Opts).
```

Notes:
- `ca_cert`, `client_cert`, and `client_key` are optional configuration fields.
- `ca_cert` may still be required to verify the server certificate when the server uses a self-signed certificate or a private CA. If the server certificate chains to a CA already trusted by the system, `ca_cert` can usually be omitted.
- `client_cert` and `client_key` must be provided together when enabling mTLS.

### 3. Prepare Data

Rows are represented as maps with specific atom keys:
- **Required**: `timestamp` (or `ts`) - timestamp value
- **Optional**: `tags` - map of tag columns
- **Required**: `fields` - map of field columns

**Important**: The top-level keys (`:timestamp` or `:ts`, `:tags`, `:fields`) must be atoms for optimal performance. Column names within `:tags` and `:fields` should be binaries.

```erlang
Row = #{
    timestamp => os:system_time(millisecond),  % or use 'ts' instead
    tags => #{
        <<"host">> => <<"server-01">>,
        <<"region">> => <<"us-west">>
    },
    fields => #{
        <<"cpu_usage">> => 85.5,
        <<"memory_usage">> => 1024,
        <<"is_active">> => true
    }
}.
```

#### JSON and JSON2 Fields

Legacy `JSON` columns accept a binary or string containing a JSON document.
JSON2 columns require GreptimeDB **v1.2.1 or newer** and use a structured
`{json2, JsonBinary}` value when the table does not exist yet:

```erlang
Json2Row = #{
    timestamp => os:system_time(millisecond),
    fields => #{
        <<"payload">> => {json2, <<"{\"name\":\"alice\",\"age\":30}">>}
    }
}.
```

For an existing JSON2 column, a plain JSON binary is also accepted.

Important constraints:

- JSON2 columns require append-only tables. Auto-created JSON2 tables get
  `append_mode=true`; existing tables must already be append-only. This also
  applies when adding a new JSON2 field to an existing table.
- The streaming/bulk API does not support JSON2. Use `insert/3` or
  `insert_async/4` instead.
- JSON2 documents deeper than `serde_json`'s default 128-level recursion limit
  are currently rejected on the client side.

### 4. Insert Data

#### Synchronous Insert
Blocks the calling process until the insert is confirmed.

```erlang
Table = <<"system_metrics">>,
Rows = [Row], % Insert a list of rows
{ok, AffectedRows} = greptimedb_rs:insert(Client, Table, Rows).
```

Use `insert/4` or `insert_async/5` to specify the unit of each row's
`timestamp` (or `ts`) value. Supported units are `s`, `ms`, `us`, and `ns`.
The driver uses this unit for the time index when it creates a table.

```erlang
TableUs = <<"system_metrics_us">>,
RowsUs = [Row#{timestamp => os:system_time(microsecond)}],
{ok, AffectedRows} = greptimedb_rs:insert(Client, TableUs, RowsUs, us).
```

For an existing table, the unit must match the time index, regardless of the
column name. The driver checks the unit before sending any rows. It never
rescales timestamps. An empty batch completes with `{ok, 0}` without a schema lookup.

For example, a request in microseconds for a table with a millisecond time
index returns an error that matches this pattern. For `insert_async/5`, the
callback receives the error.

```erlang
{error, {greptimedb_error, #{
    kind := invalid_argument,
    source := timestamp_precision_mismatch,
    stage := insert,
    requested_precision := us,
    actual_precision := ms,
    write_outcome := not_sent,
    retry_hint := false
}}}
```

When you specify a timestamp unit, each column must have one role across the
batch and match the existing table. A tag cannot also be a field. Supply the
time index only through the row's top-level `timestamp` or `ts` key. For a new
table the time index defaults to `ts` unless you configure `ts_column`.
A conflict returns `column_role_mismatch` with `write_outcome = not_sent`.

With `insert/3` and `insert_async/4`, supply timestamps in the existing
table's time index unit. These calls use milliseconds when creating a table.

### Error contract

Errors originating in the GreptimeDB SDK are returned as structured facts:

```erlang
{error, {greptimedb_error, #{
    domain => greptimedb,
    kind => transport,
    source => server,
    code => unavailable,
    stage => insert,
    write_outcome => unknown,
    retry_hint => true,
    message => <<"...">>
}}}
```

The driver passes through the SDK's `retry_hint` for SDK errors and sets it to
`false` for precision mismatches. Check `write_outcome` before deciding whether
to retry. In particular, `write_outcome => unknown` means the request may
or may not have been applied. Retrying it is at-least-once and can duplicate or
overwrite rows depending on the target table's merge mode.

Errors that occur before a write is submitted, such as a metadata query
failure, row validation, or schema conversion, use
`write_outcome => not_sent`. Query errors use
`write_outcome => unknown` because `query/2` can execute mutating SQL such as
`CREATE TABLE` or `DROP TABLE`. Client-side NIF errors may continue to use their
existing `nif_error`, timeout, cancellation, or string representations.

#### Asynchronous Insert
Returns immediately with the connection pid after the request is submitted.
The provided callback is executed upon completion. A pool submission failure
returns `{error, Reason}` instead.

```erlang
% Define a callback function
% Callback signature: fun(CallbackArgs..., Result)
Callback = {fun(Ref, Result) ->
    io:format("Insert finished for ~p: ~p~n", [Ref, Result])
end, [make_ref()]},

% Returns {ok, ConnPid} where ConnPid is the connection process handling the request
{ok, ConnPid} = greptimedb_rs:insert_async(Client, Table, Rows, Callback).

% Specify the timestamp unit for this batch:
TableUs = <<"system_metrics_us">>,
AsyncRowsUs = [Row#{timestamp => os:system_time(microsecond)}],
{ok, ConnPidUs} = greptimedb_rs:insert_async(Client, TableUs, AsyncRowsUs, us, Callback).
```

### 5. Schema-less Insertion & Safety

The library leverages the schema-less API of the Rust SDK to simplify data writing while ensuring data integrity.

-   **Automatic Schema Inference**: If the target table does not exist, the SDK automatically infers the schema from the provided data and creates the table.
-   **Strict Type Validation**: If the table exists, the provided data is strictly validated against the server's schema.
-   **Conflict Handling**:
    -   **Type Mismatch**: Inserting incompatible types (e.g., a String into an Integer column) will return an explicit error.
    -   **Integer Overflow**: Values exceeding the range of the target column (e.g., inserting `1000` into an `Int8` column) will strictly return an error `{error, {nif_error, Reason}}`, preventing silent data corruption or `nil` insertion.

## Streaming Usage

Streaming is recommended for high-volume data ingestion. It establishes a persistent stream to the server.

### 1. Start a Stream
Start a stream on an existing table. Stream writes use the unit of the table's
time index and take no precision argument.

```erlang
{ok, Stream} = greptimedb_rs:stream_start(Client, Table, Row).
```

`stream_start/3` returns `{error, Reason}` if any worker fails to initialize the
stream. JSON2 tables are explicitly rejected by this path; use `insert/3`
instead.

### 2. Write to Stream

```erlang
% Synchronous Write - blocks until complete
ok = greptimedb_rs:stream_write(Stream, Rows).

% Asynchronous Write - returns immediately with connection pid
{ok, ConnPid} = greptimedb_rs:stream_write_async(Stream, Rows, Callback).
```

### 3. Close Stream
Always close the stream to flush any buffered data and release resources.

```erlang
greptimedb_rs:stream_close(Stream).
```

## Executing SQL

You can execute SQL statements (like `CREATE TABLE`, `DROP TABLE`, or `SELECT`) using the `query/2` function. The API ensures that the returned result set is formatted into correct Erlang terms (e.g., integers, floats, binaries) that strictly match the database column types.

### Synchronous Query

**DDL (Data Definition Language):**

```erlang
Sql = <<"CREATE TABLE IF NOT EXISTS system_metrics (
    ts TIMESTAMP TIME INDEX,
    host STRING,
    cpu_usage DOUBLE,
    PRIMARY KEY(host)
) ENGINE=mito">>,

{ok, _} = greptimedb_rs:query(Client, Sql).
```

**DQL (Data Query Language):**

```erlang
Query = <<"SELECT * FROM system_metrics LIMIT 10">>,
{ok, Result} = greptimedb_rs:query(Client, Query).
```

### Asynchronous Query

Returns immediately with the connection pid. The provided callback is executed upon completion.

```erlang
Callback = {fun(Ref, Result) ->
    io:format("Query finished for ~p: ~p~n", [Ref, Result])
end, [make_ref()]},

{ok, ConnPid} = greptimedb_rs:query_async(Client, Sql, Callback).
```

## Supported Data Types

The library supports automatic mapping from Erlang terms to GreptimeDB types based on the table schema.

| GreptimeDB Type  | Erlang Type                                 | Example                   |
|:-----------------|:--------------------------------------------|:--------------------------|
| `String`         | Binary / String                             | `<<"hello">>` / `"hello"` |
| `Boolean`        | Boolean                                     | `true`, `false`           |
| `Int8/16/32/64`  | Integer                                     | `123`, `-456`             |
| `UInt8/16/32/64` | Integer                                     | `123`                     |
| `Float32/64`     | Float                                       | `123.45`                  |
| `Binary`         | Binary                                      | `<<1, 2, 3>>`             |
| `Date`           | Integer (Days since epoch)                  | `19700`                   |
| `Datetime`       | Integer (Milliseconds since epoch)          | `1678888888000`           |
| `Timestamp`      | Integer (Units depend on column definition) | `1678888888000`           |
| `JSON` (legacy)  | Binary / String containing a JSON document  | `<<"{\"a\":1}">>`         |
| `JSON2`          | `{json2, JsonBinary}` for new tables; plain JSON binary for existing JSON2 columns | `{json2, <<"{\"a\":1}">>}` |

Row inserts encode supported columns using the existing table schema, even when
other columns have unsupported types such as `DECIMAL`. Omit unsupported columns
from the input; explicitly providing one, including a `nil` or `undefined` value,
rejects the entire batch before it is sent. Omitted columns remain subject to
database defaults and constraints. Bulk writes require a fully supported schema.

Schema discovery errors are returned to the caller. Local type inference is used
only when GreptimeDB confirms that the table does not exist.

## Known Limitations

- **Sparse bulk timestamps**: bulk writes with timestamps spread across many
  hourly windows use significantly more memory and latency in the current Rust
  SDK. Tracked upstream in
  [greptimedb-ingester-rust#63](https://github.com/GreptimeTeam/greptimedb-ingester-rust/issues/63).
- **Native JSON2 type hints/defaults**: native JSON2 inserts can bypass JSON2
  column defaults and, with `max_auto_expanded_paths=0`, a mismatched value can
  panic the database worker. Tracked in
  [erlnif#29](https://github.com/emqx/greptimedb-ingester-erlnif/issues/29).
- **Legacy JSON validation cost**: legacy JSON documents are parsed for
  validation with a depth-safe parser. Extremely deep or large documents can
  still consume significant CPU and memory; the server's own limits apply.
- **Cached mixed-batch defaults**: defaults are cached per connection and
  revalidated against the current `DESCRIBE` fingerprint on every mixed batch.
  Changes that alter the rendered default invalidate immediately. A change from
  no default to an empty-string default can be invisible in `DESCRIBE` and may
  take up to the 5-second cache TTL to observe.

## Performance Tips

For optimal performance, consider these best practices:

1. **Use Large Batches**: Batch 5,000-10,000 rows per insert for best throughput. Larger batches reduce NIF boundary crossing overhead.

2. **Use Async Operations**: For high-throughput scenarios, use `insert_async/4` or `stream_write_async/3` with connection pooling to achieve maximum parallelism.

3. **Use Atom Keys**: Always use atom keys (`:timestamp`, `:ts`, `:tags`, `:fields`) in row maps. Binary keys are no longer supported and atom keys provide ~50% faster map lookups.

4. **Connection Pooling**: Each pool worker owns a client instance; all pools share the library Tokio runtime. `pool_size` controls client concurrency (default: 8); the SDK manages the underlying TCP/gRPC connections.

5. **Stream for Bulk Ingestion**: For continuous high-volume writes, use streaming API (`stream_start/3`, `stream_write/2`) which maintains persistent connections and reduces connection overhead.

### Benchmark Results

Typical performance on a modern system (using 1M rows total):

| Operation                      | Throughput (rows/s) |
|:-------------------------------|--------------------:|
| `insert` (pool=1)              |            260,000+ |
| `insert_async` (pool=16)       |            935,000+ |
| `stream_write_async` (pool=16) |            818,000+ |

**Note**: Performance varies based on network latency, server capacity, data complexity, and batch size.

## Cleanup

Stop the client to close all connections.

```erlang
greptimedb_rs:stop_client(Client).
```

## Development checks

`make fmt` formats Erlang code and checks Rust formatting. `make lint` runs Elvis
against Erlang sources, headers, tests and `rebar.config`; rules are in
`elvis.config`. GitHub CI checks both formatting and Elvis rules.

## Regression tests

Run the real network fault, runtime lifecycle and codec cancellation tests using a GreptimeDB executable:

```bash
make regression GREPTIME_BIN=/path/to/greptime
```

The Common Test suite starts and stops its own local database and transparent HTTP/2 fault proxy. Results use the standard Common Test report. Existing TCP, TLS and authentication suites run with `make ct-docker`.

### Performance regression benchmark

On Linux, run the ten query, synchronous/asynchronous insert and streaming scenarios
against a local GreptimeDB executable:

```bash
make benchmark GREPTIME_BIN=/path/to/greptime
```

To compare with a separately built baseline, set `BASELINE_APP` to its application
directory containing `ebin/` and `priv/`:

```bash
BASELINE_APP=/path/to/baseline/_build/default/lib/greptimedb_rs \
  make benchmark GREPTIME_BIN=/path/to/greptime
```

The benchmark runs three rounds with alternating version order and a fresh VM and
database for every scenario. Each run checks results and stored row counts. Stream
timing includes finish and acknowledgements. Stream callers use the pool's writers
(four by default, one per connection), all sharing one Tokio runtime. CSV output
includes throughput, P50/P95/P99, client/server CPU time, sampled
RSS and thread counts. Logs and build hashes are retained in the printed output directory.

Optional environment settings: `BENCH_ROUNDS` (1–10, default 3), `BENCH_CASE`
(for example `stream5000`), `BENCH_POOL_SIZE` (default 4), `BENCH_RUNTIME_WORKERS`
and `BENCH_CODEC_WORKERS` (both default 2), and `BENCH_OUT` (a fresh output directory).
`BENCH_APP` can select an already built current application when invoking
`bash scripts/benchmark.sh` directly. Worker settings apply to the shared-runtime
version; the baseline retains its runtime implementation.

CPU time measures equal completed work. RSS includes BEAM, NIF and prebuilt input
data; `ready_rss_kb` is measured after input preparation, while `pool_idle_rss_kb`
is measured before it. Peak RSS is sampled every 20ms. Compare round medians and
latency distributions; short runs on shared machines are not a strict CI performance
gate. This benchmark runs manually; the correctness regression suite runs in CI.
