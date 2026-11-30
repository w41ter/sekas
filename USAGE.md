# Sekas usage

Start a local node using the [quick start](README.md#quick-start).

## Shell

Connect the shell to a running node.

```sh
cargo run -- shell --addrs 127.0.0.1:21805
```

The shell sends Root administration requests to the node's Admin HTTP service.
`GET`, `PUT`, and `DELETE` use the Sekas KV client. Use `--connection-timeout`
and `--rpc-timeout` to set timeouts in seconds. System table data is also
available directly over HTTP.

```sh
curl http://127.0.0.1:21805/admin/groups
curl 'http://127.0.0.1:21805/admin/replicas?group_id=0'
```

Send JSON bodies to create databases or tables or update balancer settings.
The Admin service redirects Root operations to its leader.

| Shell operation | HTTP method and path | JSON fields |
| --- | --- | --- |
| `CREATE DATABASE` | `POST /admin/databases` | `name`, optional `if_not_exists` |
| `CREATE TABLE` | `POST /admin/tables` | `database`, `name`, optional `if_not_exists` |
| `CONFIG` | `POST /admin/balancer` | `key` within the balancer config, `value` |

Add `-L` to `curl` to follow the redirect from a follower.

Type `HELP` to list commands or `HELP SET` to see the shell settings.

### Query system tables

Use `HELP SELECT` to find the available system tables and `DESCRIBE` to see a
table's column names and types.

```sql
DESCRIBE databases;
SELECT * FROM databases WHERE name == 'db';
SELECT name, num_shards FROM databases ORDER BY num_shards DESC LIMIT 5;
SELECT * FROM groups WHERE read_bytes_per_sec >= 10KiB;
```

`WHERE` accepts `=`, `==`, `!=`, `<>`, `<`, `<=`, `>`, and `>=`. Quote text
values and write numbers without quotes. Byte counts and rates display with
binary units, such as `8.00 KiB` and `10.00 KiB/s`. In comparisons, use a
bare number in bytes or bytes per second, or attach a suffix such as `KiB`
or `MiB`. Byte rates also accept `/s` after the unit. Byte counts must resolve
to a whole number of bytes.

Sorting uses the column's type, puts missing values last, and defaults to
ascending order. `LIMIT` applies after filtering and sorting.

Queries against `tables` require `WHERE database = '<name>'`. Queries against
`shards` and `replicas` require `WHERE group_id = <id>`.

### Shell request tracing

Tracing defaults to off in each session. Use `SET TRACE ON` to print timing
trees for subsequent `GET`, `PUT`, and `DELETE` commands to stderr. Use
`SET TRACE OFF` to stop tracing subsequent commands.

```sql
CREATE DATABASE IF NOT EXISTS trace_demo;
CREATE TABLE IF NOT EXISTS trace_demo.kv;
SET TRACE ON;
PUT "a" "1" INTO trace_demo.kv;
GET "a" FROM trace_demo.kv;
SET TRACE OFF;
```

Run the shell and nodes from a version that supports trace replies. The nodes
return server spans in the RPC reply, and the shell displays them under the
corresponding client call. `Duration` is measured where the span ran. Remote
`Start` offsets are aligned to the caller's response receipt time, and client
RPC durations include the cost of collecting and returning the trace.

To also print sampled spans in node logs, start the nodes with
`sekas start --trace` alongside their usual arguments. Use `trace_id` to match
node log entries to the shell output.

## Benchmarks

With Sekas running, use the same preset for both phases. Load creates the
database and table if needed and populates the initial rows. Run executes the
configured workload against that table and reports throughput and latency.

From the repository root, load and run the uniform read-heavy preset.

```sh
workload=conf/workloads/read-heavy-uniform.toml
cargo run --release -- bench --conf "$workload" --phase load
cargo run --release -- bench --conf "$workload" --phase run
```

See the [benchmark workload guide](conf/workloads/README.md) for other presets,
configuration options, and Prometheus scraping. Use [perf-lab](docs/perf-lab.md)
for local performance baselines and regression checks.
