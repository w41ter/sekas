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

### Cluster operations

Use `ALTER` to set a desired state or configuration value, `EXECUTE` to
request an action, and `SELECT` to read the result. Use `HELP ALTER`,
`HELP EXECUTE`, or Tab completion to find the syntax. Prefix a supported
change with `EXPLAIN` to preview the current plan.

```sql
EXECUTE CLUSTER CHECK_RESTART WITH offline_nodes = (1, 2);
ALTER NODE 1 SET STATE = DRAINED;
SELECT * FROM node_maintenance WHERE node_id = 1;
ALTER NODE 1 SET STATE = ACTIVE;

EXPLAIN ALTER NODE 1 SET STATE = EVACUATED;
SELECT * FROM node_replicas WHERE node_id = 1 ORDER BY size_bytes DESC;
```

| Node target | Effect |
| --- | --- |
| `CORDONED` | Block new placement on the node. |
| `DRAINED` | Block new placement and keep transferring leaders off the node. |
| `EVACUATED` | Block new placement and replace the node's replicas on other nodes. |
| `ACTIVE` | Resume ordinary placement eligibility. |
| `DECOMMISSIONED` | Retire a node after its replica evacuation completes. |

The status query shows observed and desired state, groups with leaders or
replicas on the node, and current evacuation candidates or blockers. Restart
checks use recent replica reports and account for both voter sets during
joint consensus. Repeat the check immediately before stopping nodes. Run
replica evacuation after the Root voters have upgraded to a version that
understands the new evacuation states.

```sql
ALTER SCHEDULER SET automatic_placement = FALSE;
ALTER BALANCER_POLICY disk SET enabled = FALSE;
ALTER CLUSTER SET balancer.max_concurrent_tasks = 4;
ALTER CLUSTER SET balancer.max_concurrent_copy_bytes = 1073741824;
ALTER CLUSTER SET balancer.deadline.disk = 85;
ALTER CLUSTER SET balancer.deadline.disk = DEFAULT;
SELECT * FROM configuration;
```

Pausing automatic placement leaves active work, maintenance, and replica
repair eligible to progress. To pause ordinary placement for one Group, set
`ALTER GROUP <id> SET automatic_placement_paused_until_ms = <Unix time in milliseconds>`.
Use `DEFAULT` to clear an override. The copy budget uses estimated logical
bytes. An unknown-size or oversized copy reserves the entire budget so that
one such copy can still proceed.

```sql
EXECUTE GROUP 42 TRANSFER_LEADER WITH to_replica = 103;
EXECUTE REPLICA 101 MOVE WITH to_node = 9;
EXECUTE SHARD 5 MOVE WITH to_group = 42;
EXECUTE SHARD 5 SPLIT;
EXECUTE SHARD 5 MERGE WITH with_shard = 6;
SELECT * FROM jobs WHERE id = 851;
EXECUTE JOB 851 WAIT WITH timeout = '60s';
```

Placement actions return a job ID and request ID. Reuse the same
`request_id` argument after an ambiguous submission. The job table shows
the task's active stage or terminal result. `EXECUTE JOB <id> CANCEL`
applies before the first dispatch. `EXECUTE JOB <id> RETRY` rechecks a
failed or cancelled manual action against the current topology and
submits a new job. A timeout or Ctrl-C during `WAIT` ends the wait and
the job continues.

```sql
EXECUTE TABLE db.kv LOCATE WITH key = 'example';
EXECUTE TABLE db.kv INSPECT_INTENT WITH key = 'example', start_version = 123;
EXECUTE TRANSACTION 123 INSPECT;
EXECUTE REPLICA 103 SNAPSHOT;
SELECT * FROM local_replicas;
SELECT * FROM local_snapshots;
```

Use `key_hex` in place of `key` for binary keys. Use
`--local-addr 127.0.0.1:21805` to inspect or snapshot replicas on a
particular node while Root is unavailable. A local Raft snapshot captures
one replica's applied state.

To run one statement from a script and get JSON output, use

```sh
sekas shell --addrs 127.0.0.1:21805 --format json --execute 'SELECT * FROM scheduler'
```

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
