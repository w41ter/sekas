#!/usr/bin/env python3
"""Generate the Sekas Grafana dashboard."""

import argparse
import sys
from dataclasses import dataclass

from grafanalib._gen import write_dashboard
from grafanalib.core import (
    BYTES_FORMAT, Dashboard, GRAPH_TOOLTIP_MODE_SHARED_CROSSHAIR,
    GridPos, RowPanel, SECONDS_FORMAT, Stat, Table, TableSortByField, Target, Template, Templating,
    Time, TimeSeries,
)
from grafanalib.formatunits import BYTES_SEC, OPS_PER_SEC, REQUESTS_PER_SEC

PROMETHEUS = {"type": "prometheus", "uid": "${prometheus}"}
SERVER = ('job=~"${job:regex}"',)
NODE = (*SERVER, 'instance=~"${instance:regex}"', 'host=~"${host:regex}"')
CLIENT = ('job=~"${client_job:regex}"',)
HOST = ('job=~"${host_job:regex}"', 'host=~"${host:regex}"')
DISK = (*HOST, 'device=~"${disk_device:raw}"', 'device!~"loop.*|ram.*"')
NETWORK = (*HOST, 'device=~"${net_device:raw}"', 'device!="lo"')
WINDOW = "${rate_window:raw}"
TOP = "${top_n:raw}"
PERCENT = "percentunit"
WHOLE_PERCENT = "percent"
ZERO_BASE_UNITS = {BYTES_FORMAT, BYTES_SEC, OPS_PER_SEC, REQUESTS_PER_SEC, PERCENT, WHOLE_PERCENT}
CACHE_HIT = 'result="hit"'
SCHEDULABLE = 'type="schedulable"'

OPERATION_COLORS = {
    "get": "#5794F2",
    "scan": "#B877D9",
    "put": "#73BF69",
    "delete": "#E0B400",
    "commit": "#F2495C",
    "write": "#73BF69",
    "prepare_intent": "#FF9830",
    "commit_intent": "#F2495C",
    "clear_intent": "#B877D9",
    "locate": "#5794F2",
    "alloc_txn_id": "#E0B400",
}


@dataclass
class Row:
    title: str
    panels: list
    columns: int = 3
    height: int = 8


def selector(metric, scope, *filters):
    return metric + "{" + ", ".join((*scope, *filters)) + "}"


def rate(metric, scope, *filters):
    return f"rate({selector(metric, scope, *filters)}[{WINDOW}])"


def aggregate(expr, labels=()):
    grouping = f" by ({', '.join(labels)})" if labels else ""
    return f"sum{grouping} ({expr})"


def total(metric, scope, *filters, by=()):
    return aggregate(rate(metric, scope, *filters), by)


def label(*names):
    return " / ".join("{{" + name + "}}" for name in names)


def series(title, queries, unit, description="", *, operation_colors=False,
           zero_baseline=False, axis_max=None):
    overrides = []
    if operation_colors:
        overrides = [
            {"matcher": {"id": "byRegexp", "options": f"/^{operation}( · | / |$)/"},
             "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": color}}]}
            for operation, color in OPERATION_COLORS.items()
        ]
    return TimeSeries(
        title=title,
        description=description,
        dataSource=PROMETHEUS,
        targets=[
            Target(datasource=PROMETHEUS, expr=expr, legendFormat=name, refId=chr(65 + i))
            for i, (expr, name) in enumerate(queries)
        ],
        unit=unit,
        valueMin=0 if zero_baseline or unit in ZERO_BASE_UNITS else None,
        valueMax=axis_max,
        drawStyle="line",
        colorMode="palette-classic-by-name",
        showPoints="never",
        maxDataPoints=600,
        tooltipMode="multi",
        tooltipSort="desc",
        legendDisplayMode="table",
        legendCalcs=["lastNotNull"],
        extraJson={"options": {"legend": {"sortBy": "Last *", "sortDesc": True}}},
        overrides=overrides,
    )


def stat(title, expr, description="", thresholds=()):
    return Stat(
        title=title, description=description, dataSource=PROMETHEUS,
        targets=[Target(datasource=PROMETHEUS, expr=expr, instant=True, refId="A")],
        graphMode="none", reduceCalc="lastNotNull", noValue="No data",
        color={"mode": "thresholds"} if thresholds else None,
        colorMode="value" if thresholds else "none",
        thresholds=[{"value": value, "color": color} for value, color in thresholds],
    )


def latency(metric, scope, *filters, by=(), name="", percentile=0.99, rank=None):
    count = total(f"{metric}_count", scope, *filters, by=by)
    summed = total(f"{metric}_sum", scope, *filters, by=by)
    buckets = total(f"{metric}_bucket", scope, *filters, by=(*by, "le"))
    average = f"({summed} / {count}) and ({count} > 0)"
    tail = f"histogram_quantile({percentile}, {buckets})"
    if percentile == 0.999:
        samples = f"increase({selector(f'{metric}_count', scope, *filters)}[{WINDOW}])"
        tail += f" and ({aggregate(samples, by)} >= 1000)"
    names = f"{name} · " if name else ""
    queries = [(average, f"{names}Avg"), (tail, f"{names}P{100 * percentile:g}")]
    return [(ranked(expr, rank), legend) for expr, legend in queries]


def latency_panel(title, metric, scope, *filters, by=(), percentile=0.99, rank=None,
                  description="", unit=SECONDS_FORMAT):
    if percentile == 0.999:
        description += " P99.9 is displayed with at least 1,000 observations in the rate window."
    return series(
        title, latency(metric, scope, *filters, by=by, name=label(*by),
                       percentile=percentile, rank=rank),
        unit, description.strip(), operation_colors="type" in by or "method" in by,
    )


def rate_panel(title, metric, scope, *filters, by=(), unit=OPS_PER_SEC, rank=None, description=""):
    expr = total(metric, scope, *filters, by=by)
    return series(title, [(ranked(expr, rank), label(*by))], unit, description,
                  operation_colors="type" in by or "method" in by)


def gauge_panel(title, metric, scope, *filters, by=("instance",), unit="short", rank=None,
                description="", zero_baseline=False):
    expr = selector(metric, scope, *filters)
    return series(title, [(ranked(expr, rank), label(*by))], unit, description,
                  zero_baseline=zero_baseline)


def ranked(expr, rank):
    if rank is None:
        return expr
    ranking, match = rank
    return f"({expr}) and on ({', '.join(match)}) topk({TOP}, {ranking})"


def rate_rank(metric, scope, *filters, by=("instance",)):
    return total(metric, scope, *filters, by=by), by


def gauge_rank(metric, scope, *filters, by=("instance",)):
    expr = f"max_over_time({selector(metric, scope, *filters)}[{WINDOW}])"
    return f"max by ({', '.join(by)}) ({expr})", by


def rpc_panels(title, requests, duration, payload, scope, *filters, by=("type",), description="",
               percentile=0.999):
    return [
        rate_panel(f"{title} rate", requests, scope, *filters, by=by, unit=REQUESTS_PER_SEC,
                   description=description),
        latency_panel(f"{title} latency", duration, scope, *filters, by=by,
                      percentile=percentile, description=description),
        rate_panel(f"{title} payload", payload, scope, *filters, by=(*by, "direction"),
                   unit=BYTES_SEC, description=description),
    ]


def types(*values):
    return 'type=~"' + "|".join(values) + '"'


def logical_row(title, *operations, description=None):
    return Row(f"Client · {title}", rpc_panels(
        title, "client_database_request_total", "client_database_request_duration_seconds",
        "client_database_operation_bytes_total", CLIENT, types(*operations),
        description=description or "SDK operations including retries. Input and successful output are logical key/value bytes.",
    ))


def group_row(side, scope, metric, title, *operations):
    return Row(f"{side} · {title}", rpc_panels(
        title, metric + "_total", metric + "_duration_seconds", metric + "_bytes_total",
        scope, types(*operations),
        description=("Group RPC attempts from the client. Detached calls contribute their request and payload; use the Node row for their processing latency and response payload."
                     if side == "Client" else "Group RPCs processed by the selected nodes.")
        + " Payload is encoded protobuf. Write includes ordinary Write and LocalTxnWrite.",
    ))


def root_rpc_rows():
    rows = [
        Row("Client · Route lookup", [
            rate_panel("Route lookup calls", "client_route_lookup_duration_seconds_count", CLIENT, by=("kind",)),
            latency_panel("Route lookup latency", "client_route_lookup_duration_seconds", CLIENT, by=("kind",)),
            rate_panel("Key routing cache lookups", "client_route_key_cache_total", CLIENT, by=("result",)),
            series("Key routing cache hit ratio", [(
                f'{total("client_route_key_cache_total", CLIENT, CACHE_HIT)} / '
                f'{total("client_route_key_cache_total", CLIENT)}', "Hit ratio",
            )], PERCENT, axis_max=1),
            latency_panel("Locate batch admission wait", "client_locate_admission_duration_seconds", CLIENT),
            rate_panel("Coalesced lookup waiters", "client_locate_coalesced_waiters_total", CLIENT),
        ]),
    ]
    for method, title in (("locate", "Locate"), ("alloc_txn_id", "Version allocation")):
        match = f'method="{method}"'
        panels = rpc_panels(
            title, "root_client_rpc_attempts_total", "root_client_rpc_attempt_duration_seconds",
            "root_client_rpc_payload_bytes_total", CLIENT, match, by=("method",),
            description="Individual attempts submitted to the transport. Payload excludes framing.",
        )
        panels.append(rate_panel("Attempt errors by status", "root_client_rpc_errors_total",
                                 CLIENT, match, by=("code",)))
        if method == "locate":
            panels += [
                rate_panel("Locate batches after admission", "client_locate_batch_queries_count", CLIENT),
                rate_panel("Locate queries per second", "client_locate_batch_queries_sum", CLIENT),
                latency_panel("Queries per Locate batch", "client_locate_batch_queries",
                              CLIENT, unit="short"),
                latency_panel("Locate batch latency", "client_locate_rpc_duration_seconds", CLIENT,
                              description="After admission, includes Root discovery and redirects."),
            ]
        else:
            panels.append(latency_panel(
                "Client allocation latency", "root_client_alloc_txn_id_duration_seconds", CLIENT,
                description="Successful calls including discovery and redirects.",
            ))
        rows.append(Row(f"Client · Root {title}", panels))

        prefix = f"root_service_{method}_request"
        panels = [
            rate_panel(f"{title} server QPS", prefix + "_total", SERVER, unit=REQUESTS_PER_SEC),
            latency_panel(f"{title} server latency", prefix + "_duration_seconds",
                          SERVER, percentile=0.999),
            rate_panel(f"{title} server payload", "root_service_rpc_payload_bytes_total",
                       SERVER, match, by=("direction",), unit=BYTES_SEC),
            rate_panel("Server errors by status", "root_service_rpc_errors_total",
                       SERVER, match, by=("code",)),
        ]
        if method == "locate":
            panels += [
                rate_panel("Locate queries received per second", "root_service_locate_queries_sum", SERVER),
                gauge_panel("Locate work budget", "root_locate_work_units", SERVER, by=("kind",)),
                rate_panel("Locate quota rejections", "root_locate_admission_rejections_total", SERVER),
                latency_panel("Locate catalog rebuild latency", "root_locate_rebuild_duration_seconds", SERVER),
            ]
        else:
            panels += [
                rate_panel("Versions allocated per second", "root_service_allocated_versions_total", SERVER),
                rate_panel("Version range extensions per second", "root_version_range_extension_duration_seconds_count", SERVER),
                latency_panel("Version range extension latency", "root_version_range_extension_duration_seconds", SERVER),
                rate_panel("Version range extension failures", "root_version_range_extension_failures_total", SERVER),
            ]
        rows.append(Row(f"Root · {title} service", panels))
    return rows


def txn_rows():
    panels = [
        rate_panel("Commit attempts by path", "client_txn_duration_seconds_count", CLIENT, by=("path",),
                   description="Total includes local and distributed attempts and implicit Put/Delete commits."),
        rate_panel("Successful commit payload", "client_txn_committed_bytes_total", CLIENT,
                   by=("path",), unit=BYTES_SEC),
        latency_panel("Distinct written keys per commit", "client_txn_commit_keys", CLIENT, unit="short"),
    ]
    for path, title in (("commit", "All"), ("local", "Local"), ("distributed", "Distributed")):
        panels.append(latency_panel(f"{title} commit latency", "client_txn_duration_seconds", CLIENT,
                                    f'path="{path}"', percentile=0.999))
    local_phases = (
        ("Local route preparation", "client_txn_local_prepare_group_duration_seconds"),
        ("Local version allocation", "client_txn_local_alloc_version_duration_seconds"),
        ("Local Group request", "client_txn_local_group_request_duration_seconds"),
    )
    panels.append(series("Local transaction stage rates", [
        (total(metric + "_count", CLIENT), title) for title, metric in local_phases
    ], OPS_PER_SEC))
    panels += [latency_panel(f"{title} latency", metric, CLIENT) for title, metric in local_phases]
    metric = "client_txn_phase_duration_seconds"
    phases = [
        rate_panel("Distributed transaction stages per second", metric + "_count", CLIENT, by=("phase",)),
        latency_panel("Begin and commit record latency", metric, CLIENT, 'phase=~"begin|commit"', by=("phase",)),
        rate_panel("Transaction record write payload", "client_txn_record_payload_bytes_total",
                   CLIENT, by=("phase", "direction"), unit=BYTES_SEC,
                   description="Encoded Shard Write payload submitted to GroupClient and returned on successful calls."),
        latency_panel("Prepare intents latency", metric, CLIENT, 'phase="prepare"'),
        latency_panel("Transaction version allocation", metric, CLIENT,
                      'phase=~"allocate_start_version|allocate_version"', by=("phase",)),
        latency_panel("Intent cleanup dispatch", metric, CLIENT, 'phase="dispatch_commit_intents"'),
        latency_panel("Transaction recovery latency", metric, CLIENT,
                      'phase=~"finish_commit_intents|abort|clear_intents"', by=("phase",)),
    ]
    return [Row("Client · Commit and local fast path", panels),
            Row("Client · Distributed transaction stages", phases, columns=2)]


def replica_write_stage_row(title, request_types, *extra_stages):
    stage = "replica_write_stage_duration_seconds"
    by = ("type",) if len(request_types) > 1 else ("instance",)
    rank = None
    if by == ("instance",):
        rank = rate_rank(stage + "_count", NODE, types(*request_types), 'stage="evaluate"')

    def stage_panel(title, stage_name, stage_types=request_types):
        return latency_panel(title, stage, NODE, types(*stage_types),
                             f'stage="{stage_name}"', by=by, rank=rank)

    common_stages = (
        ("Write evaluation latency", "evaluate"),
        ("MVCC reads in writes", "mvcc_read"),
        ("Proposal preparation latency", "proposal_prepare"),
        ("Overlay residency", "overlay_resident"),
        ("Raft result latency", "raft_result"),
        ("Overlay cleanup latency", "overlay_cleanup"),
        ("Commit fence wait", "commit_fence"),
    )
    return Row(f"Replica · {title}", [
        stage_panel(*spec) for spec in (*common_stages, *extra_stages)
    ])


def replica_and_raft_rows():
    lock = "replica_group_lock_duration_seconds"
    proposal = "raftgroup_propose_duration_seconds"
    read_io = "replica_read_io_duration_seconds"
    replica_rank = rate_rank("node_service_group_request_total", NODE, types("write", "write_intent", "commit_intent"))
    # A follower can be slow even if it receives no Group write RPCs.
    rank = rate_rank("raftgroup_log_writer_write_duration_seconds_sum", NODE)

    return [
        Row("Replica · RocksDB read I/O", [
            rate_panel("Read I/O QPS", read_io + "_count", NODE, 'phase="read"', by=("type",),
                       description="Completed I/O tasks. A Write contributes one task per key read from RocksDB. A Scan contributes one task per page."),
            gauge_panel("Busy read workers", "replica_read_io_workers_busy", NODE,
                        by=("instance", "type"), zero_baseline=True),
            gauge_panel("Queued read tasks", "replica_read_io_tasks_queued", NODE,
                        by=("instance", "queue", "type"), zero_baseline=True),
            *[
                latency_panel(title, read_io, NODE, f'phase="{phase}"', by=("type",),
                              description=description)
                for title, phase, description in (
                    ("Read I/O queue wait", "queue", "Accumulated wait, including between Scan slices."),
                    ("Read I/O execution", "read", "Worker execution time, summed across Scan slices."),
                    ("Read I/O result handoff", "finish", "From read completion until the replica receives the result."),
                    ("Read I/O end to end", "total", "From submission until the replica receives the result."),
                )
            ],
        ]),
        Row("Replica · Metadata locks and row latches", [
            latency_panel(f"{kind} {phase}", lock, NODE, f'lock="{lock_name}"', f'phase="{phase}"',
                          by=("instance",), rank=replica_rank)
            for phase in ("wait", "hold")
            for kind, lock_name in (("Metadata read", "metadata_read"),
                                    ("Metadata write", "metadata_write"), ("Row latch", "row_latch"))
        ] + [
            rate_panel("Contended row latch acquisitions", lock + "_count", NODE,
                       'lock="row_latch"', 'phase="wait"', by=("instance",), rank=replica_rank),
            latency_panel("Initial row latch acquisition", "replica_row_latch_acquire_duration_seconds",
                          NODE, by=("instance",), rank=replica_rank),
        ]),
        replica_write_stage_row(
            "Local Txn Write", ("local_txn_write",),
            ("Pending intent wait", "pending_intent"),
            ("Intent resolution latency", "resolve_intent"),
            ("Local transaction finalization", "local_txn_finalize"),
        ),
        replica_write_stage_row(
            "Distributed Txn Intents", ("write_intent", "commit_intent", "clear_intent"),
            ("Pending intent wait", "pending_intent", ("write_intent",)),
            ("Intent resolution latency", "resolve_intent", ("write_intent",)),
            ("Shard forwarding latency", "forward"),
        ),
        replica_write_stage_row(
            "Group Write", ("write",),
            ("Shard forwarding latency", "forward"),
        ),
        Row("Raft · Proposal, persistence and apply", [
            rate_panel("Proposal results", "raftgroup_propose_total", NODE, by=("type",)),
            latency_panel("Successful proposal latency", proposal, NODE, 'type="ok"',
                          by=("instance",), percentile=0.999, rank=rank,
                          description="Elapsed time from proposal enqueue through successful apply."),
            rate_panel("Accepted proposal payload", "raftgroup_propose_bytes_total", NODE,
                       by=("instance",), unit=BYTES_SEC, rank=rank),
            gauge_panel("Proposals queued", "raftgroup_proposals_queued", NODE, rank=rank),
            latency_panel("Proposal wait to dequeue", "raftgroup_proposal_queue_duration_seconds",
                          NODE, by=("instance",), rank=rank,
                          description="Time from proposal enqueue until the Raft worker dequeues it."),
            latency_panel("Accepted proposal size", "raftgroup_proposal_size_bytes", NODE,
                          by=("instance",), rank=rank, unit=BYTES_FORMAT),
            latency_panel("Raft worker request handling",
                          "raftgroup_worker_consume_requests_duration_seconds",
                          NODE, by=("instance",), rank=rank,
                          description="Time draining and handling a batch of Raft worker requests after wakeup; excludes idle wait for the next wakeup."),
            latency_panel("Raft advance", "raftgroup_worker_advance_duration_seconds",
                          NODE, by=("instance",), rank=rank,
                          description="Time in Raft advance: taking Ready, applying committed entries, and preparing log entries. Apply batch latency is included."),
            latency_panel("Apply batch latency", "raftgroup_worker_apply_duration_seconds",
                          NODE, by=("instance",), rank=rank,
                          description="Time applying committed entries inside Raft advance."),
            latency_panel("Apply entries per batch", "raftgroup_worker_apply_entries_size",
                          NODE, by=("instance",), rank=rank, unit="short"),
            latency_panel("Post-advance handling", "raftgroup_worker_post_advance_duration_seconds",
                          NODE, by=("instance",), rank=rank,
                          description="Time completing Raft advance after the log write, including sending persisted messages."),
            latency_panel("Raft worker log write round trip", "raftgroup_worker_write_duration_seconds",
                          NODE, by=("instance",), rank=rank,
                          description="Time from submitting a log batch to the log writer until persistence completes, including queue wait."),
            gauge_panel("Log writer requests queued", "raftgroup_log_writes_queued", NODE, rank=rank),
            latency_panel("Log writer queue wait", "raftgroup_log_writer_queue_duration_seconds",
                          NODE, by=("instance",), rank=rank),
            latency_panel("Log writer batch persistence", "raftgroup_log_writer_write_duration_seconds",
                          NODE, by=("instance",), rank=rank),
            latency_panel("Log writer merged batch size", "raftgroup_log_writer_batch_bytes_size",
                          NODE, by=("instance",), rank=rank, unit=BYTES_FORMAT),
            rate_panel("Raft engine write throughput", "raft_engine_log_write_bytes_total", NODE,
                       by=("instance",), unit=BYTES_SEC, rank=rank),
            rate_panel("Proposal queue rejections", "raftgroup_proposal_enqueue_rejections_total",
                       NODE, by=("instance",), rank=rank),
        ]),
        Row("Raft · Read barriers", [
            rate_panel("Read barriers by policy", "raftgroup_read_total", NODE, by=("type",)),
            latency_panel("Lease read barrier", "raftgroup_read_duration_seconds", NODE, 'type="lease_based"'),
            latency_panel("ReadIndex barrier", "raftgroup_read_duration_seconds", NODE, 'type="read_index"'),
        ]),
    ]


def request_rows():
    watch = 'type="watch_key"'
    client_watch = 'type="watch"'
    return [
        logical_row("Point reads", "get"),
        logical_row("Single-key writes", "put", "delete"),
        logical_row("Explicit transaction commits", "commit"),
        logical_row("Shard scans", "scan"),
        logical_row("Range streams", "range",
                    description="From stream creation to producer completion or cancellation. Includes buffer wait; output counts bytes queued for the caller."),
        *root_rpc_rows(),
        group_row("Client", CLIENT, "group_client_group_request", "Group point reads", "get"),
        group_row("Client", CLIENT, "group_client_group_request", "Group scans", "scan"),
        group_row("Client", CLIENT, "group_client_group_request", "Group writes", "write"),
        group_row("Client", CLIENT, "group_client_group_request", "Group intent RPCs",
                  "query_intent", "prepare_intent", "commit_intent", "clear_intent"),
        *txn_rows(),
        Row("Client · Group retries and watch streams", [
            rate_panel("Group retries by reason", "group_client_retry_reason_total", CLIENT, by=("reason",)),
            rate_panel("Root leader redirects", "root_client_redirects_total", CLIENT),
            rate_panel("Watch RPC starts", "group_client_group_request_total", CLIENT, client_watch),
            rate_panel("Watch RPC payload", "group_client_group_request_bytes_total",
                       CLIENT, client_watch, by=("direction",), unit=BYTES_SEC),
        ]),
        group_row("Node", NODE, "node_service_group_request", "Group point reads", "get"),
        group_row("Node", NODE, "node_service_group_request", "Group scans", "scan"),
        group_row("Node", NODE, "node_service_group_request", "Group writes", "write"),
        group_row("Node", NODE, "node_service_group_request", "Group intent RPCs",
                  "query_intent", "write_intent", "commit_intent", "clear_intent"),
        Row("Node · Watch streams and retries", [
            rate_panel("Watch RPC starts", "node_service_group_request_total", NODE, watch),
            gauge_panel("Active watch streams", "node_service_watch_streams_active", NODE,
                        rank=gauge_rank("node_service_watch_streams_active", NODE)),
            rate_panel("Watch payload", "node_service_group_request_bytes_total", NODE,
                       watch, by=("direction",), unit=BYTES_SEC),
            rate_panel("Replica routing retries", "node_retry_total", NODE, by=("instance",)),
        ]),
        *replica_and_raft_rows(),
    ]


def cluster_nodes():
    status = selector("cluster_node_status_info", SERVER)
    replicas = selector("cluster_node_replica_total", SERVER)
    leaders = selector("cluster_node_leader_total", SERVER)
    return Table(
        title="Node status and placement", dataSource=PROMETHEUS,
        targets=[
            Target(datasource=PROMETHEUS, expr=expr, instant=True, format="table", refId=ref)
            for expr, ref in ((status, "A"), (replicas, "B"), (leaders, "C"))
        ],
        transformations=[
            {"id": "joinByField", "options": {"byField": "node", "mode": "outerTabular"}},
            {"id": "filterFieldsByName", "options": {"include": {
                "names": ["node", "status", "Value #B", "Value #C"],
            }}},
            {"id": "organize", "options": {"renameByName": {
                "node": "Node", "status": "Status", "Value #B": "Replicas", "Value #C": "Leaders",
            }}},
        ],
        sortBy=[TableSortByField(displayName="Replicas", desc=True)],
    )


def resource_rows():
    panels = []
    for name, metric, numerator in (
        ("Host CPU", "cluster_node_cpu_cores", "host"),
        ("Host memory", "cluster_node_memory_bytes", "host"),
        ("Data filesystem", "cluster_node_data_disk_bytes", "used"),
    ):
        value = selector(metric, SERVER, f'kind="{numerator}"')
        capacity = selector(metric, SERVER, 'kind="capacity"')
        expr = f"({value} / on (job, instance, node) ({capacity} > 0))"
        ranking = f"max by (node) ({expr})"
        panels.append(series(f"{name} utilization", [(ranked(expr, (ranking, ("node",))), label("node"))], PERCENT))
    panels += [
        gauge_panel("Sekas process CPU cores", "cluster_node_cpu_cores", SERVER, 'kind="process"', by=("node",),
                    rank=gauge_rank("cluster_node_cpu_cores", SERVER, 'kind="process"', by=("node",)),
                    zero_baseline=True),
        gauge_panel("Sekas process memory", "cluster_node_memory_bytes", SERVER, 'kind="process"', by=("node",),
                    rank=gauge_rank("cluster_node_memory_bytes", SERVER, 'kind="process"', by=("node",)), unit=BYTES_FORMAT),
    ]
    return Row("Node resources · Fresh heartbeat samples", panels)


def heartbeat_rows():
    leader = selector("root_service_node_as_leader_info", SERVER)
    active = selector("root_heartbeat_round_started_timestamp_seconds", SERVER)
    success = selector("root_heartbeat_last_success_timestamp_seconds", SERVER)
    age = f"clamp_min(time() - {success}, 0)"
    age_rank = (f"max by (node) ({age})", ("node",))
    failure_rank = rate_rank("root_heartbeat_fail_total", SERVER, by=("node",))
    return [
        Row("Root · Heartbeat health", [
            gauge_panel("Nodes with overdue heartbeats", "root_heartbeat_due_nodes", SERVER),
            gauge_panel("Oldest scheduled heartbeat delay", "root_heartbeat_oldest_due_seconds",
                        SERVER, unit=SECONDS_FORMAT),
            series("Time since last successful heartbeat", [(ranked(age, age_rank), label("node"))],
                   SECONDS_FORMAT, "Nodes with no success observed by the current Root leader have no age sample."),
            series("Heartbeat loop busy fraction", [(
                f"({rate('root_heartbeat_step_duration_seconds_sum', SERVER)}) and on (job, instance) ({leader} == 1)",
                label("instance"),
            )], PERCENT, "Wall time in completed heartbeat loop work. The idle sleep is excluded."),
            series("Time in current heartbeat round", [(
                f"(clamp_min(time() - {active}, 0) * ({active} > bool 0)) "
                f"and on (job, instance) ({leader} == 1)",
                label("instance"),
            )], SECONDS_FORMAT),
            rate_panel("Failed heartbeats by node", "root_heartbeat_fail_total", SERVER,
                       by=("node",), rank=failure_rank),
        ]),
        Row("Root · Heartbeat fan-out and response processing", [
            rate_panel("Heartbeat node attempts completing", "root_heartbeat_node_rpc_duration_seconds_count", SERVER),
            latency_panel("Heartbeat round latency", "root_heartbeat_step_duration_seconds", SERVER,
                          description="One polling iteration including fan-out and processing of replies."),
            rate_panel("Heartbeat payload", "root_heartbeat_rpc_payload_bytes_total", SERVER,
                       by=("direction",), unit=BYTES_SEC),
            gauge_panel("Heartbeat RPCs in flight", "root_heartbeat_node_rpc_in_flight", SERVER),
            gauge_panel("Nodes awaiting fan-out", "root_heartbeat_batch_waiting_nodes", SERVER),
            latency_panel("Heartbeat scheduling delay", "root_heartbeat_schedule_delay_seconds", SERVER),
            latency_panel("Root to node heartbeat latency", "root_heartbeat_node_rpc_duration_seconds", SERVER),
            gauge_panel("Latest node batch size", "root_heartbeat_nodes_batch_size", SERVER),
            gauge_panel("Nodes selected in latest nonempty round", "root_heartbeat_task_queue_size", SERVER),
            latency_panel("Group detail processing", "root_heartbeat_handle_group_detail_seconds", SERVER),
            latency_panel("Node statistics handling", "root_heartbeat_handle_node_stats_seconds", SERVER),
            latency_panel("Node heartbeat handler latency", "node_service_root_heartbeat_request_duration_seconds",
                          NODE, by=("instance",), rank=rate_rank("node_service_root_heartbeat_request_total", NODE)),
            rate_panel("Group descriptor updates", "root_update_group_desc_total", SERVER, by=("type",)),
            rate_panel("Replica state updates", "root_update_replica_state_total", SERVER, by=("type",)),
        ]),
    ]


def host_rows():
    disk_rank = rate_rank("node_disk_io_time_seconds_total", DISK, by=("instance", "device"))
    net_rank = (aggregate(
        rate("node_network_receive_bytes_total", NETWORK)
        + " + " + rate("node_network_transmit_bytes_total", NETWORK),
        ("instance", "device"),
    ), ("instance", "device"))
    device = ("instance", "device")
    def disk_latency(operation):
        count = rate(f"node_disk_{operation}s_completed_total", DISK)
        duration = rate(f"node_disk_{operation}_time_seconds_total", DISK)
        return ranked(f"({duration} / {count}) and ({count} > 0)", disk_rank)

    def combined(title, metrics, scope, unit, rank):
        return series(title, [(ranked(rate(metric, scope), rank), f"{name} · {label(*device)}")
                              for name, metric in metrics], unit)

    return [
        Row("Host · Disk I/O", [
            combined("Disk throughput", [("Read", "node_disk_read_bytes_total"),
                                         ("Write", "node_disk_written_bytes_total")],
                     DISK, BYTES_SEC, disk_rank),
            combined("Disk IOPS", [("Read", "node_disk_reads_completed_total"),
                                   ("Write", "node_disk_writes_completed_total")],
                     DISK, OPS_PER_SEC, disk_rank),
            series("Mean disk completion latency", [
                (disk_latency(op), f"{op.capitalize()} · {label(*device)}")
                for op in ("read", "write")
            ], SECONDS_FORMAT),
            combined("Disk busy fraction", [("Busy", "node_disk_io_time_seconds_total")],
                     DISK, PERCENT, disk_rank),
            combined("Average disk queue depth", [("Queued", "node_disk_io_time_weighted_seconds_total")],
                     DISK, "short", disk_rank),
            gauge_panel("Current I/O in flight", "node_disk_io_now", DISK,
                        by=device, rank=disk_rank),
        ]),
        Row("Host · Network", [
            combined("NIC throughput", [("RX", "node_network_receive_bytes_total"),
                                       ("TX", "node_network_transmit_bytes_total")],
                     NETWORK, BYTES_SEC, net_rank),
            combined("NIC packet rate", [("RX", "node_network_receive_packets_total"),
                                        ("TX", "node_network_transmit_packets_total")],
                     NETWORK, OPS_PER_SEC, net_rank),
            combined("NIC drops", [("RX", "node_network_receive_drop_total"),
                                  ("TX", "node_network_transmit_drop_total")],
                     NETWORK, OPS_PER_SEC, net_rank),
            combined("NIC errors", [("RX", "node_network_receive_errs_total"),
                                   ("TX", "node_network_transmit_errs_total")],
                     NETWORK, OPS_PER_SEC, net_rank),
            series("NIC link utilization by direction", [(
                ranked(f"({rate(name, NETWORK)} / ({selector('node_network_speed_bytes', NETWORK)} > 0))", net_rank),
                f"{direction} · {label(*device)}",
            ) for direction, name in (("RX", "node_network_receive_bytes_total"),
                                       ("TX", "node_network_transmit_bytes_total"))], PERCENT),
            rate_panel("Host TCP retransmits", "node_netstat_Tcp_RetransSegs", HOST, by=("instance",),
                       rank=rate_rank("node_netstat_Tcp_RetransSegs", HOST)),
        ]),
    ]


def balancer_row(leader, up):
    # Both range and instant queries require one successfully scraped Root leader.
    active = f"({leader} == 1) and on (job, instance) ({up} == 1)"

    def observed(expr, grouping=""):
        return (f"max{grouping} ({expr} and on (job, instance) ({active})) "
                f"and on () (count({active}) == 1)")

    dashed = {"fill": "dash", "dash": [6, 4]}
    current_state = "Current state"
    overrides = [
        {"matcher": {"id": "byName", "options": name},
         "properties": [{"id": key, "value": value} for key, value in properties.items()]}
        for name, properties in (
            ("low", {"custom.lineStyle": dashed,
                     "color": {"mode": "fixed", "fixedColor": "light-green"}}),
            ("high", {"custom.lineStyle": dashed, "custom.fillBelowTo": "low", "custom.fillOpacity": 12,
                      "color": {"mode": "fixed", "fixedColor": "light-green"}}),
            ("deadline", {"custom.lineStyle": dashed,
                          "color": {"mode": "fixed", "fixedColor": "red"}}),
            ("target", {"custom.lineStyle": dashed}),
            (current_state, {
                "unit": "none",
                "custom.hideFrom": {"viz": True, "tooltip": True, "legend": False},
                "mappings": [{"type": "value", "options": {
                    "-2": {"text": "Disabled", "color": "gray"},
                    "-1": {"text": "Unknown", "color": "gray"},
                    "0": {"text": "Imbalanced", "color": "red"},
                    "1": {"text": "Balanced", "color": "green"},
                }}],
            }),
        )
    ]

    panels = []
    for policy, title, unit, description in (
        ("read_units", "Read load", OPS_PER_SEC, "Read units per second. Normalized by node capacity in node balancing mode."),
        ("write_units", "Write load", OPS_PER_SEC, "Write units per second. Normalized by node capacity in node balancing mode."),
        ("cpu", "CPU", WHOLE_PERCENT, "Observed CPU usage as a percentage of capacity."),
        ("memory", "Memory", WHOLE_PERCENT, "Observed memory usage as a percentage of capacity."),
        ("disk", "Disk", WHOLE_PERCENT, "Observed disk usage as a percentage of capacity."),
        ("shard_size", "Shard bytes", BYTES_FORMAT, "Total shard bytes per group."),
        ("shard_count", "Shard count", "short", "Shards per group. The limits can be specific to each group."),
        ("leader_count", "Leader count", "short", "Leaders per node. The limits can be specific to each node."),
        ("replica_count", "Replica count", "short", "Replica counts guide new replica placement."),
        ("group_count", "Group count", "short", "Published data groups and the minimum target."),
    ):
        scope = (*SERVER, f'policy="{policy}"')
        values = observed(selector("root_balancer_value", scope), " by (stat)")
        state = observed(selector("root_balancer_state", scope))
        panel = series(title, [(values, label("stat"))], unit, description, zero_baseline=True)
        panel.targets.append(Target(datasource=PROMETHEUS, expr=f"({state}) or vector(-1)",
                                    instant=True, legendFormat=current_state, refId="B"))
        panel.overrides = overrides
        panel.legendCalcs = ["last"]
        panel.extraJson = None
        panels.append(panel)
    return Row("Balancers", panels, columns=2, height=9)


def overview_rows():
    up = selector("up", SERVER)
    leader = selector("root_service_node_as_leader_info", SERVER)
    return [
        Row("Cluster Health", [
            stat("Scrape targets down", f"sum({up} == bool 0)", "Targets whose last scrape failed.",
                 ((None, "green"), (1, "red"))),
            stat("Root leaders observed", f"sum({leader} and on (job, instance) ({up} == 1)) "
                 f"or (0 * count({up} == 1))", "Leader reports on successfully scraped nodes.",
                 ((None, "red"), (1, "green"), (2, "orange"))),
            stat("Schedulable nodes", f'max({selector("cluster_node_total", SERVER, SCHEDULABLE)})'),
            stat("Raft groups", f'max({selector("cluster_group_total", SERVER)})'),
        ], columns=4, height=4),
        Row("Nodes", [cluster_nodes()], columns=1),
        resource_rows(),
        balancer_row(leader, up),
        Row("Root · Placement scheduler", [
            gauge_panel("Tasks by execution state", "root_scheduler_tasks", SERVER, by=("state",)),
            rate_panel("Task retries by kind", "root_reconcile_scheduler_task_retry_total",
                       SERVER, by=("type",)),
        ]),
        *heartbeat_rows(),
        *host_rows(),
    ]


def storage_rows():
    cache = "rocksdb_block_cache_accesses_total"
    rank = gauge_rank("rocksdb_pending_compaction_bytes", NODE)
    snapshot_rank = rate_rank("raftgroup_download_snapshot_bytes_total", NODE)
    group_control = types("transfer", "get_split_key", "split_shard", "merge_shard",
                          "accept_shard", "create_shard", "delete_shard", "move_replicas", "change_replicas")
    return [
        Row("Raft · Snapshot lifecycle", [
            rate_panel("Snapshot creation attempts", "raftgroup_create_snapshot_total", NODE, by=("instance",)),
            latency_panel("Snapshot creation", "raftgroup_create_snapshot_duration_seconds", NODE, by=("instance",),
                          rank=rate_rank("raftgroup_create_snapshot_total", NODE)),
            rate_panel("Snapshot restores completed", "raftgroup_apply_snapshot_total", NODE, by=("instance",)),
            latency_panel("Snapshot download and local writes", "raftgroup_download_snapshot_duration_seconds",
                          NODE, by=("instance",), rank=snapshot_rank),
            latency_panel("Snapshot validation and SST ingest", "raftgroup_snapshot_io_duration_seconds", NODE,
                          'operation="ingest"', by=("instance",), rank=snapshot_rank),
            latency_panel("Snapshot restore through persistence", "raftgroup_snapshot_restore_duration_seconds",
                          NODE, by=("instance",), rank=snapshot_rank),
            rate_panel("Snapshot payload sent", "raftgroup_send_snapshot_bytes_total", NODE, by=("instance",),
                       unit=BYTES_SEC, rank=rate_rank("raftgroup_send_snapshot_bytes_total", NODE)),
            rate_panel("Snapshot payload received", "raftgroup_download_snapshot_bytes_total", NODE,
                       by=("instance",), unit=BYTES_SEC, rank=snapshot_rank),
            series("Snapshot transfer starts", [
                (total("raftgroup_send_snapshot_total", NODE), "Send"),
                (total("raftgroup_download_snapshot_total", NODE), "Download"),
            ], OPS_PER_SEC),
            gauge_panel("Snapshot I/O jobs queued", "raftgroup_snapshot_io_queued", NODE, rank=snapshot_rank),
            latency_panel("Snapshot I/O queue wait", "raftgroup_snapshot_io_queue_duration_seconds",
                          NODE, by=("operation",)),
            latency_panel("Snapshot I/O worker time", "raftgroup_snapshot_io_duration_seconds",
                          NODE, by=("operation",), description="A sample is one I/O job or chunk batch."),
        ]),
        Row("Raft · Replication network", [
            rate_panel("Raft stream payload", "raftgroup_transport_payload_bytes_total", NODE,
                       by=("direction",), unit=BYTES_SEC),
            rate_panel("Stream failures", "raftgroup_transport_stream_failures_total",
                       NODE, by=("instance",), rank=rate_rank("raftgroup_transport_stream_failures_total", NODE)),
            rate_panel("Raft messages received", "raft_service_msg_request_total", NODE),
            gauge_panel("Stream messages queued", "raftgroup_transport_messages_queued", NODE,
                        rank=gauge_rank("raftgroup_transport_messages_queued", NODE)),
            latency_panel("Raft stream queue wait", "raftgroup_transport_queue_duration_seconds",
                          NODE, by=("instance",), rank=rate_rank("raft_service_msg_request_total", NODE)),
            latency_panel("Raft stream send wait", "raftgroup_transport_send_duration_seconds",
                          NODE, by=("instance",), rank=rate_rank("raft_service_msg_request_total", NODE)),
        ]),
        Row("Raft · Log memory and engine I/O", [
            gauge_panel("Raft entry cache estimate", "raftgroup_entry_cache_bytes", NODE, unit=BYTES_FORMAT,
                        rank=gauge_rank("raftgroup_entry_cache_bytes", NODE)),
            gauge_panel("Raft Engine memtable memory", "raft_engine_memory_usage", NODE, unit=BYTES_FORMAT,
                        rank=gauge_rank("raft_engine_memory_usage", NODE)),
            series("Log entries by engine queue", [(aggregate(selector("raft_engine_log_entry_count", NODE), ("type",)),
                                                     label("type"))], "short"),
            rate_panel("Log write throughput", "raft_engine_log_write_bytes_total", NODE, unit=BYTES_SEC),
            latency_panel("Log write latency", "raft_engine_write_duration_seconds", NODE),
            latency_panel("Log sync latency", "raft_engine_sync_log_duration_seconds", NODE),
            latency_panel("Log rotation latency", "raft_engine_rotate_log_duration_seconds", NODE),
            latency_panel("Log purge latency", "raft_engine_purge_duration_seconds", NODE),
            latency_panel("Log compaction latency", "raftgroup_worker_compact_log_duration_seconds", NODE),
        ]),
        Row("RocksDB · Read, scan and write", [
            latency_panel("Point snapshot iterator latency", "rocksdb_point_read_duration_seconds", NODE,
                          description="Sampled active iterator time per point snapshot."),
            latency_panel("Range snapshot iterator latency", "rocksdb_scan_duration_seconds", NODE,
                          description="Sampled active RocksDB iterator time per range snapshot."),
            latency_panel("Write batch latency", "rocksdb_write_batch_duration_seconds", NODE),
            rate_panel("RocksDB operation throughput", "rocksdb_operation_bytes_total", NODE,
                       'operation=~"get|iterate|write"', by=("operation",), unit=BYTES_SEC,
                       description="RocksDB API bytes. GroupEngine point and range snapshots use iterators."),
        ]),
        Row("RocksDB · Cache and write pressure", [
            gauge_panel("Cache usage", "rocksdb_block_cache_usage_bytes", NODE, unit=BYTES_FORMAT,
                        rank=gauge_rank("rocksdb_block_cache_usage_bytes", NODE),
                        description="Block cache is shared across column families. Compare usage with the capacity panel."),
            gauge_panel("Cache capacity", "rocksdb_block_cache_capacity_bytes", NODE, unit=BYTES_FORMAT,
                        rank=gauge_rank("rocksdb_block_cache_usage_bytes", NODE)),
            series("Block cache hit ratio", [(
                ranked(f'{total(cache, NODE, CACHE_HIT, by=("instance",))} / '
                       f'{total(cache, NODE, by=("instance",))}', rate_rank(cache, NODE)), label("instance"),
            )], PERCENT, axis_max=1),
            gauge_panel("Pending compaction bytes", "rocksdb_pending_compaction_bytes", NODE,
                        unit=BYTES_FORMAT, rank=rank),
            gauge_panel("Level-zero files", "rocksdb_level_zero_files", NODE, rank=rank),
            gauge_panel("Configured delay rate in effect", "rocksdb_delayed_write_rate_bytes_per_second",
                        NODE, unit=BYTES_SEC, rank=rank),
            gauge_panel("Writes stopped", "rocksdb_write_stopped", NODE, rank=rank),
            rate_panel("Write stall time per second", "rocksdb_write_stall_seconds_total",
                       NODE, by=("instance",), unit=SECONDS_FORMAT, rank=rank),
            rate_panel("Flush and compaction throughput", "rocksdb_operation_bytes_total", NODE,
                       'operation=~"flush|compaction_read|compaction_write"', by=("operation",), unit=BYTES_SEC),
        ]),
        Row("Node · Migration and garbage collection", [
            rate_panel("Shard pull operations", "node_pull_shard_total", NODE),
            latency_panel("Shard pull latency", "node_pull_shard_duration_seconds", NODE),
            rate_panel("Shard chunks ingested", "node_ingest_chunk_total", NODE),
            rate_panel("MVCC versions deleted", "node_mvcc_gc_delete_versions_total", NODE),
            latency_panel("Forward request latency", "node_service_forward_request_duration_seconds", NODE),
            latency_panel("Replica destruction latency", "node_destory_replica_duration_seconds", NODE),
        ]),
        Row("Root · Reconcile and metadata RPCs", [
            latency_panel("Reconcile step", "root_reconcile_step_duration_seconds", SERVER),
            latency_panel("Scheduler planning", "root_reconcile_scheduler_check_task_duration_seconds", SERVER),
            rate_panel("Task attempts", "root_reconcile_scheduler_task_handle_total", SERVER, by=("type",)),
            latency_panel("Task handling latency", "root_reconcile_scheduler_task_handle_duration_seconds",
                          SERVER, by=("type",)),
            rate_panel("Root reports received", "root_service_report_request_total", SERVER),
            latency_panel("Root report handler", "root_service_report_request_duration_seconds", SERVER),
        ]),
        Row("Node · Group metadata operations", rpc_panels(
            "Group metadata", "node_service_group_request_total", "node_service_group_request_duration_seconds",
            "node_service_group_request_bytes_total", NODE, group_control, percentile=0.99,
        )),
        Row("Node · DB proxy", [
            rate_panel("DB proxy request rate", "proxy_service_database_request_total", NODE, by=("type",)),
            latency_panel("DB proxy request latency", "proxy_service_database_request_duration_seconds",
                          NODE, by=("type",)),
        ]),
    ]


def layout(sections):
    panels = []
    for section, rows in sections:
        for row in rows:
            y = len(panels)
            width = 24 // row.columns
            for index, panel in enumerate(row.panels):
                panel.gridPos = GridPos(w=width, h=row.height, x=(index % row.columns) * width,
                                        y=y + 1 + (index // row.columns) * row.height)
            panels.append(RowPanel(
                title=f"{section} - {row.title}", gridPos=GridPos(w=24, h=1, x=0, y=y),
                collapsed=True, panels=row.panels,
            ))
    return panels


def query_variable(name, title, query, *, multi=False, all_value=".+"):
    return Template(
        name=name, label=title, query=query, dataSource=PROMETHEUS, multi=multi,
        includeAll=multi, default="$__all" if multi else None, allValue=all_value if multi else None,
        refresh=2,
    )


def build_dashboard():
    variables = [
        Template(name="prometheus", label="Prometheus", type="datasource", query="prometheus"),
        query_variable("job", "Sekas server job", "label_values(metrics_rpc_requests_total, job)"),
        query_variable("instance", "Sekas server", 'label_values(metrics_rpc_requests_total{job=~"${job:regex}"}, instance)', multi=True),
        query_variable("client_job", "Sekas client jobs",
                       'label_values({__name__=~"client_database_request_total|root_client_rpc_attempts_total|group_client_group_request_total"}, job)',
                       multi=True),
        query_variable("host_job", "Node Exporter jobs", "label_values(node_uname_info, job)", multi=True),
        query_variable("host", "Host", 'label_values(node_uname_info{job=~"${host_job:regex}"}, host)',
                       multi=True, all_value=".*"),
        Template(name="disk_device", label="Disk device regex", type="textbox", query=".+", default=".+"),
        Template(name="net_device", label="Network device regex", type="textbox", query=".+", default=".+"),
        Template(name="rate_window", label="Rate window", type="custom", query="1m,2m,5m,15m", default="1m"),
        Template(name="top_n", label="Top N", type="custom", query="5,10,20", default="5"),
    ]
    return Dashboard(
        uid="sekas-overview", title="Sekas", tags=["sekas"], timezone="browser", schemaVersion=39,
        time=Time("now-1h", "now"), graphTooltip=GRAPH_TOOLTIP_MODE_SHARED_CROSSHAIR,
        templating=Templating(list=variables), panels=layout([
            ("Cluster Overview", overview_rows()),
            ("Request Performance", request_rows()),
            ("Background and Storage", storage_rows()),
        ]),
    ).auto_panel_ids()


# grafanalib's generate-dashboard entry point imports this variable.
dashboard = build_dashboard()


if __name__ == "__main__":
    argparse.ArgumentParser(description=__doc__).parse_args()
    write_dashboard(dashboard, sys.stdout)
