# Design

See [Raft and replica design](replica.md) for request evaluation, replication, and recovery,
[transaction design](txn.md) for MVCC, commit paths, and intent resolution, and the
[Root scheduler design proposal](root-scheduler.md) for placement and task recovery.

## What is Sekas?

Sekas is a distributed key-value store, used as a cache, database, and storage engine.

It has the following advantages:

- Elasticity

    sekas supports automatic data moving and balancing, which allows you easily to scale up or down based on you application needs.

- Fault tolerance

    sekas replicates data to multiple machines, the raft consensus is employed to ensure consistency between replicas and provide automatically fault recovery.

- Easy to use

    sekas is architected and designed with ease of use in mind. In deployment, there is only one binary, the topology is simple, and other nodes such as proxy, master, etc. are not needed. In addition, sekas automatically completes resource configuration as much as possible without requiring users to configure various parameters.

## Architecture

In order to reduce the complexity of deployment and operation and maintenance, all the functions of sekas are concentrated on a binary.

![topology][topology]

[topology]: ./img/topology.drawio.svg

As shown in the figure above, all nodes in a cluster are sekas servers, which internally coordinate and elect nodes that serve metadata.

In sekas, a replication set is called a **Group**. A leader is elected within a Group to serve read and write requests targeting this Group. Groups can be migrated between servers to achieve load balancing.

![architecture][architecture]

[architecture]: ./img/architecture.drawio.svg

Group 0 is called the **Root Group**, which is responsible for balancing, schema maintenance, and providing routing information.

Apart from the root, the storage part of the sekas server is called **Node**. Node is responsible for data access, log replication and shard moving. (A shard is the smallest granularity of data and will be introduced later.)

In addition, node is also responsible for providing group-level scheduling, including automatic maintaining num of replicas, automatic replace bad replicas, and replica moving between servers.

## Automatic placement

Root balances node reads and writes at the same priority, followed by CPU, memory, disk,
Group traffic, shard size, and counts. Raft health, draining, and hard capacity limits take
precedence. Root checks policies in priority order across the cluster and schedules the first
policy with an eligible move. A policy with insufficient samples or no eligible move leaves
room for the next policy. Later balance actions preserve earlier policies that are within
tolerance and must leave earlier policies without an eligible action in the projected completed
placement. Every copy must fit at its peak usage, including against deadlines for later policies.

Replica counts inform placement when creating or repairing a Group. Root can split a shard
to fit the destination's group and disk budgets. If no eligible shard move or split relieves a
disk deadline breached in two consecutive reports, Root can replace a healthy follower as a
fallback when `root.enable_replica_balance` is enabled.

With ordinary balancing stalled, Root can also replace a follower to open a load-balancing
action in the resulting layout. It picks the smallest estimated copy that opens such an action.
If no replacement opens an action, Root can pick the smallest copy that moves replicated
writes off a worker-saturated node and improves their distribution. Among equivalent targets
for the same Group, Root prefers fewer replicas. Root waits for active placement jobs to settle
before starting this fallback and replans from fresh reports after the replacement.

The `read_units` and `write_units` policies each aggregate their operation across current user
Group leaders and divide by each node's relative service capacity. Each move is scored against
both node distributions. Group improvements break ties between comparable node gains, and
ordinary Group traffic placement can proceed when no node request action is eligible.
`balancer.deadline.read_units` and `balancer.deadline.write_units` cap Group traffic.
Weights default to one. Configure heterogeneous nodes by
catalog node ID under `[root.balance.node_request_weights]`. A weight of two targets twice the
request load of a weight-one node. All Root candidates use the same weights. Co-located nodes may
name the same `cpu`, `memory`, or `disk` domain under `[root.balance.resource_domains]`. A shared
resource is measured once and a copy within the same domain still consumes temporary capacity.

`root.balance.root_worker_reserve_percent` defaults to 15. The reservation follows
the active Root leader and reduces its effective request capacity. Ordinary moves
respect that capacity, and a fresh worker sample above the reserve's busy limit
blocks additional load on Root. After two busy reports, the allocator can relieve
Root even when user request rates look balanced. It tries a data-group leader
transfer first, then a shard move and finally a healthy follower replacement.
Each relief action uses fresh receiver worker readings and existing resource
limits. Set the reserve to zero to disable this policy.

Root first tries a leader transfer, then a complete shard move. If neither can improve request
placement, Root can split a hot range using the storage engine's existing split estimator. Once
the new descriptor and fresh shard rates are available, the next round may move a piece or narrow
the hot range further. Proactive splitting is opt-in. A split planned for a shard move can
continue as that move when the allocator selects one of its pieces. After ownership settles,
the same job can merge the piece with a same-table neighbor in the destination group. The
combined range must fit the merge size limit and stay below the configured hot-range thresholds
in fresh reports. Failed split attempts back off. Background merge requires both adjacent
ranges to fit the size limit and stay below `root.shard_merge_write_qps` for
`root.shard_merge_quiet_period_sec`, which default to 10 write QPS and 180 seconds. Missing or
interrupted observations and changes to the observed range restart the quiet window.

`SELECT * FROM nodes` reports the latest available request
estimates for the observed serving leaders, the weight, and leader counts. `SELECT * FROM balancer`
retains the last complete measurements while showing the current decision and any wait for
fresh data. The `root_reconcile_node_request_load_fresh` metric indicates whether the latest
planning round had complete request measurements for each operation.
When `root.enable_node_request_balance` is disabled, `balancer.priority` configures the legacy
placement order. During a rolling upgrade, the new split size checks take effect on each Group
leader when it runs the upgraded binary.

## Data organization

![data organization][data-organization]

[data-organization]: ./img/data-organization.drawio.svg

Sekas provides two levels of data organization: database and table.

Database is used to provide isolation between tenants; table is used to provide data isolation within tenants.

A table is partitioned into key-range **Shards** so the cluster can distribute and rebalance
data. Sekas supports splitting and merging shards.

Shards are managed by groups, and the replicas of group is also replicas of shards.

![group and shard][group-and-shard]

[group-and-shard]: ./img/group-and-shard.drawio.svg

As shown in the figure above, a group may be responsible for managing multiple shards. Shards can also be migrated online between groups.
