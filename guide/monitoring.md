# Monitoring

Peat does not run a monitoring stack for you. Every piece publishes its numbers in the Prometheus format, and the repository carries
what plugs them into the stack you already have: the objects that tell a Prometheus what to read, a Grafana dashboard, and a set of
alerts. They are in [`control/examples/monitoring`](../control/examples/monitoring).

Without any of it, `peat status` still tells you in words whether the platform is healthy and what it is waiting for.

## What you need

A Prometheus and, for the dashboard, a Grafana. If your cluster has neither, the usual way to get both is the
[kube-prometheus-stack](https://github.com/prometheus-community/helm-charts/tree/main/charts/kube-prometheus-stack) chart:

```sh
helm repo add prometheus-community https://prometheus-community.github.io/helm-charts
helm install kube-prometheus-stack prometheus-community/kube-prometheus-stack -n monitoring --create-namespace
```

## 1. Let the monitor in

Peat's network rules let each piece be read only from a namespace that carries one label. Put it on the namespace your Prometheus runs
in:

```sh
kubectl label namespace monitoring peat.zabaca.com/scrape=true
```

## 2. Tell Prometheus what to read

```sh
kubectl apply -f https://raw.githubusercontent.com/Zabaca/peat/main/control/examples/monitoring/podmonitors.yaml
```

This makes four `PodMonitor` objects, for the storage pieces, the control layer, the gateways and the operator. They need the
Prometheus Operator at version 0.75 or newer, which kube-prometheus-stack includes.

**One thing to check:** a Prometheus only picks up monitors that carry the label it looks for. The file uses
`release: kube-prometheus-stack`, which fits the chart installed under that name. If yours differs, download the file and change the
label. This prints what your Prometheus looks for:

```sh
kubectl get prometheus -A -o jsonpath='{.items[*].spec.podMonitorSelector}'
```

Within a minute the Prometheus should list eight or more Peat targets as up (Status, then Targets, in its own page).

**No Prometheus Operator?** Any Prometheus, or an OpenTelemetry collector with its Prometheus receiver, can read the same pages. Each
piece answers `GET /metrics` on its pod:

| Piece | Namespace | Pod label | Port |
|---|---|---|---|
| Pageservers | `peat` | `app=pageserver` | 9898 |
| Safekeepers | `peat` | `app=safekeeper` | 7676 |
| Storage controller | `peat` | `app=storage-controller` | 1234 |
| Control layer | `peat` | `app=peat-control` | 8080 |
| Gateways | `peat-gateway` | `app=peat-gateway` | 9090 |
| Operator | `peat-system` | `app=peat-operator` | 8081 |

The dashboard and the alerts expect each piece's `job` label to be its pod label's value (`pageserver`, `safekeeper` and so on) and a
`pod` label with the pod's name.

A gateway's page also has `pg_gateway_tcp_time_wait`, the TCP connections in TIME_WAIT in that pod. A gateway opens its connections
to a database's compute from about 28,000 ports, and one it closed first keeps its port for a minute: thousands of these with little
pooled traffic are worth a look, before new connections to that compute slow down. Some are expected: when many callers leave one
database at once, a gateway closes some of those connections first. Pooled logins also leave many, on the pod's own loopback, which
the kernel reuses and which do no harm (about 16,000 in the whole pod at 900 new pooled logins a second).

## 3. The dashboard

Import [`dashboard.json`](../control/examples/monitoring/dashboard.json) into Grafana (Dashboards, New, Import) and pick your
Prometheus as its data source. It has five parts:

- **Is it healthy:** the platform's state, pieces down, safekeepers, pageservers and gateways up, machines counted dead, and whether
  an upgrade is halted.
- **Databases:** open sessions and new connections by database, wakes and sleeps, how long a wake takes, and each database's size.
- **Compute used:** how many compute units are awake, the unit-hours used over the time range and by database, and what a
  unit-hour cost you. See below.
- **Storage:** data in the bucket and on the machines, write-ahead log not yet uploaded, requests to the bucket and their errors, how
  fast pages are read, and where databases are served.
- **The pieces themselves:** memory and CPU of each pod.

Every panel has a note (the small "i") saying what it shows and what is normal.

## What your compute costs

A usage-priced service bills compute by the unit-hour: one unit, 1 vCPU and 4 GB of memory, awake for an hour. On your own machines
you pay for the machines whether databases are awake or not, so your cost for a unit-hour depends on how much of them you use.

The control layer reports each awake database and the memory its compute may use
(`peat_database_awake`, `peat_database_compute_memory_bytes`; a sleeping database reports nothing). The dashboard adds them up, counting
4 GB as one unit:

- **Unit-hours** over the time range you pick, in total and by database. Set the range to 30 days for a month's use.
- **Your cost per unit-hour:** type what your machines cost a month into the box at the top of the dashboard. The panel divides that,
  for the time shown, by the unit-hours used.

The same numbers are what you would bill your own users by.

## 4. The alerts

```sh
kubectl apply -f https://raw.githubusercontent.com/Zabaca/peat/main/control/examples/monitoring/alerts.yaml
```

The same label applies as for the monitors. Each alert is something a person should look at:

| Alert | Means |
|---|---|
| `PeatPieceDown` | A pod of the platform has not answered for 3 minutes. |
| `PeatNotMonitored` | The monitor sees no storage piece or gateway at all. |
| `PeatUpgradeHalted` | An upgrade stopped at a failed check and waits for `peat retry` or the earlier release. |
| `PeatPlatformFailed` | The Platform reads Failed. |
| `PeatOperatorNotActing`, `PeatOperatorPassesFailing` | Nothing is keeping the platform as declared. |
| `PeatSafekeeperDown` | One safekeeper is down; the next loss stops writes. |
| `PeatWritesAtRisk` | Two safekeepers are down: with three, databases cannot commit. |
| `PeatSafekeeperGone`, `PeatSafekeeperReplacementBlocked` | A lost safekeeper is not being replaced. |
| `PeatMachineDead` | A machine is unreachable and treated as lost. |
| `PeatWitnessDown` | A machine outside the platform's (the keeper's, the controller's) does not answer the control layer's probes. |
| `PeatControlLayerNoLeader` | No control layer pod is acting, or more than one. |
| `PeatControlLayerNoActingLabel` | With the control layer on machines of its own: not exactly one pod carries the label the Service selects by, so calls reach none or two. |
| `PeatDatabasesNotAttached` | Databases that no pageserver serves. |
| `PeatStorageControllerStuck` | A move of a database between pageservers has not finished. |
| `PeatBucketErrors` | Over 5% of requests to the object store are failing. A request that timed out is not counted here: a slow link shows as the two alerts below. |
| `PeatLogNotReachingBucket` | Over 1 GB of a database's log has not reached the bucket for 30 minutes. |
| `PeatLayersNotReachingBucket` | Over 2 GB of a pageserver's data files has waited to be uploaded for 30 minutes. A link slower than the writing, or uploads that fail and start over: [A link to the store that is too slow](troubleshooting.md#a-link-to-the-store-that-is-too-slow). |
| `PeatWakesFailing`, `PeatWakesSlow` | Sleeping databases do not wake in time. |
| `PeatGatewayPortsRunningOut` | 4 in 5 of the 17,758 gateway ports are taken (every database, replica and branch takes one). With none left no database can be made. `peat status` and the Platform's `.status.routePorts` say how many are taken. |

Where they are sent (a pager, chat, email) is your Alertmanager's own setting.

## Memory with many databases

Three pieces hold something for every database. The limits to set, by the number of databases, replicas and branches:

| Databases | `gateways.memory.limit` | `control.memory.limit` |
|---|---|---|
| up to 5,000 | `512Mi` (the default) | `256Mi` (the default) |
| up to 17,758, the most there are ports for | `512Mi` (the default) | `512Mi`; `1Gi` if thousands of sleeping databases are woken at once |

```sh
kubectl patch platform peat --type merge -p '{"spec":{"control":{"memory":{"limit":"512Mi"}}}}'
```

- **Gateways.** Up to about 16 KB a database. A gateway with 17,758 used 326 MiB at most with its metrics read every 15 seconds. The pooled clients take what is left: 512 MiB holds the 10,000 up to about
  4,000 databases, about 9,700 at 5,000 and about 4,500 at 17,758 (`768Mi` holds 10,000 there). A Platform that still has the earlier default of `192Mi` should raise it before it passes 5,000 databases.
- **Control layer.** At 17,758 databases it was killed again and again at `256Mi`. At `512Mi` it held 1,000 databases waking at once (384 MiB at most), not 5,000 (which took 696 MiB).
- **Operator.** Its limit of 512 MiB is set in the install file; it used 259 MiB at most with 17,758.
- **Prometheus.** Each gateway's page has about 60 series a database: over a million for each gateway at 17,758. Size your Prometheus for it.

The figures were measured on the programs alone against a stand-in cluster, with the databases asleep and no client connected to them; open sessions come on top.

## What is not covered

- **The machines' disks.** Peat's pieces do not report how full the disk under `/var/lib/peat` is. Watch it with your node monitoring
  (kube-prometheus-stack's node exporter does); a full disk stops a pageserver or a safekeeper.
- **Inside a database.** Query counts, slow queries and locks are Postgres's own; use `pg_stat_statements` or a Postgres exporter
  pointed at the database.
- **A database's name in the storage panels.** The storage knows a database by its tenant id. `kubectl get database <name> -o yaml`
  shows it.
- **The platform's state** (the first panel and two alerts) and the **compute used** panels need a release newer than
  `release-2026-11-29`.
