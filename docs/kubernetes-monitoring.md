# Monitoring raftdb on Kubernetes

## Installing

The monitoring component needs the Prometheus Operator, for example through kube-prometheus-stack. The restart and backup
alerts also need kube-state-metrics, which that stack includes.

```
kubectl apply -k deploy/overlays/production-monitoring
```

The overlay adds a ServiceMonitor, which scrapes every pod through the headless Service, and a PrometheusRule with 23 alert
rules. The Service publishes pods that are not ready, so a node that is running but not ready appears as `node_ready == 0`
instead of disappearing from the targets.

Your Prometheus must select these objects. With kube-prometheus-stack, uncomment the `labels` block in
`deploy/components/monitoring/kustomization.yaml` and set `release:` to the Helm release name.

Metrics are served as plain HTTP on port 9100 and carry a `node` label with the raftdb node id. Keep the port inside the
cluster with the network policy component.

## Alerts

| Alert | Severity | Fires when |
|---|---|---|
| RaftdbNoLeader | critical | no node reports `raft_is_leader` for 1 minute |
| RaftdbQuorumAtRisk | critical | fewer than 2 nodes have `node_ready` equal to 1 (3 replicas) |
| RaftdbNodeUnhealthy | critical | `node_healthy` is 0 for 2 minutes |
| RaftdbWritesProtected | critical | `node_writes_protected` is 1: free space is below the floor and writes are refused |
| RaftdbWalFsyncErrors | critical | `raft_wal_fsync_errors_total` increases |
| RaftdbEnginePoisoned | critical | `lsm_poisoned` is 1 |
| RaftdbCertExpiresCritical | critical | a certificate expires in under 3 days |
| RaftdbBackupStale | critical | no successful backup for 13 hours |
| RaftdbNodeDown | warning | a target cannot be scraped for 2 minutes |
| RaftdbNodeNotReady | warning | `node_ready` is 0 for 5 minutes |
| RaftdbMultipleLeaders | warning | more than one leader for 5 minutes |
| RaftdbFrequentElections | warning | more than 3 elections on one node in 10 minutes |
| RaftdbLeaderChurn | warning | more than 3 leader changes in 15 minutes |
| RaftdbApplyLag | warning | `raft_apply_lag` above 500 for 5 minutes |
| RaftdbWritesBacklog | warning | `kv_pending_writes` above 4096 for 2 minutes (the limit is 8192) |
| RaftdbWritesShed | warning | writes were rejected as overloaded in the last 5 minutes |
| RaftdbWriteTimeouts | warning | more than 5 writes timed out in 10 minutes (outcome unknown) |
| RaftdbDiskLow | warning | free space is under twice the floor for 10 minutes |
| RaftdbDiskFillingUp | warning | free space is predicted to reach the floor within 24 hours |
| RaftdbLsmBacklog | warning | more than 20 level-0 files for 15 minutes |
| RaftdbCertExpiresSoon | warning | a certificate expires in under 14 days |
| RaftdbPodRestarting | warning | more than 2 restarts in 30 minutes |
| RaftdbBackupFailed | warning | a backup job failed |

Thresholds are starting points. Compare them with the normal values of your workload before relying on them. The quorum alert
assumes three replicas.

## What is checked automatically

The `monitoring-check` workflow parses every expression as PromQL and checks that each rule has a severity, a summary and
a description. It does not evaluate the rules against data. All metric names used by the raftdb alerts were taken from a
real scrape.

Not verified:

- The two certificate alerts use metric names from `docs/tls.md`. They do not appear on a plaintext cluster. After enabling
  TLS, check with `curl -s localhost:9100/metrics | grep tls_cert`.
- No latency alerts exist. Check whether `kv_write_latency_seconds`, `kv_read_latency_seconds` and
  `raft_wal_fsync_seconds` are histograms with
  `curl -s localhost:9100/metrics | grep -E '^# TYPE (kv_write_latency|kv_read_latency|raft_wal_fsync)'`.

Before relying on the alerts, test them in a non-production cluster:

| Action | Expected |
|---|---|
| Delete two pods at once | `RaftdbQuorumAtRisk` fires, then resolves |
| Delete the leader | A short leader change, no lasting `RaftdbNoLeader` |
| Fill a test volume past the floor | `RaftdbWritesProtected` fires |
