# Monitoring raftdb on Kubernetes

## Install

Needs the Prometheus Operator (for example `kube-prometheus-stack`).

```
kubectl apply -k deploy/overlays/production-monitoring
```

Your Prometheus must select these objects. With kube-prometheus-stack, uncomment the `labels` block in
`deploy/components/monitoring/kustomization.yaml` and set `release:` to your Helm release name.

Metrics are served as plain HTTP on port 9100 inside the cluster; keep that port restricted with the
NetworkPolicy component.

## Alerts

| Alert | Severity | Fires when |
|---|---|---|
| RaftdbNoLeader | critical | no node reports `raft_is_leader` for 1 min |
| RaftdbQuorumAtRisk | critical | fewer than 2 nodes have `node_ready` = 1 (3 replicas) |
| RaftdbNodeUnhealthy | critical | `node_healthy` = 0 for 2 min |
| RaftdbWritesProtected | critical | `node_writes_protected` = 1: disk below the floor, writes refused |
| RaftdbWalFsyncErrors | critical | any `raft_wal_fsync_errors_total` increase |
| RaftdbEnginePoisoned | critical | `lsm_poisoned` = 1 |
| RaftdbCertExpiresCritical | critical | certificate expires in under 3 days |
| RaftdbBackupStale | critical | no successful backup for 13 hours |
| RaftdbNodeDown | warning | target cannot be scraped for 2 min |
| RaftdbNodeNotReady | warning | `node_ready` = 0 for 5 min |
| RaftdbMultipleLeaders | warning | more than one leader for 5 min |
| RaftdbFrequentElections / RaftdbLeaderChurn | warning | more than 3 elections in 10 min / 3 leader changes in 15 min |
| RaftdbApplyLag | warning | `raft_apply_lag` above 500 for 5 min |
| RaftdbWritesBacklog / RaftdbWritesShed / RaftdbWriteTimeouts | warning | write queue near its limit, writes shed, writes timing out |
| RaftdbDiskLow / RaftdbDiskFillingUp | warning | free space under 2x the floor / predicted to hit the floor within 24 h |
| RaftdbLsmBacklog | warning | more than 20 level-0 SSTables for 15 min |
| RaftdbCertExpiresSoon | warning | certificate expires in under 14 days |
| RaftdbPodRestarting | warning | more than 2 restarts in 30 min (needs kube-state-metrics) |
| RaftdbBackupFailed | warning | a backup job failed (needs kube-state-metrics) |

Thresholds marked "tune" in the rule file are starting points. Check your normal values before trusting them.

## What is checked automatically, and what is not

`monitoring-check` in CI parses every expression as real PromQL and checks that each rule is well-formed.
It does **not** evaluate the rules against data. Before relying on them, run a fire drill in a test
cluster: delete two pods at once (expect RaftdbQuorumAtRisk), delete the leader (expect a short
leader-churn blip and no lasting RaftdbNoLeader), and fill a test volume (expect RaftdbWritesProtected).

## Not covered yet

- **Latency alerts.** The list shows `kv_write_latency_seconds`, `kv_read_latency_seconds` and
  `raft_wal_fsync_seconds` but not their metric types. If they are histograms, a p99 alert is worth adding.
  Run `curl -s localhost:9100/metrics | grep -E '^# TYPE (kv_write_latency|kv_read_latency|raft_wal_fsync)'`.
- **TLS expiry metrics.** `tls_cert_expires_in_seconds` comes from `docs/tls.md`. It does not appear on a
  plaintext cluster, so the two certificate alerts have not been checked against a real scrape. After enabling TLS, run
  `curl -s localhost:9100/metrics | grep tls_cert`.
- **A dashboard.** Use your existing Grafana dashboard; the metric names are the ones in these rules.
