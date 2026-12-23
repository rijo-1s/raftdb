# Testing the Kubernetes deployment

## What runs where

Everything runs on GitHub-hosted runners, which are free for public repositories, or locally on kind.

| Workflow or script | Trigger | What it checks |
|---|---|---|
| `k8s-smoke / smoke` | Pull requests and pushes that touch deployment code | Overlays render; deploy, write, kill a pod, read back |
| `k8s-smoke / tls-and-backup` | Same | Mutual TLS; plaintext and certificate-less clients refused; failover; backup job with restore drill |
| `k8s-authz` | Same | Roles: allowed and refused calls; node certificate refused as client; backup with the admin certificate |
| `k8s-membership` | Same | Backup, destroy the cluster, rebuild from the backup, grow with `add-node`, rolling restart, `remove-node`, replace node 3, backup again |
| `monitoring-check` | Changes to monitoring files | Alert expressions parse and rules are well formed |
| `robustness` | Nightly, or manual | Simulations and property tests; real-process scripts (kill -9, fsync failure, TLS, disk full); Kubernetes chaos soak |
| `release-image` | Tags starting with `v` | Builds and publishes the container image |

The repository's own `CI` workflow runs formatting, clippy and the unit and integration tests.

## Running locally

```
SKIP_BUILD=1 ./scripts/k8s_smoke.sh          # plaintext smoke test
SKIP_BUILD=1 ./scripts/k8s_tls_smoke.sh      # TLS and backup
SKIP_BUILD=1 ./scripts/k8s_authz_smoke.sh    # authorization
SKIP_BUILD=1 ./scripts/k8s_membership_smoke.sh  # rebuild from a backup, add, remove and replace a node
DURATION_SECONDS=600 ./scripts/k8s_chaos.sh  # chaos soak, after k8s_smoke.sh has deployed
python3 scripts/check_alert_rules.py         # needs: pip install promql-parser pyyaml
```

Leave out `SKIP_BUILD=1` the first time to build the image. The TLS and authorization scripts delete the existing raftdb
StatefulSet and volumes in the kind cluster before redeploying, because plaintext and TLS nodes cannot be mixed.

## Chaos soak

`scripts/k8s_chaos.sh` runs a writer pod that writes numbered keys continuously and records which writes were acknowledged.
Every 30 seconds the script applies one random action:

- graceful delete of a pod
- force kill of one pod
- force kill of two pods at once (quorum lost)
- freeze of a whole kind worker node for 25 seconds with `docker pause`

After each action it waits for all three pods to be Ready. At the end it reads back every acknowledged write. The run passes
only if no acknowledged write is missing, at least 50 writes were acknowledged, and the cluster recovered after every action.
Writes that were not acknowledged may or may not exist; that is allowed.

Settings: `DURATION_SECONDS`, `CHAOS_INTERVAL`, `PAUSE_SECONDS`, `WRITE_PAUSE`, `SLOW_SECONDS`, `OUT`. The seed is printed on the
first line of the log; `SEED=<n>` replays the same sequence of actions. Artifacts (`chaos.log`, pod logs, events,
`failed-writes.txt`) are uploaded by the workflow. When a recovery takes longer than 45 seconds, the script saves the state of
all pods to `slow-recovery-*.txt` while the problem is happening.

Start a long run from the Actions tab: choose `robustness`, Run workflow, and set `soak_minutes` (up to about 240).

### Results

| Duration | Actions | Writes acknowledged | Writes missing |
|---|---|---|---|
| 30 minutes | 38 | 7,656 | 0 |
| 150 minutes | 212 | 36,910 | 0 |
| 60 minutes, after the fixes below | 92 | 16,172 | 0 |

### Findings from soak testing

- Slow restarts after a graceful delete. In the first runs, about one in ten graceful deletes took 135 to 141 seconds to
  recover, while the others took 3 to 5 seconds. The logs showed peers repeating `no reply within 2s` towards the restarted
  node, which fits a connection attempt to a dead pod address waiting for the operating system's own connect timeout. The
  fix is a 3 second connect timeout on peer connections (v0.3.0). The 60-minute run after the fix, with about 24 graceful
  deletes, had no recovery over 15 seconds. This is evidence that the fix works, not a proof.
- Disk guard race. The disk-full check failed intermittently because a fast writer could consume the margin between two
  one-second free-space checks. The guard now also reads free space after a burst of accepted writes.
- A node added to a cluster is judged removed if it restarts without `--join` before it has written a snapshot of its own. It
  then writes `node.removed` and refuses to start. Found when the rolling restart after a rebuild failed; the test now
  makes every node write a snapshot first. Fixed after v0.4.0: a joining node now records itself in the snapshot it stores.
- The metrics `raft_snapshots_taken_total` and `raft_install_snapshots_received_total` are never incremented (`metrics.rs` marks
  them reserved) and always read 0. The test detects a compaction by the snapshot file instead. Fixed after v0.4.0: the counters are now published.
- A leader cannot remove itself, and the error message lists "not a member" among its reasons without naming this case.
- A removed id can be added again only after the leader has compacted past the removal. Otherwise the fresh node replays its
  own removal, stays removed and writes `node.removed`.
- Pod placement. In the kind overlays all pods initially landed on one worker, so node-freeze actions did not isolate a single
  pod. The kind overlays now require one pod per node.

## What is not tested

- Real power loss and lying disks. Killing a process does not lose data held by the operating system.
- Multi-machine network behaviour, including partitions between real machines.
- Performance. CI machines are shared and the soak writes a few operations per second.
- Concurrent clients during the chaos run. The writer is sequential, and every check happens at the end. Linearizability is
  covered separately by the in-process simulation in `robustness`.
- SIGHUP-based authorization reload, certificate rotation, rolling upgrades to a new version, growth beyond three nodes.
  The procedures are in `docs/kubernetes-operations.md`.
- Real cloud clusters, storage classes and zones.
