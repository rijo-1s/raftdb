# Running raftdb on Kubernetes

This repository ships a Kubernetes deployment for a three-node raftdb cluster. The documents below cover how it is built,
how to install and operate it, and how it is tested.

| Document | Contents |
|---|---|
| `docs/kubernetes.md` | This page: scope, layout, design decisions, releases, local quick start |
| `docs/kubernetes-operations.md` | Installing on a real cluster, upgrades, certificate rotation, troubleshooting |
| `docs/kubernetes-tls-backup.md` | Mutual TLS and scheduled backups |
| `docs/kubernetes-authz.md` | Role-based authorization |
| `docs/kubernetes-monitoring.md` | Prometheus scraping and alert rules |
| `docs/kubernetes-testing.md` | CI workflows, chaos soak, results and known gaps |

The raftdb documents (`docs/tls.md`, `docs/authorization.md`, `docs/backup-restore.md`, `docs/operations.md`) describe the
database itself. The Kubernetes documents describe how this repository wires those features into manifests.

## Scope

Supported:

- A three-node cluster run as a StatefulSet, one pod per node.
- Local testing on kind.
- A production overlay with mutual TLS, role-based authorization, scheduled backups, network policy and optional
  Prometheus monitoring.

Not provided:

- Changing the replica count by editing the StatefulSet. Membership changes are raftdb operations (`add-node`,
  `remove-node`). Rebuilding from a backup and replacing node 3 are documented and tested
  (`docs/kubernetes-operations.md`); growth beyond three nodes is not.
- A Helm chart or an operator.
- Encryption at rest. Use encrypted volumes and encrypt copies of backup files.

## Layout

| Path | Purpose |
|---|---|
| `Dockerfile` | Multi-stage build; non-root runtime image |
| `deploy/base/` | StatefulSet, headless Service, PodDisruptionBudget, Namespace |
| `deploy/docker/entrypoint.sh` | Derives node id and peers from the pod name; enables TLS, authorization and staged membership from the environment |
| `deploy/components/tls/` | Mutual TLS |
| `deploy/components/authz/` | Role-based authorization |
| `deploy/components/backup/` | Backup CronJob with a restore drill, and its volume |
| `deploy/components/networkpolicy/` | Ingress restrictions |
| `deploy/components/monitoring/` | ServiceMonitor and alert rules |
| `deploy/overlays/` | Ready-made combinations, listed below |
| `deploy/kind/kind-config.yaml` | Local cluster with one control-plane node and three workers |
| `deploy/test/` | Pods and a restore job used only by the test scripts |
| `scripts/` | Certificate and authorization helpers, smoke tests, chaos soak, alert-rule checker |
| `.github/workflows/` | CI workflows |

## Overlays

| Overlay | Contains | Use |
|---|---|---|
| `kind` | base, one pod per node | Local plaintext test |
| `kind-tls` | `kind` plus mutual TLS and backups | Local TLS and backup test |
| `kind-authz` | `kind-tls` plus authorization | Local authorization test |
| `production` | base, network policy, TLS, backups, authorization; larger resources and volumes; registry image | Real clusters |
| `production-monitoring` | `production` plus ServiceMonitor and alert rules | Real clusters running the Prometheus Operator |

## Design decisions

- StatefulSet, not Deployment. Peer addresses are fixed at startup, so each node needs a stable id and DNS name. The node
  id is the pod ordinal plus one.
- The headless Service sets `publishNotReadyAddresses: true`. Pods must resolve each other before any of them is Ready,
  otherwise a new cluster cannot form a quorum.
- `podManagementPolicy: Parallel`. Raft does not need ordered startup, and ordered startup would deadlock if readiness
  depends on a leader existing.
- `updateStrategy: OnDelete`. A cluster must not be left running mixed versions (`docs/operations.md`), so upgrades are
  driven by hand, one pod at a time.
- A PodDisruptionBudget with `maxUnavailable: 1` keeps voluntary disruptions from removing quorum.
- Memory limit, no CPU limit. CPU throttling can delay heartbeats and cause elections.
- Volume claims use the retention policy `Retain` for deletion and scale-down, so removing the StatefulSet never deletes
  data.
- Peer connections are lazy and use a 3 second connect timeout. A restarted pod gets a new IP; an attempt to reach the old
  address must fail quickly so that DNS is resolved again. Before v0.3.0 a node restarted by a graceful delete could stay
  unreachable for about two minutes; the likely cause and the evidence are in `docs/kubernetes-testing.md`.
- Pods run as user 10001 with a read-only root filesystem, no added capabilities, the default seccomp profile and no
  service account token.
- The health and metrics port (9100) is plain HTTP so the kubelet can probe it. Restrict it with the network policy
  component.

## Images and releases

Every release has a tag `vX.Y.Z`, an entry in `CHANGELOG.md`, release notes in `docs/releases/vX.Y.Z.md`, a container image
`ghcr.io/rijo-1s/raftdb:vX.Y.Z` and a GitHub Release with the same notes. Pushing the tag runs the `release-image` workflow,
which checks the tag against the crate versions, requires the release notes file, builds and publishes the image, and creates
the GitHub Release. The full procedure is in `docs/versioning.md`.

The production overlay pins the image tag in `deploy/overlays/production/kustomization.yaml`. Change it in the release pull
request, not afterwards. The package must be public, or the cluster needs an image pull secret. A published tag is never
moved or reused.

## Local quick start

Requirements: Docker, kind and kubectl.

```
./scripts/k8s_smoke.sh                 # build, deploy, write, kill a pod, read back
SKIP_BUILD=1 ./scripts/k8s_smoke.sh    # reuse the image from the previous build
kind delete cluster --name raftdb      # remove the cluster
```

The cluster has four nodes. On a machine with little memory, remove the three worker lines from
`deploy/kind/kind-config.yaml`; the pods then share one node and the placement rule in the kind overlays must be removed
as well.

## Requirements for a real cluster

- At least three schedulable nodes, because the production overlay requires one raftdb pod per node.
- A storage class that honours fsync. raftdb's durability guarantees depend on it.
- A CNI that enforces NetworkPolicy, if the network policy component is used.
- The Prometheus Operator and kube-state-metrics, if the monitoring component is used.

The test suite runs on kind with Kubernetes 1.35 and 1.37 node images. Other versions and distributions have not been
tested.
