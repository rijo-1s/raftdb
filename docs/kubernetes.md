# Running raftdb on Kubernetes

## What is here

| Path | Purpose |
|---|---|
| `Dockerfile` | Multi-stage build; non-root runtime image |
| `deploy/base/` | StatefulSet, headless Service, PodDisruptionBudget, Namespace |
| `deploy/overlays/kind/` | Local cluster (kind) |
| `deploy/overlays/production/` | Required anti-affinity, bigger resources and volumes, registry image, NetworkPolicy |
| `deploy/components/networkpolicy/` | Optional ingress restrictions (needs a CNI that enforces them) |
| `deploy/test/writer.yaml` | Test-only pod used by the chaos soak |
| `scripts/k8s_smoke.sh` | Build, deploy, write, kill a pod, read back |
| `scripts/k8s_chaos.sh` | Chaos soak; every acknowledged write must survive |
| `.github/workflows/` | `k8s-smoke` (every PR), `robustness` (nightly), `release-image` (on `v*` tags) |

## Design decisions

- **StatefulSet, not Deployment.** `--peers` addresses are fixed at startup, so every node needs a stable id and DNS name. Node id is the pod ordinal plus one.
- **`publishNotReadyAddresses: true`** on the headless Service. Pods must resolve each other before any is Ready, or a new cluster cannot form a quorum.
- **`podManagementPolicy: Parallel`.** Raft does not need ordered startup.
- **`updateStrategy: OnDelete`.** A cluster must not be left running mixed versions (see `docs/operations.md`), so upgrades are driven by hand.
- **PodDisruptionBudget `maxUnavailable: 1`.** Voluntary disruptions never take quorum away.
- **Memory limit, no CPU limit.** CPU throttling can delay heartbeats and cause elections.
- **PVC retention `Retain`.** Deleting or scaling the StatefulSet never deletes data.
- **Peers connect lazily.** Restarted pods get new IPs; DNS is re-resolved on reconnect.

## Local use

```
./scripts/k8s_smoke.sh                 # first run builds everything
SKIP_BUILD=1 ./scripts/k8s_smoke.sh    # reuse the image
kind delete cluster --name raftdb      # free memory when done
```

## Upgrade (manual, one pod at a time)

1. Build and push the new image tag; set it in the overlay.
2. `kubectl apply -k deploy/overlays/production`. Nothing restarts yet (`OnDelete`).
3. For each pod, highest ordinal first: `kubectl -n raftdb delete pod raftdb-N`, then wait until it is Ready before the next one. Finish in one sitting.
4. Follow `docs/operations.md` for the leader and version-compatibility rules.

## Production checklist

- [ ] Push a `v*` tag so `release-image` publishes the image; set that tag in `deploy/overlays/production`.
- [ ] Set a fast storage class that honours fsync (see the commented patch in the production overlay).
- [ ] Enable TLS and authorization (`docs/tls.md`, `docs/authorization.md`). **Not yet part of these manifests.**
- [ ] Alert on free disk space for every node and on pod restarts.
- [ ] Take backups (`raftdb backup`) and rehearse a restore (`docs/backup-restore.md`). **Not yet automated here.**
- [ ] Run `docs/pre-release-checklist.md` on real hardware.

## What the automated tests do and do not show

They show that a 3-node cluster on Kubernetes keeps every acknowledged write through pod kills, double kills (quorum loss), and frozen nodes. They run on shared CI machines, so they say nothing about performance. Real power loss, lying disks and multi-machine network behaviour are still untested, exactly as in the main README.
