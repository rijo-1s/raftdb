# Authorization on Kubernetes

Mutual TLS decides who can connect. Roles (`docs/authorization.md`) decide what they may do. This repository wires
`--authz-file` in through `deploy/components/authz`.

## How it is set up

- The ConfigMap `raftdb-authz` holds `authz.txt` and is mounted at `/authz`. The entrypoint adds `--authz-file` when
  `AUTHZ_FILE` is set. It refuses to start if the file is missing or if TLS is off (roles are identified by the verified
  client certificate).
- `scripts/k8s_authz.sh` builds the file from certificate fingerprints. It always lists:
  - the shared node certificate as role `node`, label `nodes`
  - `client.pem` as role `admin`, label `admin-client`. The backup CronJob uses this certificate, because `Backup`
    needs `admin`.
- Add other identities as `role:certfile:label`, for example
  `./scripts/k8s_authz.sh read-write:billing.pem:billing read-only:dashboard.pem:dashboard`.

## Roles

| Role | May call |
|---|---|
| `read-only` | `Get` |
| `read-write` | `Get`, `Put`, `Delete` |
| `admin` | everything a client can do, including `AddNode`, `RemoveNode`, `Backup` |
| `node` | Raft transport only |

Node certificates can never use the client API, and client certificates can never speak the Raft protocol.

## Node identity is NOT bound here

All pods share one node certificate, so its entry is labelled `nodes`. Labelling it `node1` would bind the certificate to
node id 1 and the other nodes' messages would be refused. The consequence: a stolen node certificate could speak as any
node. Per-pod certificates (for example from cert-manager) with labels `node1`, `node2`, `node3` would close that gap.

## Day-to-day operations

- **Add or change an identity:** regenerate the file with `scripts/k8s_authz.sh`, wait about a minute for the ConfigMap
  volume to sync, then send SIGHUP to every node: `kubectl -n raftdb exec raftdb-N -- sh -c 'kill -HUP 1'`. The nodes log
  `authz_reloaded`, or `authz_reload_failed` and keep the old policy if the file is invalid.
- **Revoke:** remove the line, sync, SIGHUP. A renewed certificate has a new fingerprint and needs a new line.
- **Order for a certificate renewal:** add the new fingerprint, reload, switch the client, remove the old line, reload.

## What is tested automatically

`k8s-authz` in CI checks that admin can write and read, read-only can read but not write, an unlisted certificate and a
client without a certificate are refused, a node certificate is refused as a client, refusals are logged, the cluster forms
and survives a pod kill, and the backup job completes.

**Not tested:** the SIGHUP reload and revocation steps above (they depend on how quickly Kubernetes syncs the ConfigMap),
and node-identity binding. Try a revocation in a test cluster before relying on it.

## Still not provided (same as raftdb itself)

Per-key permissions, revocation lists, and authentication of the plain HTTP metrics port. Keep that port inside the cluster
with the NetworkPolicy component.
