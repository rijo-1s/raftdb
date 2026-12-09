# TLS and backups on Kubernetes

## Mutual TLS

- `deploy/components/tls` mounts the Secret `raftdb-tls` at `/tls` and sets `TLS_DIR`. The entrypoint then starts
  every node with `--tls-cert/--tls-key/--tls-ca --tls-require-client-cert`.
- If `TLS_DIR` is set and a file is missing, the pod **refuses to start**. It never falls back to plaintext.
- `scripts/k8s_tls_certs.sh` follows the openssl recipe in `docs/tls.md`: a private CA, one node certificate valid for the
  pod DNS names (`*.raftdb.raftdb.svc.cluster.local`, plus `localhost`), and one client certificate. `ca.key` stays on
  your machine and is never uploaded. Never commit the generated files.
- All three nodes share one certificate. That is simple and fine for this design; per-pod certificates (for example with
  cert-manager) would limit the damage of one leaked key and are a reasonable later step.
- The health and metrics port stays plain HTTP so kubelet probes work. Keep it inside the cluster with the
  `networkpolicy` component.

### Running client commands against a TLS cluster

Pods carry the node certificate, which is also valid as a client certificate:

```
kubectl -n raftdb exec raftdb-0 -- raftdb get --cluster "<cluster list>" \
  --tls-ca /tls/ca.pem --tls-cert /tls/node.pem --tls-key /tls/node.key mykey
```

Application clients should use `raftdb-client-tls` (`ca.pem`, `client.pem`, `client.key`) and carry the label
`raftdb.io/client: "true"` so the NetworkPolicy lets them in.

### Rotating certificates

Certificates are read once at startup (`docs/tls.md`). To rotate with the same CA:

1. `FORCE=1 ./scripts/k8s_tls_certs.sh` (this makes a **new CA**; to keep the CA, delete only `node.*` and `client.*`
   in the output directory before running it).
2. Restart the pods one at a time, waiting for Ready in between (`kubectl -n raftdb delete pod raftdb-N`).

Alert on `tls_cert_expires_in_seconds` below 14 days. Node certificates are valid for 825 days.

Changing the CA itself takes two rounds with both CAs in `ca.pem` (see `docs/tls.md`).

## Backups

- `deploy/components/backup` runs a CronJob every 6 hours. It calls `raftdb backup` against each node in turn until one
  succeeds, then **runs `raftdb restore` into an empty scratch directory** as a drill. If the backup cannot be restored,
  the job fails and shows up as a failed Job. Old backups are deleted after 7 days.
- A backup pauses the node it is taken from for about 13 ms per MB of state (`docs/backup-restore.md`), the same cost as a
  compaction. State over 512 MiB cannot be backed up (single gRPC message).
- Backups are stored on the PVC `raftdb-backups`. **That volume is in the same cluster.** For disaster recovery copy the
  files to storage outside the cluster, and encrypt that storage (backup files are not encrypted).
- Run one by hand: `kubectl -n raftdb create job manual-backup --from=cronjob/raftdb-backup`.

### What is and is not automated

Automated and tested in CI: taking a backup over mutual TLS, and verifying it can be restored.

**Not automated and not tested here: the full disaster-recovery rebuild.** `raftdb restore` always creates a *single-node*
cluster, so recovery means restoring one node and then growing the cluster again with `add-node`. Rehearse that in a
scratch namespace and write down the exact steps before you rely on it.

## Authorization

mTLS decides who can connect; it does not limit what they can do. Every holder of a certificate signed by your CA has
full access until `--authz-file` roles are configured (`docs/authorization.md`). That layer is not part of these manifests yet.
