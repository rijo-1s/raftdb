# TLS and backups on Kubernetes

## Mutual TLS

`deploy/components/tls` mounts the Secret `raftdb-tls` at `/tls` and sets `TLS_DIR`. The entrypoint then starts each node with
`--tls-cert`, `--tls-key`, `--tls-ca` and `--tls-require-client-cert`. If `TLS_DIR` is set and any file is missing, the pod
exits; it never falls back to plaintext. Switching a running plaintext cluster to TLS needs a full restart (`docs/tls.md`),
so enable TLS when the cluster is created.

`scripts/k8s_tls_certs.sh` follows the openssl recipe in `docs/tls.md`:

- a private CA (`ca.pem`, `ca.key`, valid 10 years)
- one node certificate, valid 825 days, shared by all pods. Its names are `*.raftdb.raftdb.svc.cluster.local`, the three
  pod names, and `localhost`; it allows server and client use.
- one client certificate (`client.pem`, `client.key`), valid 825 days, client use only

Options: `TLS_OUT` (output directory, default `/tmp/raftdb-tls`), `FORCE=1` (regenerate everything including the CA),
`SKIP_K8S=1` (write files only). Existing files are reused, so a second run only uploads the Secrets. Do not commit the
generated files.

All three pods share one node certificate. This keeps the setup simple, but a leaked key affects every node. Per-pod
certificates would limit that and would allow node identity binding (`docs/kubernetes-authz.md`).

The health and metrics port stays plain HTTP so the kubelet probes work. Keep it inside the cluster with the network policy
component. The certificate expiry metrics `tls_cert_not_after_seconds` and `tls_cert_expires_in_seconds` are described in
`docs/tls.md`.

### Client commands against a TLS cluster

Run them from a pod that is allowed to reach port 6001 and carries a client certificate:

```
raftdb get --cluster <cluster list> --tls-ca ca.pem --tls-cert client.pem --tls-key client.key mykey
```

Pods labelled `raftdb.io/client: "true"` are admitted by the network policy. If authorization is enabled, the certificate
must be listed in the authorization file (`docs/kubernetes-authz.md`). Node certificates cannot use the client API.

## Backups

`deploy/components/backup` creates the PersistentVolumeClaim `raftdb-backups` (10 Gi) and the CronJob `raftdb-backup`.

Each run:

1. Calls `raftdb backup` against `raftdb-0`, then `raftdb-1`, then `raftdb-2`, until one succeeds.
2. Restores the new file into an empty scratch directory with `raftdb restore`. This reopens the data with the real log code,
   so a backup that cannot be restored fails the job.
3. Deletes backup files older than 7 days (`RETENTION_DAYS`).

Settings: schedule `17 */6 * * *`, `concurrencyPolicy: Forbid`, at most 900 seconds per run, two retries. The job uses the
`admin` certificate because `Backup` requires that role.

Run one by hand:

```
kubectl -n raftdb create job manual-backup --from=cronjob/raftdb-backup
kubectl -n raftdb logs -f job/manual-backup
```

Limits (`docs/backup-restore.md`):

- A backup pauses the node it is taken from for about 13 ms per MB of state, the same cost as a compaction.
- State over 512 MiB cannot be backed up, because a backup is a single gRPC message.
- Backup files are not encrypted.
- `raftdb restore` always creates a single-node cluster.

The backup volume is in the same cluster as the data. Copy the files to storage outside the cluster, in another zone or
account, and encrypt that storage. Alerts `RaftdbBackupFailed` and `RaftdbBackupStale` watch the job
(`docs/kubernetes-monitoring.md`).

## What is tested

CI takes a backup over mutual TLS and verifies that it restores (`k8s-smoke / tls-and-backup` and `k8s-authz`). The full rebuild of a cluster from a backup is tested by `k8s-membership` (`docs/kubernetes-operations.md`).
