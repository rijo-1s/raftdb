# Operating raftdb on Kubernetes

Commands assume the namespace `raftdb` and the production overlay. Procedures marked "not tested" have not been run in CI;
rehearse them in a test cluster before relying on them.

## Installing on a real cluster

1. Check the prerequisites in `docs/kubernetes.md`: three schedulable nodes, a storage class that honours fsync.
   ```
   kubectl get nodes
   kubectl get storageclass
   ```
2. Choose the storage class. In `deploy/overlays/production/kustomization.yaml`, uncomment the `storageClassName` patch and
   set the class. Without it the cluster default is used.
3. Create the certificates. Write them to a protected directory, not the default `/tmp`:
   ```
   TLS_OUT=$HOME/raftdb-pki ./scripts/k8s_tls_certs.sh
   ```
   This creates the namespace and the Secrets `raftdb-tls` and `raftdb-client-tls`. `ca.key` is never uploaded. Move it to
   offline storage; it is needed again for rotation.
4. Create the authorization file:
   ```
   TLS_OUT=$HOME/raftdb-pki ./scripts/k8s_authz.sh read-write:billing.pem:billing
   ```
   Add one `role:certfile:label` argument per application identity. See `docs/kubernetes-authz.md` for creating those
   certificates.
5. Apply the overlay. Use `production-monitoring` instead if the Prometheus Operator is installed.
   ```
   kubectl apply -k deploy/overlays/production
   ```
6. Verify (next section).

The pods do not start if the Secrets or the ConfigMap are missing. This is intended: the entrypoint refuses to run without
TLS or authorization files when they are configured.

## Verifying an installation

```
kubectl -n raftdb get pods -o wide
kubectl -n raftdb logs raftdb-0 | grep 'tls=on authz=on'
```

- All three pods are `1/1 Running` and are on different nodes.
- The log line shows `tls=on authz=on`.
- A write and a read succeed with an application certificate:
  ```
  raftdb put --cluster <cluster list> --tls-ca ca.pem --tls-cert billing.pem --tls-key billing.key key value
  ```
  The cluster list is `1=raftdb-0.raftdb.raftdb.svc.cluster.local:6001,2=raftdb-1...,3=raftdb-2...`, reached from inside the
  cluster.
- A manual backup completes:
  ```
  kubectl -n raftdb create job first-backup --from=cronjob/raftdb-backup
  kubectl -n raftdb wait --for=condition=complete job/first-backup --timeout=300s
  ```

## Upgrading

An upgrade replaces one pod at a time. Do not leave the cluster running mixed versions after you finish
(`docs/operations.md`).

1. Read `docs/releases/<target version>.md`, in particular Compatibility and Upgrade notes, and `docs/operations.md`.
   raftdb gives no on-disk or wire compatibility guarantee between versions (README, Known limitations).
2. Take a backup and wait for it to finish:
   ```
   kubectl -n raftdb create job pre-upgrade --from=cronjob/raftdb-backup
   kubectl -n raftdb wait --for=condition=complete job/pre-upgrade --timeout=300s
   ```
3. Set the new tag in `deploy/overlays/production/kustomization.yaml` and apply it. Nothing restarts, because the
   update strategy is `OnDelete`.
   ```
   kubectl apply -k deploy/overlays/production
   ```
4. Restart the pods one at a time. Restart the leader last. If monitoring is installed, `raft_is_leader == 1` shows which
   node leads. For each pod:
   ```
   kubectl -n raftdb delete pod raftdb-2 --wait=true
   kubectl -n raftdb wait --for=condition=Ready pod/raftdb-2 --timeout=300s
   ```
   Do not delete the next pod until the previous one is Ready. A restart normally takes a few seconds; allow up to five
   minutes before investigating.
5. After the last pod, check that all three are Ready, that a write succeeds, and that no alert is firing.

Rollback is the same procedure with the previous tag. Whether an older version can read data written by a newer one is stated
in the Compatibility section of the release notes; without a statement, assume it cannot. Restoring the pre-upgrade backup is
the safe way back.

## Rotating certificates

Certificates are read once at startup (`docs/tls.md`), so rotation means replacing the Secret and restarting the pods one
at a time. Because the authorization file identifies certificates by fingerprint, the new fingerprints must be listed
before any pod uses the new certificate. Not tested.

1. Copy the PKI directory and keep the old node and client certificates under new names. Delete the old keys so the script
   generates new ones; `ca.pem` and `ca.key` stay, so the CA does not change:
   ```
   cp -r $HOME/raftdb-pki $HOME/raftdb-pki-new
   cd $HOME/raftdb-pki-new
   mv node.pem old-node.pem
   mv client.pem old-client.pem
   rm -f node.key node.csr client.key client.csr
   cd ~/raftdb
   ```
2. From the repository root, generate the new certificates without touching the cluster:
   ```
   SKIP_K8S=1 TLS_OUT=$HOME/raftdb-pki-new ./scripts/k8s_tls_certs.sh
   ```
3. Build an authorization file that lists both old and new fingerprints and apply it:
   ```
   TLS_OUT=$HOME/raftdb-pki-new ./scripts/k8s_authz.sh node:old-node.pem:nodes-old admin:old-client.pem:admin-client-old
   ```
   Wait about a minute for the ConfigMap volume to update, then send `SIGHUP` to each node:
   ```
   kubectl -n raftdb exec raftdb-0 -- sh -c 'kill -HUP 1'
   ```
   Repeat for `raftdb-1` and `raftdb-2`. The nodes log `authz_reloaded`.
4. Apply the new Secrets. The files already exist, so the script only uploads them:
   ```
   TLS_OUT=$HOME/raftdb-pki-new ./scripts/k8s_tls_certs.sh
   ```
5. Restart the pods one at a time as in the upgrade procedure.
6. Rebuild the authorization file without the old entries, wait, send `SIGHUP` to each node, and archive the old directory.

Changing the CA itself takes two rounds with both CAs in `ca.pem` (`docs/tls.md`).

Alert on `tls_cert_expires_in_seconds` (`docs/kubernetes-monitoring.md`). Node and client certificates made by the script are
valid for 825 days.

## Backups and restore

The backup CronJob runs every six hours and checks each backup by restoring it into a scratch directory
(`docs/kubernetes-tls-backup.md`). A failed job means a backup could not be taken or could not be restored.

Backups are stored on a volume in the same cluster. Copy them to storage outside the cluster and encrypt that storage.

Restoring is not tested. `raftdb restore` creates a single-node cluster, so a full rebuild means restoring one node and
growing the cluster back with `add-node` (`docs/backup-restore.md`). The entrypoint always starts a node with all of its
peers (the `REPLICAS` environment variable, default 3), so the first start of a restored node needs `REPLICAS=1`. Write down
and rehearse the exact steps in a scratch namespace before you need them.

## Disk space

raftdb refuses writes when free space on the data volume falls below `--min-free-mb`. The production overlay sets this to
1024 MiB; the raftdb default is 256. The check runs about once a second and also after a burst of accepted writes, so the
floor must be larger than the amount that can be written between two checks plus the room that snapshots and log rewrites
need. Queued writes that were already accepted still finish after the guard engages. Grow the volumes well before the
floor is reached (`RaftdbDiskLow` and `RaftdbDiskFillingUp` alert on this).

Growing a volume requires a storage class that supports expansion. Edit the PersistentVolumeClaim of each pod
(`data-raftdb-N`) one at a time.

## Scaling and membership

The cluster has three nodes. Changing `replicas` in the StatefulSet does not change raftdb membership and is not supported.
Adding or removing a node is a raftdb operation (`add-node`, `remove-node`, `docs/operations.md`), and the entrypoint would
also need its peer list changed. This is not automated or tested here.

## Troubleshooting

Start with:

```
kubectl -n raftdb get pods -o wide
kubectl -n raftdb describe pod raftdb-0
kubectl -n raftdb logs raftdb-0 --tail=100
kubectl -n raftdb get events --sort-by=.lastTimestamp | tail -20
```

| Symptom | Likely cause | Check |
|---|---|---|
| Pod `0/1`, events show readiness probe 503 | The node is running but cannot serve or redirect, usually because it has not heard from a leader | Look for `peer_unreachable` in the logs of all pods; check DNS, TLS and authorization errors |
| Pod restarts at start, log says `TLS_DIR is set but ... is missing` | The Secret `raftdb-tls` is missing or incomplete | `kubectl -n raftdb get secret raftdb-tls` |
| Pod restarts at start, log says `AUTHZ_FILE ... is missing` | The ConfigMap `raftdb-authz` is missing | `kubectl -n raftdb get configmap raftdb-authz` |
| Pod stays `Pending` | No storage class, or fewer than three nodes with the required anti-affinity | `kubectl -n raftdb describe pod` |
| Cluster does not form after enabling authorization | Node certificates are not listed with role `node` | Compare fingerprints in the ConfigMap with `openssl x509 -fingerprint -sha256` |
| Client gets `PermissionDenied` | The certificate is not listed (a renewed certificate has a new fingerprint) or its role is too low | `authz_denied` events in the node logs |
| Client gets `transport error` | TLS mismatch: wrong CA, name not covered by the certificate, expired certificate, no client certificate | `docs/tls.md` troubleshooting |
| Writes rejected with "data volume nearly full" | Free space is below `--min-free-mb` | `node_disk_free_bytes`; grow the volume or free space |
| Backup job fails | No node produced a backup, the restore drill failed, or the state is over 512 MiB | `kubectl -n raftdb logs job/<name>` |
| A node restart takes minutes | Peer connection attempts hanging on a stale address (fixed in v0.3.0) | Image tag; `peer_unreachable` errors containing `no reply within 2s` |

## Known limitations

- No automated disaster-recovery rebuild, no automated membership changes.
- Node identity binding is not used, because all pods share one node certificate (`docs/kubernetes-authz.md`).
- The metrics port is unauthenticated HTTP; restrict it with the network policy.
- Real power loss, lying disks and multi-machine network behaviour are untested, as noted in the main README.
