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

## Rebuilding a cluster from a backup

Tested by the `k8s-membership` workflow (`scripts/k8s_membership_smoke.sh`). `raftdb restore` creates a single-node cluster
(`docs/backup-restore.md`), so the rebuild restores node 1 alone and grows the cluster back with `add-node`. Writes made after
the backup are lost.

Before you start, every pod and every node volume of the old cluster must be gone. Never restore under an id that a running
node of the old cluster can still reach (`docs/backup-restore.md`).

1. Delete the StatefulSet and the node volumes. Keep the `raftdb-backups` volume.
   ```
   kubectl -n raftdb delete statefulset raftdb
   kubectl -n raftdb delete pvc data-raftdb-0 data-raftdb-1 data-raftdb-2
   ```
2. Create an empty volume for node 1. Use the same size and storage class as the StatefulSet (20Gi in the production overlay):
   ```
   kubectl apply -f - <<'EOF'
   apiVersion: v1
   kind: PersistentVolumeClaim
   metadata:
     name: data-raftdb-0
     namespace: raftdb
   spec:
     accessModes: ["ReadWriteOnce"]
     resources:
       requests:
         storage: 20Gi
   EOF
   ```
3. Restore the newest backup into it. The job restores into a subdirectory and moves the files to the volume root, because
   `raftdb restore` cannot target a mount point. Replace the image tag with the release you run:
   ```
   sed 's|image: raftdb:dev|image: ghcr.io/rijo-1s/raftdb:<tag>|' deploy/test/restore-job.yaml | kubectl apply -f -
   kubectl -n raftdb wait --for=condition=complete job/raftdb-restore --timeout=300s
   ```
4. Start node 1 alone. The entrypoint reads three variables, each a space-separated list of pod ordinals: `RAFTDB_MEMBERS`
   (members when the node starts), `RAFTDB_KNOWN` (nodes that may join later) and `RAFTDB_JOIN` (nodes that start with
   `--join`).
   ```
   kubectl kustomize deploy/overlays/production | sed 's/^  replicas: 3$/  replicas: 0/' | kubectl apply -f -
   kubectl -n raftdb set env statefulset/raftdb RAFTDB_MEMBERS=0 RAFTDB_KNOWN="1 2"
   kubectl -n raftdb scale statefulset/raftdb --replicas=1
   kubectl -n raftdb wait --for=condition=Ready pod/raftdb-0 --timeout=300s
   ```
   Read some keys with an application certificate to check the data.
5. Add node 2. Start its pod with `--join`, then add it to the cluster from a pod that carries a client certificate with the
   `admin` role:
   ```
   kubectl -n raftdb set env statefulset/raftdb RAFTDB_MEMBERS=0 RAFTDB_KNOWN="1 2" RAFTDB_JOIN=1
   kubectl -n raftdb scale statefulset/raftdb --replicas=2
   kubectl -n raftdb wait --for=jsonpath='{.status.phase}'=Running pod/raftdb-1 --timeout=180s
   raftdb add-node --cluster 1=raftdb-0.raftdb.raftdb.svc.cluster.local:6001 --tls-ca ca.pem --tls-cert client.pem --tls-key client.key 2
   kubectl -n raftdb wait --for=condition=Ready pod/raftdb-1 --timeout=300s
   ```
   Right after an election the command can answer "retry shortly"; repeat it after a few seconds.
6. Add node 3 the same way, with `RAFTDB_MEMBERS="0 1"`, `RAFTDB_JOIN=2`, `--replicas=3`, the cluster list of nodes 1 and 2, and
   node id `3`.
7. Make every node write a snapshot of its own (next section), then return to the normal configuration and restart the pods
   one at a time, highest ordinal first:
   ```
   kubectl -n raftdb set env statefulset/raftdb RAFTDB_MEMBERS- RAFTDB_KNOWN- RAFTDB_JOIN-
   kubectl -n raftdb delete pod raftdb-2 --wait=true
   kubectl -n raftdb wait --for=condition=Ready pod/raftdb-2 --timeout=300s
   ```
   Repeat for `raftdb-1` and `raftdb-0`.

### Do not restart a new node too early (v0.4.0 and earlier)

In v0.4.0 and earlier, a node that joined by receiving a snapshot older than its own addition was treated as removed if it
restarted without `--join` before it had written a snapshot of its own. It wrote `node.removed` and refused to start until its
volume was wiped (`refusing to start: node N was removed from the cluster`). Keeping `--join` is not a fix: a node started with
`--join` does not take part in elections. Later versions record the joining node in the snapshot they store, so the restart is
safe at any time. The steps below stay correct for every version.

A node writes a snapshot after `--compaction-threshold` applied entries (default 50). On v0.4.0 and earlier, write at least 120
small keys after adding nodes, then check that each pod's snapshot file changed before you restart anything:

```
kubectl -n raftdb exec raftdb-1 -- stat -c '%Y-%s' /data/node.wal.snapshot
```

Run it before and after the writes; the value must differ. On those versions `raft_snapshots_taken_total` is never incremented and
always reads 0. Later versions count compactions in it, so a value of 1 or more on the new node shows that it wrote a snapshot
of its own.

## Removing and replacing a node

Tested for the node with the highest ordinal (`raftdb-2`, id 3) by `scripts/k8s_membership_smoke.sh`. A StatefulSet scales down
from the highest ordinal, so other nodes cannot be retired this way. Use a client certificate with the `admin` role.

1. Check that the node is not the leader. A leader cannot remove itself, and the error does not say so:
   ```
   cannot remove node: not leader, not a member, another config change is in flight, or this leader has not yet applied its
   first entry after the election (retry shortly)
   ```
   With monitoring installed, `raft_is_leader == 1` shows the leader. If the leader is `raftdb-2`, restart that pod so that
   another node wins the election, and check again.
2. Remove it: `raftdb remove-node --cluster <the three addresses> <tls flags> 3`.
3. Write at least 120 small keys and wait until both remaining nodes have a new snapshot file (see above). This matters: if the
   removal is still in the leader's log, a fresh node 3 replays its own removal when it joins, stays removed for good and writes
   `node.removed`. Once the leader has compacted past the removal, the joiner receives a snapshot that already contains it.
4. Retire the pod and wipe its volume:
   ```
   kubectl -n raftdb scale statefulset/raftdb --replicas=2
   kubectl -n raftdb wait --for=delete pod/raftdb-2 --timeout=180s
   kubectl -n raftdb delete pvc data-raftdb-2
   ```
5. To bring the node back, start it with `--join` and add it:
   ```
   kubectl -n raftdb set env statefulset/raftdb RAFTDB_MEMBERS="0 1" RAFTDB_JOIN=2
   kubectl -n raftdb scale statefulset/raftdb --replicas=3
   kubectl -n raftdb wait --for=jsonpath='{.status.phase}'=Running pod/raftdb-2 --timeout=180s
   raftdb add-node --cluster <addresses of nodes 1 and 2> <tls flags> 3
   ```
6. Write at least 120 small keys and wait for node 3 to write a snapshot of its own, then remove the variables and restart
   `raftdb-2`:
   ```
   kubectl -n raftdb set env statefulset/raftdb RAFTDB_MEMBERS- RAFTDB_JOIN-
   kubectl -n raftdb delete pod raftdb-2 --wait=true
   ```

## Disk space

raftdb refuses writes when free space on the data volume falls below `--min-free-mb`. The production overlay sets this to
1024 MiB; the raftdb default is 256. The check runs about once a second and also after a burst of accepted writes, so the
floor must be larger than the amount that can be written between two checks plus the room that snapshots and log rewrites
need. Queued writes that were already accepted still finish after the guard engages. Grow the volumes well before the
floor is reached (`RaftdbDiskLow` and `RaftdbDiskFillingUp` alert on this).

Growing a volume requires a storage class that supports expansion. Edit the PersistentVolumeClaim of each pod
(`data-raftdb-N`) one at a time.

## Scaling and membership

The cluster has three nodes. Changing `replicas` in the StatefulSet does not change raftdb membership. Rebuilding from a backup
and removing or replacing node 3 are covered above and tested. Growing beyond three nodes, which also needs `REPLICAS`, the
Service and the PodDisruptionBudget to change, and replacing a node other than the highest ordinal, are not tested.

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
| Pod restarts in a loop, log says `refusing to start: node N was removed from the cluster` | The node restarted without `--join` before it had written its own snapshot, or it replayed its own earlier removal | Wipe the volume and add the node again as described in "Removing and replacing a node" |
| `remove-node` keeps answering "cannot remove node: not leader, not a member, ..." | The target is the current leader, or not a member | `raft_is_leader`; restart the leader if it is the target, then retry |
| `raft_snapshots_taken_total` stays 0 | v0.4.0 and earlier: the counter is not implemented | Compare `stat -c '%Y-%s' /data/node.wal.snapshot` before and after writes |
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

- The rebuild and membership procedures are manual. Growth beyond three nodes and replacing nodes other than the highest ordinal are untested.
- Node identity binding is not used, because all pods share one node certificate (`docs/kubernetes-authz.md`).
- The metrics port is unauthenticated HTTP; restrict it with the network policy.
- Real power loss, lying disks and multi-machine network behaviour are untested, as noted in the main README.
