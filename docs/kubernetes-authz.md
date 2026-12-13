# Authorization on Kubernetes

Mutual TLS decides who can connect. Roles (`docs/authorization.md`) decide what a connected client may do. Authorization
needs mutual TLS, because roles are identified by the verified client certificate.

## Wiring

- The ConfigMap `raftdb-authz` holds `authz.txt` and is mounted at `/authz`. Fingerprints are not secret, so a ConfigMap is
  used.
- `deploy/components/authz` sets `AUTHZ_FILE=/authz/authz.txt`. The entrypoint then adds `--authz-file`. It exits if TLS is
  not enabled or the file is missing.
- `scripts/k8s_authz.sh` builds the file from certificate fingerprints and uploads it. It always lists the shared node
  certificate as role `node` with label `nodes`, and `client.pem` as role `admin` with label `admin-client`. The backup job
  uses `client.pem`.

Add identities as `role:certfile:label` arguments, with `certfile` relative to `TLS_OUT`:

```
TLS_OUT=$HOME/raftdb-pki ./scripts/k8s_authz.sh read-write:billing.pem:billing read-only:dashboard.pem:dashboard
```

## Roles

| Role | May call |
|---|---|
| `read-only` | `Get` |
| `read-write` | `Get`, `Put`, `Delete` |
| `admin` | everything a client can do, including `AddNode`, `RemoveNode`, `Backup` |
| `node` | Raft transport only |

Node certificates cannot use the client API, and client certificates cannot speak the Raft protocol.

## Creating a client identity

Sign a certificate with the cluster CA (the commands follow `docs/tls.md`):

```
cd $HOME/raftdb-pki
openssl req -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -subj "/CN=billing" -keyout billing.key -out billing.csr
printf "subjectAltName=DNS:billing\nextendedKeyUsage=clientAuth\n" > ext-billing.cnf
openssl x509 -req -in billing.csr -CA ca.pem -CAkey ca.key -CAcreateserial -days 365 -extfile ext-billing.cnf -out billing.pem
chmod 600 billing.key
```

Then regenerate the authorization file with the new entry. A certificate may be listed only once.

## Node identity is not bound

All pods share one node certificate, so its entry is labelled `nodes`. A label such as `node1` would bind the certificate to
node id 1 and the other nodes' messages would be refused. As a result, a stolen node certificate can act as any node.
Per-pod certificates labelled `node1`, `node2` and `node3` would close this gap.

## Changing the policy

1. Regenerate the file with `scripts/k8s_authz.sh`.
2. Wait about a minute for Kubernetes to update the mounted ConfigMap.
3. Send `SIGHUP` to every node: `kubectl -n raftdb exec raftdb-N -- sh -c 'kill -HUP 1'`.

A successful reload logs `authz_reloaded`. An invalid file logs `authz_reload_failed` and the node keeps the old policy.
Revoking an identity is the same procedure with the line removed. A renewed certificate has a new fingerprint and needs a
new line; add the new line, reload, switch the client, then remove the old line and reload again.

A refused request returns gRPC `PermissionDenied` and logs `authz_denied`, at most one line per second per node. Allowed admin
operations are logged as `audit` events.

## What is tested

`k8s-authz` in CI checks that:

- admin can write and read
- read-only can read but not write
- a certificate signed by the CA but not listed is refused
- a client without a certificate is refused
- a node certificate used as a client is refused
- refusals are logged as `authz_denied`
- the cluster forms with node-role certificates and survives a pod kill
- the backup job completes with the admin certificate

Not tested: the reload and revocation steps above, which depend on how quickly Kubernetes updates the ConfigMap, and node
identity binding. Rehearse a revocation in a test cluster.

## Not provided

Per-key permissions, revocation lists, and authentication of the plain HTTP metrics port.
