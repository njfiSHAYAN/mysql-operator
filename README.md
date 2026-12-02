# mysql-operator

A Kubernetes operator that runs a **MySQL 8.4 primary with asynchronous GTID replicas** and keeps that topology correct when pods, nodes or the operator itself fail.

Written in Go with controller-runtime (kubebuilder v4 scaffolding). One custom resource: `MySQLCluster` in `mysql.homework.dev/v1alpha1`.

The guiding rule throughout: **data safety first.** No path may lose acknowledged writes or create two writable primaries. When the operator can't prove an action is safe, it does nothing and says why in `status.conditions`.

---

## Status of this submission

The honest summary. Details are in the [failure-mode table](#failure-modes).

| Area | State |
|---|---|
| Owned resources (StatefulSet, 3 Services, Secret, ConfigMap) | Done, verified on kind |
| Replication bootstrap (clone plugin, `SOURCE_AUTO_POSITION=1`) | Done, verified on kind |
| Fencing / split-brain guard / safe re-promotion after primary restart | Done, verified on kind |
| Status conditions derived from live MySQL state | Done, verified on kind |
| Scale up / down (never removes the primary) | Done, verified on kind |
| Rolling restart on `mysqlConfig` change (replicas first, primary last) | Done, verified on kind |
| `storage.size`: expand or reject with condition | Reject path verified on kind; expand path **not verified** (kind's storage can't expand) |
| Stretch goal: **switchover** via `spec.primary` | Done, verified on kind with live writes (118/118 acknowledged writes present, ~1 s write outage) |
| Unit / envtest coverage of the decision logic | **Not done.** Only the kubebuilder envtest scaffold exists. See [Next steps](#next-steps) |
| `make quickstart`, `make e2e` | **Not done.** The verified manual steps are below |

---

## Quickstart

Requirements: docker, kind, go, kubectl. Fits in about 8 GB RAM (3 MySQL pods at 512Mi requests / 1Gi limits).

```bash
# 1. Cluster (1 control plane + 2 workers, node image pinned)
kind create cluster --name mysql-op --config hack/kind-config.yaml

# 2. Build the operator and load images into kind
export IMG=mysql-operator:dev
make docker-build IMG=$IMG
kind load docker-image $IMG --name mysql-op
docker pull mysql:8.4.3 && kind load docker-image mysql:8.4.3 --name mysql-op

# 3. Install CRD + RBAC + operator (leader election on)
make deploy IMG=$IMG
kubectl -n mysql-operator-system rollout status deploy/mysql-operator-controller-manager

# 4. A 3-member cluster
kubectl apply -f config/samples/mysql_v1alpha1_mysqlcluster.yaml
kubectl wait mysqlc/shop --for=condition=Ready --timeout=10m
kubectl get mysqlc shop
# NAME   PRIMARY   READY   DESIRED   STATUS               AGE
# shop   shop-0    3       3         AllReplicasHealthy   2m
```

### Using it

```bash
SQL='MYSQL_PWD="$(cat /etc/mysql-secrets/root-password)" mysql -uroot'

# Write through <name>-primary, read through <name>-replicas
kubectl exec shop-1 -c mysql -- bash -c "$SQL -h shop-primary -e \"CREATE DATABASE IF NOT EXISTS app; CREATE TABLE IF NOT EXISTS app.t (id INT AUTO_INCREMENT PRIMARY KEY, v TEXT); INSERT INTO app.t (v) VALUES ('hello')\""
kubectl exec shop-1 -c mysql -- bash -c "$SQL -h shop-replicas -NBe 'SELECT @@hostname, COUNT(*) FROM app.t'"

# Scale (scale subresource)
kubectl scale mysqlc shop --replicas=5

# Change MySQL config -> ordered rolling restart
kubectl patch mysqlc shop --type=merge -p '{"spec":{"mysqlConfig":{"max_connections":"700"}}}'

# Switchover (stretch goal)
kubectl patch mysqlc shop --type=merge -p '{"spec":{"primary":"shop-2"}}'

# Inspect
kubectl get mysqlc shop -o jsonpath='{range .status.conditions[*]}{.type}{"\t"}{.status}{"\t"}{.reason}{"\t"}{.message}{"\n"}{end}'
kubectl get pods -l app.kubernetes.io/instance=shop -L mysql.homework.dev/role
```

After a spec change, wait for `status.observedGeneration == metadata.generation` before trusting `Ready`. Right after a change, the old `Ready=True` can still be present:

```bash
GEN=$(kubectl get mysqlc shop -o jsonpath='{.metadata.generation}')
kubectl wait mysqlc/shop --for=jsonpath='{.status.observedGeneration}'=$GEN --timeout=2m
kubectl wait mysqlc/shop --for=condition=Ready --timeout=5m
```

---

## The API

```yaml
apiVersion: mysql.homework.dev/v1alpha1
kind: MySQLCluster
metadata:
  name: shop                    # <= 45 chars (derived names must fit 63)
spec:
  version: "8.4.3"              # must match ^8\.4\.[0-9]+$ (pinned, never latest)
  replicas: 3                   # 1..9, default 3 (1 primary + N-1 replicas)
  storage:
    size: 1Gi                   # may grow, never shrink (CEL)
    storageClassName: standard  # immutable (CEL)
  resources:
    requests: {cpu: 250m, memory: 512Mi}
    limits: {memory: 1Gi}
  rootPasswordSecretRef:        # optional; key "root-password". Generated if absent
    name: shop-root
  mysqlConfig:                  # merged into my.cnf [mysqld]; max 64 keys
    max_connections: "500"      # operator-managed keys are rejected (CEL)
  deletionPolicy: Retain        # Retain (default) | Delete        <- added
  primary: shop-2               # optional: request a switchover   <- added
status:
  observedGeneration: 4
  readyReplicas: 3
  primary: shop-0
  conditions: [Ready, Replicating, Progressing, ScaleDownBlocked, StorageResizeRejected]
```

**Changes to the suggested shape, and why:**
- `deletionPolicy`: an explicit, declarative opt-in to deleting data (requirement 7). It maps directly onto the StatefulSet's `persistentVolumeClaimRetentionPolicy.whenDeleted`, so no finalizer is needed.
- `primary`: a declarative switchover request. It's part of the spec, so it is validated (CEL: `<name>-<ordinal>` with ordinal < replicas) and versioned by `generation`. Empty means "keep the current primary".
- A **scale subresource**, so `kubectl scale mysqlc shop --replicas=N` works.

**Validation** is CRD-only (OpenAPI + CEL, no webhook): pinned 8.4.x version, replicas 1–9, no storage shrink, immutable storageClassName, no operator-managed keys in `mysqlConfig` (`server_id`, `gtid_mode`, `super_read_only`, `log_bin`, …, also in `-` form), name ≤ 45, and `spec.primary` must exist. Values containing newlines are also rejected in Go before rendering my.cnf, to prevent config injection.

---

## Architecture

### Objects (all with owner references, except where noted)

| Object | Purpose |
|---|---|
| StatefulSet `<name>` | `podManagementPolicy: Parallel`, `updateStrategy: OnDelete` (the operator orders restarts), PVC template `data`, `persistentVolumeClaimRetentionPolicy` {whenScaled: Retain, whenDeleted: per `deletionPolicy`} |
| Service `<name>` (headless) | Stable per-pod DNS `shop-N.shop.<ns>.svc`; `publishNotReadyAddresses: true` so members can reach each other before they are Ready |
| Service `<name>-primary` | Selects `mysql.homework.dev/role=primary`. The operator puts that label on exactly one pod, and readiness passes there only if the pod is writable |
| Service `<name>-replicas` | Selects `role=replica`. Readiness removes lagging or broken replicas |
| Secret `<name>-credentials` | Generated root / replication / healthcheck passwords (crypto/rand, never rotated by the operator). **Owned only if `deletionPolicy: Delete`** |
| ConfigMap `<name>-config` | `my.cnf`, `init.sh`, `readiness.sh`. Its hash is on the pod template, so a change triggers the rollout |

### Pod design

- **Init container** (`init.sh`) runs before every mysqld start. It writes `server_id = 100 + ordinal` and `report_host`. On **first boot only** it initializes the datadir itself: `mysqld --initialize-insecure`, then a private temp server with `--skip-networking`, users created with `sql_log_bin=0`, shutdown, and a marker file `/var/lib/mysql/.initialized` written **last** (a crash mid-init is simply redone). The image entrypoint can't do this, because our my.cnf boots every member with `super_read_only=ON`.
- **my.cnf** (managed part): `gtid_mode=ON`, `enforce_gtid_consistency=ON`, `log_bin`, `log_replica_updates=ON`, `read_only=ON` + `super_read_only=ON`, `plugin_load_add=mysql_clone.so`, `relay_log_recovery=ON`, `skip_name_resolve=ON`, `binlog_expire_logs_seconds=604800`, `datadir=/var/lib/mysql/data` (subdirectory: real volumes contain `lost+found`).
- **Probes**
  - *startup*: `mysqladmin ping`, up to 10 min (crash recovery, restart after clone).
  - *liveness*: `mysqladmin ping` only. It succeeds whenever mysqld answers, even with "access denied", so a busy primary or a lagging replica is **never** restarted.
  - *readiness*: `readiness.sh` infers the role from MySQL, not from labels. Writable means primary, ready if it answers. Read-only means replica, ready only if the IO and SQL threads are both `Yes` and `Seconds_Behind_Source ≤ 30`.
- **Credentials** reach the pod only as files from a projected Secret volume (0440, `fsGroup: 999`), never as env literals or command-line arguments.
- **Users**: `root@localhost`, `root@%` (used by the operator), `repl@%` (`REPLICATION SLAVE`, `BACKUP_ADMIN`), `healthchecker@127.0.0.1` (`REPLICATION CLIENT` only, local only).

### Who decides who the primary is?

**The operator, and only the operator.** Every mysqld boots read-only, so no pod can make itself primary. The operator's record is `status.primary` (falling back to `spec.primary`, then `<name>-0` at first bootstrap). It is written only **after** the member is confirmed writable, and it isn't cleared when the primary is down. Every pass checks MySQL against that record.

### How reconcile proceeds

Reconcile is level-triggered and idempotent. Every step is "observe, then act only if needed", and every action is re-verified against MySQL in the next pass, so the operator can be killed at any point.

```
1. Resources      CreateOrUpdate Secret -> ConfigMap -> Services -> StatefulSet
                  (StatefulSet replicas = max(spec.replicas, primaryOrdinal+1): never scale away the primary)
2. Observe        connect to every member: super_read_only, gtid_executed, SHOW REPLICA STATUS
3. FENCE          any writable member that is not the recorded primary -> super_read_only=ON
4. Primary down?  report Ready=False/PrimaryUnavailable and stop. There is NO automatic failover
5. SAFETY         every reachable replica's GTID set must be a subset of the primary's (GTID_SUBSET)
6. Switchover?    if spec.primary != status.primary: unroute -> fence -> wait -> detach -> record (see below)
7. PROMOTE        primary read-only? make it writable only if fencing succeeded everywhere,
                  no replica has data it lacks, and it has no replication channel
8. LABEL          role=primary only on a writable primary, role=replica on the others
9. REPLICAS       empty + no channel + primary has data -> CLONE from primary, delete pod (k8s restarts mysqld)
                  error 13114 (binlogs purged)          -> re-CLONE
                  no channel / wrong source             -> CHANGE REPLICATION SOURCE ... SOURCE_AUTO_POSITION=1
                  SQL error                             -> report only (data drift needs a human)
                  both threads stopped                  -> START REPLICA
10. ROLLOUT       pods with an old controller-revision-hash: delete ONE per pass, replicas first,
                  primary last, only when every member is healthy in MySQL AND its pod is Ready
11. STORAGE       patch PVCs up to spec.storage.size if the StorageClass allows expansion,
                  otherwise StorageResizeRejected=True
12. STATUS        computed from this pass's observation; written only if it changed
```

**Requeue / watches.** `.Owns()` on StatefulSet, Services, ConfigMap and Secret. A label-mapped watch on pods. `GenerationChangedPredicate` on the CR, so our own status writes don't trigger reconciles. `RequeueAfter` of 5 s after an action, 10 s while unhealthy and 30 s when healthy, because MySQL state changes emit no Kubernetes events. Errors use controller-runtime's exponential backoff. Condition messages contain counts, never raw MySQL error text, which changes on every read and would cause a status-write loop. Leader election is on (`--leader-elect` in the manager Deployment).

### Switchover (stretch goal)

Requested by setting `spec.primary`. Old = `status.primary`, target = `spec.primary`.

1. **Unroute**: remove `role=primary` from old, so the Service stops sending new connections.
2. **Fence**: old `super_read_only=ON`. From here on nobody can write.
3. **Catch up**: re-read old's (now final) `gtid_executed`; on the target, `WAIT_FOR_EXECUTED_GTID_SET(set, 20s)`.
4. **Detach**: on the target, `STOP REPLICA; RESET REPLICA ALL`.
5. **Record**: `status.primary = target`, persisted **before** the target becomes writable.

Then the **normal flow** promotes the target and repoints every other member (including old) to it. The switchover code never makes anything writable. The only code path that can do that is step 7 above, with all its checks.

Preconditions: old reachable (a switchover is not a failover), target reachable, not errant, no SQL error, and **before fencing** the target must be a healthy, caught-up replica, so the write outage stays short. If a precondition fails, the normal flow keeps (or restores) old as primary.

| Crash after step… | State left | Next pass |
|---|---|---|
| 1 | old writable, unlabeled | repeats 1, continues |
| 2 | no writer | skips 1–2, waits, detaches, records |
| 3 | no writer, target caught up | wait returns at once, detaches, records |
| 4 | no writer, target without channel | records |
| 5 | record = target, still read-only | normal flow promotes target, repoints others |
| user reverts `spec.primary` | old fenced | normal flow re-promotes old (all checks pass), repoints target back |

---

## Design decisions

| Decision | Chosen | Rejected, and why |
|---|---|---|
| Language / framework | Go, controller-runtime, kubebuilder v4 | Operator SDK: same libraries, more layers |
| Replica bootstrap | **Clone plugin**, donor = current primary | **xtrabackup**: extra image, streaming and prepare steps, arm64 friction. **mysqldump**: logical, slow on large data, careful GTID flags needed. Clone is built in, physical, consistent, carries `gtid_executed`, and runs as SQL |
| Restart after clone | Operator deletes the pod; Kubernetes is the supervisor | mysqld can't restart itself without systemd/mysqld_safe (error 3707) |
| Split-brain guard | Every member boots `super_read_only=ON`; only the operator unfences one member, after fencing all others | Booting writable: a restarted old primary could take writes |
| Failover | **None** (switchover only) | Automatic failover can't rule out two writable primaries without real fencing (STONITH / a quorum lease) and loses async writes by design |
| Initial data init | Own init container with marker file | Image entrypoint fails against `super_read_only=ON` (found on the cluster: `ERROR 1290`) |
| Update strategy | `OnDelete` + operator-ordered restarts | `RollingUpdate` restarts by ordinal and could restart the primary first |
| Pod management | `Parallel` | `OrderedReady` blocks scaling while any pod is unready |
| Rollout gate | MySQL healthy **and** pod Ready | MySQL view alone: the next pod was deleted before the previous one was back in the Service (found on the cluster) |
| Template drift | Hash of our desired pod template in an annotation | Comparing with the stored template always differs (API defaults), which causes update churn. Trade-off: a manual `kubectl edit` of the template isn't reverted until our template changes |
| Validation | OpenAPI + CEL | Webhook: needs certificates (cert-manager), and is down when the operator is down |
| Replica readiness | Both threads running + lag ≤ 30 s (as specified) | Consequence: while the primary restarts, replicas are NotReady too (read outage). A grace period for `Connecting` would trade freshness for availability |
| Deletion | `deletionPolicy`, no finalizer | Finalizer: risk of stuck deletes when the operator is down |
| MySQL access | `mysql.Client` interface + injected `Connector` | Direct SQL in the reconciler: not unit-testable |
| Replication auth | `SOURCE_SSL=1`, `GET_SOURCE_PUBLIC_KEY=1` | `caching_sha2_password` needs TLS or RSA. Certificates are server-generated and not verified (cert-manager is a next step) |
| Replica auto-start | Allowed (no `skip_replica_start`) | Replicas recover even when the operator is down. A read-only replica pulling from its source can't create a second writer |

---

## Deletion

Default `deletionPolicy: Retain`. `kubectl delete mysqlc shop` removes the StatefulSet, pods, Services and ConfigMap (garbage collection through owner references). **What remains:**
- PVCs `data-shop-0..N`, which hold the data (including PVCs of earlier scaled-away members)
- Secret `shop-credentials`. It's deliberately not owned: the retained data contains MySQL users whose passwords exist only in this Secret

Re-creating a `MySQLCluster` with the same name re-attaches the PVCs and the Secret. If the old primary wasn't `shop-0`, set `spec.primary` to it; otherwise the GTID-subset check refuses to promote a member with less data, and reports it.

**Opting in to deleting data:** set `spec.deletionPolicy: Delete` **before** deleting the cluster. The StatefulSet then gets `whenDeleted: Delete` (its PVCs are removed with it) and the Secret gets an owner reference. To clean up manually instead: `kubectl delete pvc,secret -l app.kubernetes.io/instance=shop`.

---

## Failure modes

"Verified" columns: **test** = automated test, **manual** = run by hand on kind during development (commands above), **no** = not verified.

| Failure | What the operator does | Verified |
|---|---|---|
| Replica pod deleted | Nothing needed: pod restarts on its PVC, init skipped (marker), replication auto-starts, GTID auto-position fetches only what was missed. No clone | manual (row written while down arrived: `1-4` → `1-5`) |
| Primary pod deleted | Pod boots read-only, without the role label, so it's out of the `-primary` endpoints. Operator: fence check OK, replicas ⊆ primary, makes it writable, relabels. Replicas reconnect by themselves | manual (~11–18 s write outage, exactly one writer after, no data lost) |
| Primary restart: replicas' IO threads `Connecting` | Replicas turn NotReady (task-defined readiness), so `-replicas` has no endpoints: a **read outage** for the same window | manual (documented trade-off) |
| Operator pod deleted / restarted | Level-triggered: new pod waits for the leader lease (≤ ~15 s with no leader), rebuilds caches, reconciles. MySQL is unaffected (the operator isn't in the data path) | manual (many operator restarts; no MySQL pod restarted, revisions unchanged) |
| Operator killed mid-switchover | Each step derived from MySQL state; the next pass finishes (see crash table) | **no**: designed for it, crash-injection procedure prepared but not run |
| Two operator pods during a rollout | Leader election: only the lease holder reconciles | manual (lease handover observed) |
| **Primary node lost** | **Not handled.** The StatefulSet doesn't recreate `shop-0` elsewhere (pod stuck Terminating/Unknown). Write outage until the node returns or an admin force-deletes the pod. kind's local-path PVs are node-bound anyway | no |
| Network partition operator ↔ primary | Operator reports PrimaryUnavailable and promotes nothing. The primary keeps serving the clients that reach it. No second writer is ever created | no |
| Someone sets `super_read_only=OFF` on a replica | Fenced again in the next pass (≤ 30 s) | no |
| Errant GTIDs on a replica | Replica flagged and left alone; promotion refused while it's reachable and the primary is read-only | no |
| Primary data lost (empty PVC re-initialized) | GTID-subset check: replicas have data the primary lacks, so it refuses to make it writable and reports. Needs a human (set `spec.primary`) | no |
| Status lost (CR deleted with Retain and re-created) | Falls back to `<name>-0`; refused by the subset check if that member has less data; user sets `spec.primary` | no |
| New member joins while the primary has data | Clone from primary, operator deletes the pod, configure auto-position | manual (scale 3→4 and 4→5) |
| Clone fails / operator dies mid-clone | GTID set still empty next pass, so it clones again | no |
| Replica offline longer than binlog retention (error 13114) | Re-clone (safe: GTID-subset check proved no errant data) | no |
| Replica SQL error (data drift, e.g. 1062) | Reported in log and `Replicating=False`. **Not auto-fixed** | no |
| Init container crashes during first boot | No marker: the next start wipes the half-initialized datadir and redoes init | no (path exercised by the initial bug, see Design decisions) |
| Scale-down would remove the primary | API: CEL rejects if `spec.primary` ≥ replicas. Operator: StatefulSet held at `primaryOrdinal+1`, `ScaleDownBlocked=True` | manual (both layers) |
| Scale down, then up again | PVCs retained, same ordinal reuses its PVC and catches up via GTID, no clone | manual (row written while scaled down arrived) |
| `mysqlConfig` change | One pod at a time, replicas (highest ordinal first) then primary, each only when everything is healthy and Ready | manual (600 → 700, order shop-2, shop-1, shop-0) |
| `storage.size` increase, class can't expand | Nothing patched; `StorageResizeRejected=True` with class and sizes. Spec can't be reverted (CEL no-shrink) | manual (kind `standard`) |
| `storage.size` increase, class can expand | PVCs patched; `Progressing=ExpandingVolumes` until capacity matches | no |
| Expansion needs a pod restart (`FileSystemResizePending`) | **Not handled** | no |
| Someone deletes `<name>-primary` Service | Recreated within ~1 s (new ClusterIP; DNS-based clients unaffected) | manual |
| Switchover with live writes | ~1 s write outage; never two writers | manual (118 acknowledged writes, 118 rows on every member) |
| Switchover target lagging | Doesn't fence; reports and waits | no |
| Primary disk lost before replicas fetched recent writes | **Not handled**: async replication can lose acknowledged writes in this case by definition. Semi-sync would close it | no |
| Disk full on the primary | **Not handled**: writes fail in MySQL; readiness still passes (answers queries); no condition | no |
| Missing `rootPasswordSecretRef` Secret / invalid config | `Ready=False/ReconcileError` with the message, retried with backoff | no |
| Stale informer cache after a status write | Duplicate identical status patch (idempotent). Correctness never relies on reading our own write | manual (observed) |
| Operator image upgrade | No MySQL pod is restarted unless our desired pod template changed | manual |

---

## Development

```bash
make manifests generate   # after changing api/v1alpha1/*_types.go or markers
go build ./... && go vet ./...
make install              # re-apply the CRD
```

Redeploy after a code change (the same tag requires a restart; unique tags per build would avoid that):

```bash
make docker-build IMG=$IMG && kind load docker-image $IMG --name mysql-op
kubectl -n mysql-operator-system rollout restart deploy/mysql-operator-controller-manager
```

Code map:

| Path | Content |
|---|---|
| `api/v1alpha1/mysqlcluster_types.go` | API, validation markers, CEL rules |
| `internal/controller/mysqlcluster_controller.go` | Reconcile flow, RBAC markers, watches |
| `internal/controller/{names,secret,config,service,statefulset}.go` | Pure builders for owned objects |
| `internal/controller/replication.go` | Observe / fence / safety / promote / label / replicas |
| `internal/controller/switchover.go` | Switchover steps |
| `internal/controller/rollout.go` | Ordered restarts for template changes |
| `internal/controller/storage.go` | PVC expansion / rejection |
| `internal/controller/status.go` | Conditions from observation |
| `internal/mysql/client.go` | The only code that speaks SQL, behind an interface |

---

## Next steps

With another week, in priority order:

1. **Tests.** Unit tests for the decision logic with a fake `mysql.Client` (never promote while another member is writable or a replica has more data, clone only when empty and the primary has data, switchover resumes from every crash point, rollout order and gating, status conditions). envtest for owned objects, owner references, CEL rejections and idempotency (second reconcile is a no-op). A `make e2e` kind script that writes through `-primary` and asserts the rows on every replica, then repeats after pod kills, scaling and a switchover.
2. **`make quickstart`**: one command from docker/kind/go to a running sample, with a unique image tag per build.
3. **Run the crash-injection procedure for switchover** (stop the operator, fence the old primary by hand, restart the operator, verify it finishes) and turn it into an e2e case.
4. **Small correctness fixes** found while testing: write `status.primary` and `Ready=False/SwitchoverInProgress` in one status patch (today, for an instant, status shows the new primary as healthy before it is writable); add `fieldPath` to the root CEL rule (errors currently show `<nil>`); pin `golang`, `distroless` and `mysql` images by digest.
5. Use **switchover inside the rolling restart** (switch to an updated replica, then restart the old primary as a replica) to remove the primary-restart write outage.
6. **Async clone**: start the clone and poll `performance_schema.clone_status` across passes instead of blocking a reconcile; choose a healthy replica as donor.
7. A **validating webhook** for checks CEL can't do (is the StorageClass expandable?), so an impossible `storage.size` is rejected before it's stored.
8. `FileSystemResizePending` handling, a disk-full condition, an optional readiness grace period for replicas while the primary restarts.
9. TLS with cert-manager (replication and clients), a least-privilege operator user instead of root, and a label-filtered Secret cache.
10. Semi-synchronous replication as an option, to close the "primary disk lost" gap. Only then consider automatic failover, with a real fencing mechanism.
