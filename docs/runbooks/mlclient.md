# Runbook: the MLClient collector (generation 1, ported)

The MLClient is the Java collector that fills the landing tables: it subscribes
to MonALISA (Jini) for the ALICE farms, fetches job details from JAliEn, and
writes `mon_jobs_data_v3`, `mon_jdls`, `job_info` and `trace` into PostgreSQL
(it creates them itself with `CREATE TABLE IF NOT EXISTS`). Generation 1 has run
it on its own cluster for years. This repo carries the **same collector, same
image build, same behaviour** inside the datalake-v2 cluster, so the new
infrastructure runs in parallel with gen-1 and its own landing database fills
from the same sources (owner decision: "deploy our own ML client, the one that
is in Gen 1, as it is").

It is **off**. Nothing renders until `mlclient.enabled` is `true` (default
`false` in both charts), because the grid certificate it authenticates with has
expired and only the owner can renew it. Everything below is what to do to turn
it on, and how to know it works.

## 1. What is in Git

| Object | Where | Notes |
|---|---|---|
| Deployment `mlclient` | `datalake-orchestration` | 1 replica, strategy `Recreate`, image `groundnuty/mlclient@sha256:6a254de3...` (the `66ff27d` build, pushed 2025-10-29, linux/amd64; gen-1's chart template names `0.1.6`, which is not what ran) |
| CronJob `mlclient-restarter` + ServiceAccount, Role, RoleBinding | `datalake-orchestration` | daily at midnight, `kubectl rollout restart deployment/mlclient`; the Role is `get`+`patch` on that one Deployment by name |
| ExternalSecret `mlclient-grid` | `datalake-orchestration` | certificate, key, passphrase, from the remote key `mlclient-grid` |
| ExternalSecret `landing-mon-user` | `datalake-orchestration` | the database password, from the remote key `landing-mon-user` |
| ExternalSecret `landing-mon-user` | `datalake-storage` | the same remote key, as the `kubernetes.io/basic-auth` Secret CNPG reads |
| Landing `Cluster`: `managed.roles` gains `mon_user`, `bootstrap.initdb.secret: landing-mon-user` | `datalake-storage` | see section 7 |

Gates: `mlclient.enabled` in `envs/prod/orchestration/values.yaml` (the
collector, restarter, two orchestration ExternalSecrets) and in
`envs/prod/storage/values.yaml` (the database half). Switch both in one change.
`values-mlclient.yaml` in each chart is only a test and lint fixture (the
`prod+mlclient` state of `hack/tests/_render.py`): the hydrator never reads it.
Kind keeps the gate off (no grid certificate there).

What the image expects, unchanged from gen-1 (names only):

- environment: `PEM_PASSPHRASE`, `SITES`, `POSTGRES_HOST`, `POSTGRES_PORT`,
  `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB`
- a Secret volume at `/root/certs` with the files `usercert.pem` and
  `userkey.pem` (`run.sh` copies it to `/root/.globus`)
- command `/bin/bash -c "sleep 10; yes $PEM_PASSPHRASE | ./run.sh"`; the
  passphrase reaches the key loader on stdin
- database `mon_data` on `landing-rw.datalake-storage.svc:5432`, user
  `mon_user` (`<landing cluster name>-rw`, from `landingDbCluster`)

Resources are gen-1's: request 0.5 CPU / 256Mi, limit 2 CPU / 4096Mi (the JVM
sets no `-Xmx`, so the heap is a quarter of the limit).

## 2. The parallel run, and what it costs the other side

- **Same grid identity.** The new collector authenticates to JAliEn with the
  same certificate as gen-1's. Both sessions are valid at once, but every query
  gen-1 makes is now made twice: **JAliEn API load doubles** for as long as both
  run. Tell the people who run the ALICE central services before switching it
  on, and plan to stop gen-1's collector when gen-1 retires.
- **Separate database.** Gen-1 keeps writing its own PostgreSQL. The new landing
  database starts empty and fills from the moment the collector starts; the
  history is a migration question (Plan 4), not this runbook's.
- **No overlap inside the new cluster.** `strategy: Recreate` and the daily
  restart both replace one pod with one pod; there is never a second collector
  on the new database.
- **Network.** `datalake-orchestration` has no NetworkPolicy of any kind
  (checked 2026-12-22: no `NetworkPolicy`, `CiliumNetworkPolicy` or
  `CiliumClusterwideNetworkPolicy` object in the cluster), so nothing in the
  cluster blocks egress to MonALISA (Jini lookup, dynamic ports) or to JAliEn
  (`alice-jcentral.cern.ch`, `aliendb10.cern.ch`). Whether the nodes' own network
  path reaches CERN has **not** been tested; the first start is that test
  (section 5).

## 3. Provision the two remote secrets (owner)

Both live in the `eso-secret-source-datalake` namespace, which the `datalake`
ClusterSecretStore reads. Nothing here is ever committed, and no value appears in
a command line except the generated database password.

**`mlclient-grid`** - the renewed grid certificate and key, and the key
passphrase, under gen-1's key names. The files are the PEM certificate and the
PEM private key (not the `.p12`); the passphrase file holds the passphrase and
nothing else (create it with `printf '%s' ... > pem-passphrase`, no trailing
newline):

```bash
kubectl -n eso-secret-source-datalake create secret generic mlclient-grid \
  --from-file=usercert.pem=<PATH-TO-RENEWED-usercert.pem> \
  --from-file=userkey.pem=<PATH-TO-userkey.pem> \
  --from-file=pem-passphrase=<PATH-TO-FILE-WITH-THE-PASSPHRASE>
```

**`landing-mon-user`** - the database owner's credentials. A fresh random
password, hex only: the collector passes it through `envsubst` into a Java
`.properties` file, where `\`, `#`, `!`, `=`, `:` or spaces would corrupt it.

```bash
kubectl -n eso-secret-source-datalake create secret generic landing-mon-user \
  --from-literal=username=mon_user \
  --from-literal=password="$(openssl rand -hex 24)"
```

`username` documents the identity; the charts take the role name from values and
read only `password`. If either secret changes later, replace it the same way
(`kubectl ... delete secret`, then `create`); ESO refreshes hourly, and the
collector picks the new value up at its next daily restart (or restart it by
hand, section 8).

## 4. Check the certificate before anything else

The certificate expired; the collector will start and then fail every JAliEn
call with it. Check the file you are about to provision:

```bash
openssl x509 -in <PATH-TO-RENEWED-usercert.pem> -noout -enddate
openssl x509 -in <PATH-TO-RENEWED-usercert.pem> -noout -checkend $((30*24*3600)) \
  && echo "valid for at least 30 more days" || echo "EXPIRES WITHIN 30 DAYS (or already expired)"
```

And what the cluster actually holds (after the secrets are provisioned and
ESO has synced), without writing the certificate anywhere:

```bash
kubectl -n datalake-orchestration get secret mlclient-grid \
  -o jsonpath='{.data.usercert\.pem}' | base64 -d | openssl x509 -noout -enddate
```

Put the `notAfter` date in the calendar: when it passes, the collector keeps
running and writes nothing new. Renewal is the provisioning step in section 3
again, then a restart (section 8).

## 5. Switch it on

1. Provision both remote secrets (section 3). The order does not matter for
   safety: until `landing-mon-user` exists CNPG reports the role under
   `status.managedRolesStatus.cannotReconcile` and leaves it alone; the Cluster
   stays healthy.
2. In one commit, set `mlclient.enabled: true` in
   `envs/prod/storage/values.yaml` **and** `envs/prod/orchestration/values.yaml`.
   `make lint` must pass. Merge to `main`; the platform's hub hydrates it as for
   any other change.
3. Watch it come up:

```bash
kubectl -n datalake-storage get externalsecret landing-mon-user      # SecretSynced
kubectl -n datalake-orchestration get externalsecret                 # mlclient-grid, landing-mon-user: SecretSynced
kubectl -n datalake-storage get cluster landing \
  -o jsonpath='{.status.managedRolesStatus}{"\n"}'                   # mon_user under "reconciled", no cannotReconcile
kubectl -n datalake-orchestration get pods -l app=mlclient
kubectl -n datalake-orchestration logs deploy/mlclient --tail=50
```

A healthy start logs the MonALISA discovery and subscription, then JAliEn
fetches. `ExternalSecret ... SecretSyncedError` means the remote secret or one of
its keys is missing; `CreateContainerConfigError` on the pod means the same one
step later.

## 6. Verify it is writing

Row counts in `landing`, read on the primary (the tables appear on the
collector's first successful connection):

```bash
PRIMARY=$(kubectl -n datalake-storage get cluster landing -o jsonpath='{.status.currentPrimary}')
kubectl -n datalake-storage exec "$PRIMARY" -c postgres -- psql -d mon_data -c "
  SELECT 'mon_jobs_data_v3' AS t, count(*) FROM mon_jobs_data_v3
  UNION ALL SELECT 'mon_jdls', count(*) FROM mon_jdls
  UNION ALL SELECT 'job_info', count(*) FROM job_info
  UNION ALL SELECT 'trace', count(*) FROM trace;"
kubectl -n datalake-storage exec "$PRIMARY" -c postgres -- psql -d mon_data -c \
  "SELECT * FROM mon_jobs_data_v3 ORDER BY timestamp DESC LIMIT 3;"
```

Run the count twice a few minutes apart: it must grow, and the newest
`timestamp` must be recent. `mon_jobs_data_v3` grows first (MonALISA pushes);
`mon_jdls`, `job_info` and `trace` follow as the JAliEn fetchers catch up. All
four at zero after ten minutes with the pod `Running` means the collector is up
and failing: read the logs (certificate expiry, passphrase, DNS or egress to
CERN, authentication to the database).

Trino's `landing` catalog (`landing_ro`) and the ingest CronWorkflows read these
same tables, so a growing count is also what unblocks them.

## 7. What changes in the database layer (read before switching on)

**`mon_user` is the database owner CNPG creates at bootstrap**, with a random
password in the Secret `landing-app`. Switching on puts that role under
`spec.managed.roles` with its password from `landing-mon-user`. Checked against
CloudNativePG 1.30 (docs and source, `release-1.30`, operator 1.30.0 on the
cluster):

- the role is accepted (the webhook rejects only `postgres`,
  `streaming_replica`, `cnpg_*`, `pg_*`; live status lists `mon_user` as
  `not-managed` today; CNPG's own sample manages `app`);
- the reconciler compares login, superuser, createdb, createrole, inherit,
  replication, bypassrls, connection limit and valid-until to the spec, with the
  `CREATE ROLE` default for anything omitted. Bootstrap created the owner with
  `CREATE ROLE ... LOGIN`, so the spec states `login: true` (omitted it would be
  `false` and CNPG would make the owner `NOLOGIN`), the CRD defaults
  `inherit: true` and `connectionLimit: -1` (written out so the Cluster does not
  show OutOfSync), and nothing else;
- ownership never moves: the reconciler issues `ALTER ROLE` and `COMMENT ON
  ROLE` only. `mon_data` and its tables stay owned by `mon_user`.

**Two things inside CNPG write the owner's password**, and the cluster's own
bootstrap secret is the second one: the instance manager re-applies the
application secret (default `landing-app`) to the owner whenever its in-memory
cache is empty, which is after every instance-manager start and every failover.
With the managed role alone, each restart would briefly put the old random
password back until the role synchronizer next ran. So the landing Cluster also
sets `bootstrap.initdb.secret: landing-mon-user`: CNPG's `GetApplicationSecretName()`
honours it after bootstrap (it has no bootstrap-phase check, and neither the
webhook nor the CRD makes `bootstrap` immutable), and both writers then apply
one password. This has been verified in the CNPG source and the CRD; it has
**not** been exercised on a live cluster. If it misbehaves, removing the
`secret:` lines in `templates/landing-db.yaml` leaves the managed role working
with the restart window described above.

Consequences to know:

- **`landing-app` goes stale for `mon_user`.** The operator stops generating it;
  an existing one stays, with the old password, matching nothing. Anything that
  builds a connection string from `landing-app` (the `PG_URL` recipe in
  `ingestion-pipeline.md` §2 and `bootstrap-cyfronet.md` §3a) must use the
  password of `landing-mon-user` instead. The ingest pipeline is off (no S3), so
  nothing breaks today.
- The managed role also pins `mon_user`'s attributes: a manual `ALTER ROLE
  mon_user NOLOGIN` is reverted.
- Anything that connects as `mon_user` with the old password stops working at the
  moment the password changes (first sync after switch-on). Nothing in this repo
  does outside kind, where the gate is off.
- Docker Hub serves the collector image (a few hundred MB) to anonymous clients; a
  rate-limited pull shows as `ImagePullBackOff`. The pin is by digest, so
  `IfNotPresent` keeps later restarts off the registry.
- The JDBC driver in the image is PostgreSQL 42.4.0: SCRAM-SHA-256 (CNPG's
  default) is supported.
- The landing cluster allows 60 connections; the collector holds a small pool.
  Do not scale the Deployment past one replica.

## 8. Operating it

```bash
kubectl -n datalake-orchestration rollout restart deployment/mlclient   # restart now (new cert, new password)
kubectl -n datalake-orchestration create job --from=cronjob/mlclient-restarter restart-now   # same, via the CronJob's RBAC
kubectl -n datalake-orchestration logs deploy/mlclient -f
```

**Switch off:** set both `mlclient.enabled` back to `false` and merge. The
collector, restarter and both orchestration ExternalSecrets are pruned (the
Secrets go with them: `deletionPolicy: Delete`), and so is the storage-side
`landing-mon-user` ExternalSecret. In the storage chart the managed `mon_user`
entry and `bootstrap.initdb.secret` disappear, so CNPG's application secret is
`landing-app` again and the instance manager re-applies **that** secret's
password to `mon_user`: the role returns to its original random password
shortly after. Anything still using `landing-mon-user`'s password stops
working at that point. The tables the collector created stay.
