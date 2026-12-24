# Runbook: the MLClient collector (generation 1, ported)

The MLClient is the Java collector that fills the landing tables: it subscribes
to MonALISA (Jini) for **every** ALICE site, fetches job details from JAliEn, and
writes `mon_jdls`, `job_info` and `trace` into PostgreSQL (it creates them itself
with `CREATE TABLE IF NOT EXISTS`; the running image does not create
`mon_jobs_data_v3`, and nothing in this repo reads it). Generation 1 has run
it on its own cluster for years. This repo carries the **same collector, same
image build, same behaviour** inside the datalake-v2 cluster, so the new
infrastructure runs in parallel with gen-1 and its own landing database fills
from the same sources (owner decision: "deploy our own ML client, the one that
is in Gen 1, as it is").

It is **on** in production since 2026-12-22 (owner's decision), and off on kind.
To stop it, set `mlclient.enabled: false` in `envs/prod/orchestration/values.yaml`
only: turning the storage half off as well would hand the database role back to
its bootstrap password.
The grid certificate is the one gen-1 runs with now (renewed: the owner reports
CERN CA 2, valid until 17 January 2028; check it, section 4). Everything below is
how it was turned on, how to know it works, and how the owner is warned a month
before that certificate lapses. `LandingWritesStalled` fires when it stops writing, `LandingFetchesStalled` when
only the job details (JDLs, traces) stop. After changing a source secret
(certificate or password), wait for both ExternalSecrets to refresh (1h), then
restart the collector: it reads them only at start.

The collector's three loops that fetch job details can be switched off (`mlclient.detailLoops`) once
another program does that work: `job-details-fetcher.md`.

## 1. What is in Git

| Object | Where | Notes |
|---|---|---|
| Deployment `mlclient` | `datalake-orchestration` | 1 replica, strategy `Recreate`, image `groundnuty/mlclient@sha256:6a254de3...` (the `66ff27d` build, pushed 2025-10-29, linux/amd64; gen-1's chart template names `0.1.6`, which is not what ran) |
| CronJob `mlclient-restarter` + ServiceAccount, Role, RoleBinding | `datalake-orchestration` | daily at midnight, `kubectl rollout restart deployment/mlclient`; the Role is `get`+`patch` on that one Deployment by name |
| ExternalSecret `mlclient-grid` | `datalake-orchestration` | certificate, key, passphrase, from the remote key `mlclient-grid` |
| ExternalSecret `landing-mon-user` | `datalake-orchestration` | the database password, from the remote key `landing-mon-user` |
| ExternalSecret `landing-mon-user` | `datalake-storage` | the same remote key, as the `kubernetes.io/basic-auth` Secret CNPG reads |
| Landing `Cluster`: `managed.roles` gains `mon_user`, `bootstrap.initdb.secret: landing-mon-user` | `datalake-storage` | see section 7 |
| Deployment, ConfigMap, ServiceAccount, Service `mlclient-cert-exporter`; ServiceMonitor and PrometheusRule (both `release: monitoring`) | `datalake-orchestration` | the certificate expiry watch, section 4; the exporter has no Kubernetes API access |

Gates: `mlclient.enabled` in `envs/prod/orchestration/values.yaml` (the
collector, restarter, expiry watch, two orchestration ExternalSecrets) and in
`envs/prod/storage/values.yaml` (the database half). Switch both in one change.
`values-mlclient.yaml` in each chart is only a test and lint fixture (the
`prod+mlclient` state of `hack/tests/_render.py`): the hydrator never reads it.
Kind keeps the gate off explicitly (no grid certificate there, and nothing
provisions the remote secrets).

What the image expects, unchanged from gen-1 (names only):

- environment: `PEM_PASSPHRASE`, `SITES`, `APMON_CONFIG`, `POSTGRES_HOST`,
  `POSTGRES_PORT`, `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB`
- a Secret volume at `/root/certs` with the files `usercert.pem` and
  `userkey.pem` (the command copies them to `/root/.globus`)
- the live Deployment's own command line, verbatim; it bypasses the image's
  `run.sh`, and the passphrase reaches the key loader on stdin
- database `mon_data` on `landing-rw.datalake-storage.svc:5432`, user
  `mon_user` (`<landing cluster name>-rw`, from `landingDbCluster`)

**The reference is the Deployment running on gen-1, not its Helm chart.** The
chart in `agh-alice/MLClient_postgres` is stale (six CERN farms, 2 CPUs, 4 GiB,
`run.sh`), and that repository does not contain the source of image `66ff27d`.
Everything here was read off the live object and the image on 2026-12-22.

Measured on gen-1 (2026-12-22, 43.7 h of uptime): 8.1 CPU cores on average,
bursts throttled at 16; 10.7 GiB peak memory with a 16 GiB maximum heap. The memory
limit is gen-1's (26 GiB); the CPU limit is 14, not 16, which is all of a worker node.
The request is 4 CPU / 20 GiB: here, with the switch below, the collector stayed below
2.1 CPUs 99% of the time (two hours, 2026-12-23), and the memory holds the 16 GiB heap
and what Java needs beside it.

**One difference from gen-1:** `-XX:+DisableExplicitGC`. A thread of its database library
(`DBConnectionWrapper$CleanupThread`) forced a full garbage collection every few seconds, and
each stopped the program for 3 seconds: 42% of the time on 2026-12-23. With the switch the
memory is cleaned only when the 16 GiB heap needs it, so the pod's memory climbs to about
that and stays there. Look at it with `jstat -gc <pid> 1000 10` in the container: `FGC` must
not go up. If the memory does not level off below the limit, use
`-XX:+ExplicitGCInvokesConcurrent` instead.

What it does to the database, same measurement: ~530 upserts a second into
`job_info`, and **up to 43 connections at once** (median 10). Check
`landingDb.maxConnections` in the storage chart leaves room for ingest, Trino
and monitoring beside that.

The init container `schema` creates `mon_jdls` with an index on `job_id` and a
running number `seq` (which copy of a duplicate JDL came last) before the
collector starts. The image creates that table without one; gen-1's was
added by hand. Retention deletes by `job_id` and would otherwise scan the whole
table for every batch.

## 2. The parallel run, and what it costs the other side

- **Same grid identity.** The new collector authenticates to JAliEn with the
  same certificate as gen-1's. Both sessions are valid at once, but every query
  gen-1 makes is now made twice: **JAliEn API load doubles** for as long as both
  run. Gen-1 makes about **10 JAliEn requests a second** (JDL, status and trace,
  roughly 3 each; its own metrics, 2026-12-22), so expect about 20 in total.
  Tell the people who run the ALICE central services before switching it
  on, and plan to stop gen-1's collector when gen-1 retires.
- **Separate database.** Gen-1 keeps writing its own PostgreSQL. The new landing
  database starts empty and fills from the moment the collector starts; the
  history is a migration question (Plan 4), not this runbook's.
- **No overlap inside the new cluster.** `strategy: Recreate` and the daily
  restart both replace one pod with one pod; there is never a second collector
  on the new database.
- **Network.** Our NetworkPolicies restrict incoming connections only, so
  nothing in the cluster blocks the way out to MonALISA (Jini lookup, dynamic
  ports) or JAliEn. The endpoints gen-1's collector was connected to
  (`aliendb1.cern.ch:6001`, `pcapiserv08.cern.ch:8098`) and
  `alice-jcentral.cern.ch:8098` were reachable from this namespace on
  2026-12-22. The landing database admits this pod by its label
  `app: mlclient`.

## 3. Provision the two remote secrets (owner)

Both live in the `eso-secret-source-datalake` namespace, which the `datalake`
ClusterSecretStore reads. Nothing here is ever committed, and no value appears in
a command line except the generated database password.

**`mlclient-grid`** - the grid certificate and key, and the key passphrase,
under gen-1's own key names. The owner's decision is to use exactly the
certificate gen-1 runs with: on gen-1's cluster these are the Secret
`cern-certificate` (keys `usercert.pem`, `userkey.pem`) and the Secret
`pem-passphrase` (key `pem-passphrase`) in its `monalisa-client` namespace.
The files are the PEM certificate and the PEM private key (not the `.p12`);
the passphrase file holds the passphrase and nothing else (create it with
`printf '%s' ... > pem-passphrase`, no trailing newline). Export them to a
private directory, provision, and delete them:

```bash
kubectl -n eso-secret-source-datalake create secret generic mlclient-grid \
  --from-file=usercert.pem=<PATH-TO-usercert.pem> \
  --from-file=userkey.pem=<PATH-TO-userkey.pem> \
  --from-file=pem-passphrase=<PATH-TO-FILE-WITH-THE-PASSPHRASE>
```

**`landing-mon-user`** - the database owner's credentials. A fresh random
password, hex only: the collector passes it through `envsubst` into a Java
`.properties` file, where `\`, `#`, `!`, `=`, `:` or spaces would corrupt it.

```bash
kubectl -n eso-secret-source-datalake create secret generic landing-mon-user \
  --from-literal=username=mon_user \
  --from-literal=password="$(openssl rand -hex 32)"
```

After changing either secret, refresh all ExternalSecrets that read it (they do
it by themselves within an hour), then restart the collector: it reads them only
at start. **A failed login silences it for good**: it stops trying and logs
nothing; the same happens after a database failover. The container `watch`
checks every 10 seconds that rows still arrive, and the liveness probe restarts
the collector after a minute without any, so both heal by themselves.

## 4. Certificate expiry: the check, and the alarm

Nothing renews a CERN grid certificate automatically, so it is rotated by hand
and the cluster warns the owner **a month ahead**. Two parts.

**The check, by hand** (before provisioning, and any time):

```bash
openssl x509 -in <PATH-TO-usercert.pem> -noout -enddate
openssl x509 -in <PATH-TO-usercert.pem> -noout -checkend $((30*24*3600)) \
  && echo "valid for at least 30 more days" || echo "EXPIRES WITHIN 30 DAYS (or already expired)"
```

and what the cluster actually holds, without writing the certificate anywhere:

```bash
kubectl -n datalake-orchestration get secret mlclient-grid \
  -o jsonpath='{.data.usercert\.pem}' | base64 -d | openssl x509 -noout -enddate
```

**The alarm, automatic** (switched on with the collector). A small exporter,
`mlclient-cert-exporter` (enix/x509-certificate-exporter v4.2.7, digest-pinned),
reads `usercert.pem` through a read-only Secret volume and exports
`x509_cert_not_after`. It is given the certificate only: the volume projects
`usercert.pem`, never the key or the passphrase. It has **no Kubernetes API
access**: its ServiceAccount has no Role or RoleBinding and no token is mounted
(the kubelet does the Secret access), the root filesystem is read-only, it runs
as 65534 with every capability dropped. The PrometheusRule (`release:
monitoring`, adopted by the platform's Prometheus like the other rules) alerts:

| Alert | Severity | When |
|---|---|---|
| `GridCertificateExpiresInAMonth` | warning | less than 30 days of validity left (`mlclient.certWatch.warnDays`) |
| `GridCertificateExpiresInAWeek` | critical | less than 7 days left, or already expired (`criticalDays`) |
| `GridCertificateReadErrors` | warning | the exporter counted a read or parse error for the certificate in the last hour |
| `GridCertificateNotMonitored` | warning | no certificate series for 30 minutes (exporter down, Secret missing, file unreadable), or the source reports down |

The last two exist so that silence never means fine: a missing file produces no
series and no error at all (checked against the pinned image), so only the
absence rule sees it. While the remote secret `mlclient-grid` is not provisioned,
`GridCertificateNotMonitored` fires: provision first, then switch on. Alerts are
unit-tested with promtool (`hack/tests/alert-rules/grid-certificate.test.yaml`:
31 days quiet, 29 days warning, 6 days critical, expired, exporter absent, source
down, read errors). Where they go depends on the platform's Alertmanager routes
and the Slack webhook (still an open owner item): until then they are visible in
Prometheus and Alertmanager only.

Check it works after switch-on, and how long is left:

```bash
kubectl -n datalake-orchestration port-forward svc/mlclient-cert-exporter 9793:9793 &
curl -s localhost:9793/metrics | grep '^x509_cert_not_after'
# days left, in Prometheus:  (x509_cert_not_after{job="mlclient-cert-exporter"} - time()) / 86400
kill %1
```

**When the alert fires (rotation):** renew the certificate on the CERN CA portal
(same DN); replace the source Secret in `eso-secret-source-datalake` (delete and
create `mlclient-grid`, section 3, with the new `usercert.pem`, `userkey.pem` and
passphrase); ESO refreshes hourly (force it with `kubectl -n datalake-orchestration
annotate externalsecret mlclient-grid force-sync=$(date +%s) --overwrite`), the
kubelet updates the volumes, and the exporter follows the file swap without a
restart, so the alert clears by itself; then restart the collector (section 8) **and the job details
fetcher** (`kubectl -n datalake-orchestration rollout restart deployment/job-details-fetcher`): both read the
certificate only when they start, and nothing else restarts the fetcher. And tell whoever runs gen-1 (the same
certificate lives there).

## 5. Switch it on

1. Provision both remote secrets (section 3) **first**. On the existing,
   already bootstrapped landing cluster the order is forgiving: until
   `landing-mon-user` exists CNPG reports the role under
   `status.managedRolesStatus.cannotReconcile` and leaves it alone, and the
   Cluster stays healthy. It is not forgiving on a **fresh** bootstrap (a
   cluster re-created with the gate on): the initdb Job reads the application
   secret's `username` (`bootstrap.initdb.secret`, `optional: false`; CNPG
   `pkg/specs/jobs.go`), so it cannot start until the ESO-materialised
   `landing-mon-user` exists. Also: until `mlclient-grid` exists the expiry
   watch (`GridCertificateNotMonitored`) and the collector pod cannot start.
2. In one commit, set `mlclient.enabled: true` in
   `envs/prod/storage/values.yaml` **and** `envs/prod/orchestration/values.yaml`,
   and update `Gate.test_production_is_pinned_off` in `hack/tests/test_mlclient.py`
   (the one test that pins production off; it is meant to fail on this commit
   until you edit it). `make lint` must pass. Merge to `main`; the platform's
   hub hydrates it as for any other change.
3. Watch it come up:

```bash
kubectl -n datalake-storage get externalsecret landing-mon-user      # SecretSynced
kubectl -n datalake-orchestration get externalsecret                 # mlclient-grid, landing-mon-user: SecretSynced
kubectl -n datalake-storage get cluster landing \
  -o jsonpath='{.status.managedRolesStatus}{"\n"}'                   # mon_user under "reconciled", no cannotReconcile
kubectl -n datalake-orchestration get pods -l 'app in (mlclient,mlclient-cert-exporter)'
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
  SELECT 'mon_jdls' AS t, count(*) FROM mon_jdls
  UNION ALL SELECT 'job_info', count(*) FROM job_info
  UNION ALL SELECT 'trace', count(*) FROM trace;"
kubectl -n datalake-storage exec "$PRIMARY" -c postgres -- psql -d mon_data -c \
  "SELECT job_id, site, status, last_update FROM job_info ORDER BY last_update DESC LIMIT 3;"
```

Run the count twice a few minutes apart: it must grow, and the newest
`last_update` must be seconds old. `job_info` grows first (MonALISA pushes);
`mon_jdls` and `trace` follow as the JAliEn fetchers catch up. All
three at zero after ten minutes with the pod `Running` means the collector is up
and failing: read the logs (certificate, passphrase, DNS or egress to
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
With the managed role alone, each restart would put the old random password
back until the role synchronizer next ran (its next pass is event-driven; nothing
read in the source bounds how soon, so the window is unmeasured). So the landing Cluster also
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
  password of `landing-mon-user` instead. The remote Secret `ingest-env` holds it
  inside `PG_URL`: change both together, or the nightly cannot log in.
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
- The landing cluster allows 100 connections (`landingDb.maxConnections`), and gen-1's own scaling attempts
  with several clients overloaded PostgreSQL once (design E6). Keep the
  Deployment at one replica.

## 8. Operating it

```bash
kubectl -n datalake-orchestration rollout restart deployment/mlclient   # restart now (new cert, new password)
kubectl -n datalake-orchestration create job --from=cronjob/mlclient-restarter restart-now   # same, via the CronJob's RBAC
kubectl -n datalake-orchestration logs deploy/mlclient -f
```

**Switch off:** set both `mlclient.enabled` back to `false` and merge. The
collector, restarter, expiry watch and both orchestration ExternalSecrets are
pruned (the Secrets go with them: `creationPolicy: Owner`), and so is the
storage-side `landing-mon-user` ExternalSecret. In the storage chart the managed
`mon_user` entry and `bootstrap.initdb.secret` disappear, so CNPG's application
secret is `landing-app` again. What happens to `mon_user`'s password then depends
on the instance manager's in-memory record of which secret versions it has already
applied: after its next restart it applies `landing-app`'s password (the original
random one), but a primary that has applied that exact `landing-app` version in
this process keeps the last password it set until it restarts. Do not rely on
either: if anything still uses the password from `landing-mon-user`, rotate it
first. The tables the collector created stay.
