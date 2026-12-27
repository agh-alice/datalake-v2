# THE DATA LAKE ITSELF

The Iceberg tables of the ALICE data lake "V2": Parquet files and Iceberg metadata. **This is the data. Do not delete,
move or rename anything by hand:** a table is the files AND the catalog (Lakekeeper's PostgreSQL database, backed up on
its own); one without the other is worthless.

| Prefix | What |
|---|---|
| `warehouse/alice/` | the tables `job_info`, `trace`, `mon_jdls_parsed` (jobs of the ALICE Grid at CERN) and the ingest's own bookkeeping |
| `warehouse/<anything else>/` | tables made by tests and checks |

- **Written by:** the nightly ingest (02:00 UTC) and the weekly maintenance (Sunday), both in the Kubernetes cluster
  `alice-k8s-datalake`, namespace `datalake-orchestration`.
- **Read by:** Trino, through the catalog.
- **Something was deleted or written over:** it can be brought back for 14 days, `hack/lake-restore.sh` in
  https://github.com/agh-alice/datalake-v2, runbook `docs/runbooks/lake-versioning.md`.
- **If the catalog is lost:** `hack/recover_database.py` there, runbook `docs/runbooks/bootstrap-cyfronet.md`, chapter 8.
- The bucket was made with object lock, which can only be done when a bucket is made. As long as it has no default
  retention, nothing in it is locked.

---
Owner: the ALICE data lake group at AGH (GitHub organisation `agh-alice`). Storage: Cyfronet S3, PLGrid grant
`plggalice_ai`. **The grant ends on 2027-05-27 (as of 2026-12); storage is deleted 30 days after a grant ends.** Prolong
it or copy the data first. Made by `hack/lake-versioning.sh create`.
