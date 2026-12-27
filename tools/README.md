# tools/

Standalone, consumer-facing scripts. Nothing here is part of the
`alice-ingest` package or its container image -- these are meant to be
copied out and run on a laptop, a PLGrid Athena SLURM node, or any machine
outside the cluster, with the smallest possible dependency footprint.

## `extract_training_data.py`

Bulk-extracts ALICE datalake tables (by default those with one row a job:
`job_info`, `trace`, `mon_jdls_parsed`, `trace_usage`; `--tables all` for every one,
`--from-day`/`--to-day`/`--job-ids` for some jobs only) to Parquet, using DuckDB's Iceberg
REST-catalog reader against Lakekeeper. Replaces the ML consumer's
`alice_data_downloader.py` (Arrow Flight through Dremio, `job_id`
percentile sharding, bisection retries, hardcoded admin credentials -- see
the redesign repo's `research/2026-07-12_ml-consumer-data-contract.md`).

**Only dependency: `duckdb`.** No pandas, no pyarrow, no Trino client.

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install duckdb==2.0.1   # on a CPU without AVX2: duckdb==1.5.6, see below
read -rs ALICE_CATALOG_TOKEN && export ALICE_CATALOG_TOKEN
python extract_training_data.py \
  --output-dir ./training-data \
  --catalog-uri http://<lakekeeper-host>:8181/catalog \
  --warehouse default
```

No key or token on the command line: the token comes from `ALICE_CATALOG_TOKEN`, and an S3 key (with `--s3-endpoint`) from
`--s3-key-file`, an AWS credentials file that only you can read, or from `AWS_ACCESS_KEY_ID` and
`AWS_SECRET_ACCESS_KEY`. **Our S3 key is not given to students or anybody else.**

DuckDB 2.0.1 ends with `Illegal instruction` on a CPU without AVX2, our own
`workers-*` nodes among them; in a pod choose `nodeSelector: {cpu: x86-64-v3}`. 1.5.6
starts there. Both 1.5.4 and 2.0.1 gave the same three files, row by row, from
953,190 jobs (2026-12-23, Lakekeeper 0.15.3).

Full quickstart (including the port-forward commands for a kind dev
cluster, the S3-endpoint override flags and why they're needed there, the
Athena/SLURM `sbatch` mapping, and the manifest's provenance fields):
see `docs/runbooks/ml-extraction.md`.

Unit tests (arg parsing/validation, S3-endpoint-string parsing, SQL-literal
escaping, manifest assembly, and, with duckdb installed, what is taken from which
table, on tables in memory; no cluster needed):

```bash
python3 -m unittest discover -s tools/tests
```
