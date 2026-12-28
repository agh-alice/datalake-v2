#!/usr/bin/env python3
"""What fills up first, and when? (docs/capacity/README.md)

    hack/capacity.py                                  today's load
    hack/capacity.py --today 5                        five times what V2 collects today
    hack/capacity.py --v1x 5                          five times what V1 collected
    hack/capacity.py --v1x 5 --all-details            ... with the job details fetcher on: details for every job
    hack/capacity.py --add-field mon_jdls=400         400 more bytes in every job description
    hack/capacity.py --add-table cpu_samples=50,120   a new table: 50 rows a second of 120 bytes
    hack/capacity.py --add-table x=50,120,300         ... of which rows are updated 300 times a second
    hack/capacity.py --no-ingest                      nothing is moved to the lake or deleted
    hack/capacity.py measure                          today's real numbers, for model.yaml
    hack/capacity.py table                            the forecast table of docs/capacity/README.md

The options can be combined and repeated. Bytes are what a row takes in PostgreSQL,
its index entries included; a new field takes roughly the length of its text.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
DAY, GB = 86400, 1e9


def gb(size: str) -> float:
    """'100Gi' or '20GB' (PostgreSQL's GB are 1024-based too) in units of 1e9 bytes."""
    number, unit = re.fullmatch(r"([\d.]+)\s*([A-Za-z]+)", size).groups()
    return float(number) * {"M": 2**20, "G": 2**30, "T": 2**40}[unit[0].upper()] / GB


def limits() -> dict:
    """The limits as they are in the charts."""
    values = lambda tier: yaml.safe_load((ROOT / f"envs/prod/{tier}/values.yaml").read_text())  # noqa: E731
    storage, orchestration = values("storage"), values("orchestration")
    landing, backups = storage["landingDb"], storage["backups"]
    return {
        "disk": gb(landing["storageSize"]) * 0.98,  # the file system's own share
        "wal": gb(landing["parameters"]["max_slot_wal_keep_size"]) + gb(landing["parameters"]["max_wal_size"]),
        "max_wal": gb(landing["parameters"]["max_wal_size"]),
        "slot": gb(landing["parameters"]["max_slot_wal_keep_size"]),
        "connections": int(landing["maxConnections"]),
        "retention_days": int(orchestration["ingest"]["retentionDays"]),
        "backup_days": int(backups["landing"]["retention"].rstrip("d")),
        "stop_below": backups["landing"]["stopBelowGB"],
        "nightly_hours": orchestration["ingest"]["activeDeadlineSeconds"]["nightly"] / 3600,
    }


def load(model: dict, args) -> dict:
    """Rates and bytes of one scenario."""
    column, times = ("v1", args.v1x) if args.v1x else ("now", args.today or 1.0)
    tables = {n: [t[column] * times, float(t["bytes"])] for n, t in model["tables"].items()}
    events = model["events_per_s"][column] * times
    if args.all_details:
        for name in ("mon_jdls", "trace", "trace_usage"):
            tables[name][0] = tables["job_info"][0]
    for name, extra in args.add_field:
        if name not in tables:
            sys.exit(f"--add-field: no table {name}; there are {', '.join(tables)}")
        tables[name][1] += extra
    for name, rows, size, updates in args.add_table:
        tables[name] = [rows, size]
        events += updates
    dropped = {n: (t[column] * times, float(t["bytes"]), t["days"]) for n, t in model["dropped_tables"].items()}
    every = {**model["tables"], **model["dropped_tables"]}
    in_lake = {n: t["lake_bytes"] for n, t in every.items() if "lake_bytes" in t}
    return {"tables": tables, "in_lake": in_lake, "dropped": dropped, "events": events, "monalisa": model["monalisa_gb"][column] * times, "fetcher": args.all_details}


def forecast(model: dict, limit: dict, scenario: dict, ingest: bool) -> dict:
    """All results in GB, GB a day, days. Kept apart from the printing for the tests."""
    new = sum(rows * size for rows, size in scenario["tables"].values())  # bytes a second
    per_day = new * DAY / GB
    dropped = scenario.get("dropped", {}).values()  # they drop their old days themselves
    logged = new + sum(rows * size for rows, size, _ in dropped)
    wal = (scenario["events"] * model["wal_bytes_per_event"] + logged * model["wal_bytes_per_new_byte"]) * DAY / GB
    constant = scenario["monalisa"] + sum(rows * size * days for rows, size, days in dropped) * DAY / GB
    room = limit["disk"] - limit["wal"] - constant
    kept = per_day * limit["retention_days"] * model["table_bloat"]
    size = constant + kept
    # Deleted backup files stay as old versions for another week (bucket rule).
    days = limit["backup_days"] + 7
    backups = (wal + size) * model["gzip_ratio"] * days
    in_lake = scenario.get("in_lake", {})
    lake = sum(rows * in_lake.get(name, size * model["lake_bytes_per_db_byte"]) for name, (rows, size) in scenario["tables"].items())
    # A table that drops its old days in landing can keep them all in the lake.
    lake += sum(rows * in_lake[name] for name, (rows, _, _) in scenario.get("dropped", {}).items() if name in in_lake)
    lake *= DAY / GB * model["lake_overhead"]
    # mon_jdls is what the collector manages today, not what there is.
    needed = lambda rate: max(1, -(-rate // model["collector"]["details_per_s"]))  # noqa: E731
    collectors = needed(scenario["tables"]["mon_jdls"][0])
    fetcher, peak = scenario.get("fetcher", False), model["peak_over_average"]
    if fetcher:  # the collectors only record events then
        collectors = max(1, -(-scenario["events"] * peak // model["collector"]["events_per_s"]))
    jalien = (scenario["tables"]["job_info"][0] * model["fetcher"]["requests_per_job"] if fetcher
              else collectors * model["collector"]["jalien_requests_per_s"])
    loading = (scenario["tables"]["mon_jdls"][0] * model["nightly_s_per_1000_jdls"]
               + sum(rows for name, (rows, _) in scenario["tables"].items() if name != "mon_jdls") * model["nightly_s_per_1000_rows"])
    retention = scenario["tables"]["job_info"][0] * model["retention_s_per_1000_jobs"]
    return {
        "per_day": per_day,
        "wal": wal,
        "tables": kept,
        "room": room,
        "days_without_ingest": room / per_day,
        "days_after_ingest_fails": max(0.0, (room - kept) / per_day),
        "backups": backups,
        "backup_objects": (wal * GB / 2**24) * days,
        "files_per_day": wal * GB / 2**24,
        "archiver": wal * GB / DAY / 1e6 / model["archiver_mb_per_s"],
        "cpus": scenario["events"] * peak * model["database_cpu_ms_per_event"] / 1000,
        "nightly_hours": (loading + retention) * DAY / 1000 / 3600,
        # The first one after a failover reads the last three days again (pipeline.py, CATCH_UP_DAYS).
        "nightly_after_failover_hours": (3 * loading + retention) * DAY / 1000 / 3600,
        "hours_until_a_replica_is_lost": limit["slot"] / wal * 24,
        "xids": scenario["events"] * model["xids_per_event"] * DAY,
        "lake_per_year": lake * 365,
        "years_of_s3": max(0.0, (model["limits"]["s3_gb"] - backups) / (lake * 365)),
        "days_after_s3_refuses_backups": max(0.0, limit["disk"] - limit["max_wal"] - size) / wal,
        # wal-guard gives the backups up before that, and what is free then has to last one checkpoint.
        "hours_until_backups_are_given_up": max(0.0, limit["disk"] - limit["max_wal"] - size - limit["stop_below"]) / wal * 24,
        "hours_left_then": limit["stop_below"] / wal * 24,
        "collectors": collectors,
        "collectors_for_all": needed(scenario["tables"]["job_info"][0]),
        "connections": collectors * model["collector"]["connections"] + 30 + fetcher * model["fetcher"]["connections"],  # Trino 20, ingest and system 10
        "jalien": jalien,
        "jalien_peak": jalien * (peak if fetcher else 1),
        "fetcher": fetcher,
        "ingest": ingest,
    }


def report(f: dict, model: dict, limit: dict) -> list[tuple[str, str, str, str]]:
    """(state, what, figures, what to do) per resource."""
    state = lambda use, warn=0.7: "FULL" if use > 1 else "tight" if use > warn else "ok"  # noqa: E731
    rows = []
    if f["ingest"]:
        rows.append((state(f["tables"] / f["room"]), "landing database, disk",
                     f"{f['tables']:.0f} of {f['room']:.0f} GB for {limit['retention_days']} days of rows",
                     "fewer retentionDays first; then a larger volume, which means a new cluster (the class cannot grow)"))
        left = f["days_after_ingest_fails"]
        rows.append(("FULL" if left < 3 else "tight" if left < 14 else "ok", "... if the nightly ingest stops",
                     f"full {left:.0f} days later", "that is how long a broken ingest may stay unnoticed"))
    else:
        left = f["days_without_ingest"]
        rows.append(("FULL" if left < 14 else "tight" if left < 60 else "ok", "landing database, disk",
                     f"+{f['per_day']:.1f} GB a day, full in {left:.0f} days", "switch on ingest and retention before that"))
    left = f["hours_until_backups_are_given_up"]
    rows.append(("FULL" if left < 4 else "tight" if left < 24 else "ok", "... if S3 refuses the backups", f"given up {left:.0f} hours later",
                 f"wal-guard does it below {limit['stop_below']} GB free, or the disk would be full after {f['days_after_s3_refuses_backups']:.1f} days; repair S3 before that"))
    peak = f["connections"] / limit["connections"]
    rows.append((state(peak, 0.8), "landing database, connections", f"{f['connections']:.0f} of {limit['connections']}",
                 "raise maxConnections together with the memory limit (hack/tests/test_postgres_sizing.py)"))
    rows.append((state(f["cpus"] / model["limits"]["database_cpus"], 0.6), "landing database, CPUs in peaks", f"{f['cpus']:.1f} of {model['limits']['database_cpus']}",
                 "several rows in one statement, or larger database nodes"))
    rows.append((state(f["nightly_hours"] / limit["nightly_hours"], 0.5), "nightly, loading and retention",
                 f"{f['nightly_hours']:.1f} of {limit['nightly_hours']:.0f} hours", "parse in several processes"))
    rows.append((state(f["nightly_after_failover_hours"] / limit["nightly_hours"], 0.9), "... the first one after a failover",
                 f"{f['nightly_after_failover_hours']:.1f} of {limit['nightly_hours']:.0f} hours", "activeDeadlineSeconds.nightly, up to 10 hours: maintenance starts at 12:00 on Sundays"))
    left = f["hours_until_a_replica_is_lost"]
    rows.append(("tight" if left < 6 else "ok", "a replica that is away", f"has to be copied anew, or catch up from S3, after {left:.0f} hours",
                 "max_slot_wal_keep_size, if the disk has room"))
    rows.append(("ok" if f["xids"] < 1e9 else "tight", "landing database, transaction ids",
                 f"{f['xids'] / 1e6:.0f} million a day: every table frozen again every {200e6 / f['xids'] * 24:.0f} hours",
                 "several rows in one statement"))
    fit = model["limits"]["collectors_that_fit"]
    if f["fetcher"]:
        most = model["fetcher"]["max_requests_per_s"]
        rows.append((state(f["collectors"] / fit, 1.0), "collectors, recording the events", f"{f['collectors']:.0f}, {fit} fit",
                     "split the sites, or add a worker node (memory runs out first: 20 GiB requested each)"))
        # In peaks jobs wait; an average close to the ceiling leaves no room to catch up.
        waiting = "FULL" if f["jalien"] > 0.9 * most else "tight" if f["jalien_peak"] > most else "ok"
        rows.append((waiting, "questions to CERN", f"{f['jalien']:.0f} of {most} a second, {f['jalien_peak']:.0f} in peaks",
                     "raise the ceiling in the program and in values.schema.json, in steps, and tell CERN"))
    else:
        rows.append((state(f["collectors"] / fit, 1.0), "collectors, as many details as today", f"{f['collectors']:.0f}, {fit} fit; {f['jalien']:.0f} requests/s to CERN",
                     "switch the job details fetcher on (--all-details; docs/runbooks/job-details-fetcher.md)"))
        rows.append((state(f["collectors_for_all"] / fit, 1.0), "collectors, details of every job", f"{f['collectors_for_all']:.0f}, {fit} fit",
                     "the same"))
    rows.append((state(f["archiver"]), "S3, archiving the change log", f"{100 * f['archiver']:.0f}% of what one instance can archive", "wal.maxParallel in the ObjectStore"))
    deleting = f["files_per_day"] / model["s3_deletes_per_s"] / 3600
    rows.append((state(deleting / 24), "S3, files in the backup bucket", f"{f['backup_objects']:,.0f}; listing them takes {f['backup_objects'] * model['s3_list_ms_per_file'] / 1000:.0f} s, deleting a day's {deleting:.1f} hours",
                 "larger change-log files (walSegmentSize, new cluster only)"))
    rows.append((state(f["backups"] / model["limits"]["s3_gb"]), "S3, database backups", f"{f['backups']:.0f} GB, constant",
                 "shorter backup retention for landing"))
    years = f["years_of_s3"]
    rows.append(("FULL" if years < 0.5 else "tight" if years < 1.5 else "ok", "S3, the lake",
                 f"+{f['lake_per_year']:.0f} GB a year, room for {years:.1f} years", "ask for more space in time"))
    return rows


def show(args) -> None:
    model = yaml.safe_load((ROOT / "docs/capacity/model.yaml").read_text())
    limit = limits()
    scenario = load(model, args)
    f = forecast(model, limit, scenario, not args.no_ingest)
    print(f"Measured {model['measured']}.\n")
    for name, (rows, size) in scenario["tables"].items():
        print(f"  {name:<14}{rows:>8.1f} rows/s x {size:>6.0f} bytes = {rows * size * DAY / GB:6.2f} GB/day")
    for name, (rows, size, days) in scenario["dropped"].items():
        print(f"  {name}: {rows:.0f} rows/s x {size:.0f} bytes, {days} days kept = {rows * size * DAY * days / GB:.1f} GB, constant")
    print(f"  {'change log':<14}{scenario['events']:>8.0f} events/s{'':<16}= {f['wal']:6.1f} GB/day\n")
    rows = report(f, model, limit)
    for state, what, figures, todo in rows:
        print(f"  {state:<6}{what:<39}{figures}")
        if state != "ok":
            print(f"        -> {todo}")
    print("\nNot modelled: the ingest's and Trino's memory (the ingest's follows the width of a lake partition and what arrives during the night), the catalog database.")


def forecast_table() -> list[str]:
    """The rows of the README's forecast: today, 3x and 5x V1, 5x today, with details for every job."""
    model, limit = yaml.safe_load((ROOT / "docs/capacity/model.yaml").read_text()), limits()
    base = {"v1x": None, "today": None, "add_field": [], "add_table": [], "all_details": True}
    columns = [forecast(model, limit, load(model, argparse.Namespace(**base | extra)), True)
               for extra in ({}, {"v1x": 3}, {"v1x": 5}, {"today": 5})]
    rows = {
        f"`landing`, disk for {limit['retention_days']} days of rows": lambda f: f"{f['tables']:.0f} of {f['room']:.0f} GB",
        "full, after the nightly ingest stops": lambda f: f"{f['days_after_ingest_fails']:.0f} days",
        "S3 refuses the backups: `wal-guard` gives them up after": lambda f: f"{f['hours_until_backups_are_given_up']:.0f} hours",
        f"... the {limit['stop_below']} GB that are free then would last": lambda f: f"{f['hours_left_then']:.0f} hours",
        "... full without `wal-guard`, after": lambda f: f"{f['days_after_s3_refuses_backups']:.1f} days",
        f"`landing`, connections in peaks, of {limit['connections']}": lambda f: f"{f['connections']:.0f}",
        f"`landing`, processors in peaks, of {model['limits']['database_cpus']}": lambda f: f"{f['cpus']:.1f}",
        "change log a day": lambda f: f"{f['wal']:.0f} GB",
        "collectors": lambda f: f"{f['collectors']:.0f}",
        f"questions to CERN a second (peaks), of {model['fetcher']['max_requests_per_s']}": lambda f: f"{f['jalien']:.0f} ({f['jalien_peak']:.0f})",
        f"nightly with retention, of {limit['nightly_hours']:.0f} hours (the first after a failover)": lambda f: f"{f['nightly_hours']:.1f} ({f['nightly_after_failover_hours']:.1f})",
        "a replica that is away is lost after": lambda f: f"{f['hours_until_a_replica_is_lost']:.0f} hours",
        "S3, files in the backup bucket": lambda f: f"{round(f['backup_objects'], -3):,.0f}",
        f"S3, database backups, of {model['limits']['s3_gb'] / 1000:.0f} TB for everything": lambda f: f"{f['backups'] / 1000:.1f} TB",
        "S3, the lake, per year": lambda f: f"{f['lake_per_year'] / 1000:.1f} TB",
    }
    return [f"| {name} | " + " | ".join(show(f) for f in columns) + " |" for name, show in rows.items()]


PROM = "/api/v1/namespaces/monitoring/services/monitoring-kube-prometheus-prometheus:9090/proxy/api/v1/query?query="


def measure() -> None:
    """Read-only, with the current kubectl context."""
    def run(*command: str) -> str:
        return subprocess.run(["kubectl", *command], check=True, capture_output=True, text=True, timeout=60).stdout

    def prom(query: str) -> list:
        from urllib.parse import quote
        return json.loads(run("get", "--raw", PROM + quote(query)))["data"]["result"]

    primary = run("-n", "datalake-storage", "get", "cluster", "landing", "-o", "jsonpath={.status.currentPrimary}")
    sql = ("select relname, pg_total_relation_size(relid) / greatest(n_live_tup, 1), pg_size_pretty(pg_total_relation_size(relid)) "
           "from pg_stat_user_tables where n_live_tup > 1000 order by pg_total_relation_size(relid) desc")
    print("table | bytes per row | size")
    print(run("-n", "datalake-storage", "exec", primary, "-c", "postgres", "--", "psql", "-U", "postgres", "-d", "mon_data", "-Atc", sql))
    span = "1d"
    print("Rates are averages over the last day: too low if the collector has run for less.")
    for kind in ("ins", "upd"):
        for x in prom(f"sum by (relname) (rate(cnpg_landing_tables_n_tup_{kind}[{span}])) > 0.05"):
            print(f"{x['metric']['relname']}: {float(x['value'][1]):.1f} rows/s {'new' if kind == 'ins' else 'updated'} (last {span})")
    for x in prom('kubelet_volume_stats_used_bytes{namespace=~"datalake-.*"} / kubelet_volume_stats_capacity_bytes'):
        print(f"disk {x['metric']['persistentvolumeclaim']}: {100 * float(x['value'][1]):.0f}% used")


def field(text: str) -> tuple[str, float]:
    name, size = text.split("=")
    return name, float(size)


def table(text: str) -> tuple[str, float, float, float]:
    name, numbers = text.split("=")
    rows, size, *updates = (float(n) for n in numbers.split(","))
    return name, rows, size, rows + (updates[0] if updates else 0.0)


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("command", nargs="?", choices=["measure", "table"])
    p.add_argument("--today", type=float, metavar="N", help="N times today's load")
    p.add_argument("--v1x", type=float, metavar="N", help="N times V1 instead of today's load")
    p.add_argument("--all-details", action="store_true", help="a job description and a trace for every new job")
    p.add_argument("--add-field", type=field, action="append", default=[], metavar="TABLE=BYTES")
    p.add_argument("--add-table", type=table, action="append", default=[], metavar="NAME=ROWS/S,BYTES[,UPDATES/S]")
    p.add_argument("--no-ingest", action="store_true")
    args = p.parse_args(argv)
    if args.command == "table":
        print("\n".join(forecast_table()))
    else:
        measure() if args.command else show(args)


if __name__ == "__main__":
    main()
