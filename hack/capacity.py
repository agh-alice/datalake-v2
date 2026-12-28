#!/usr/bin/env python3
"""What fills up first, and when? (docs/capacity/README.md)

    hack/capacity.py                                  the mean of the last year
    hack/capacity.py --busy                           the busiest week since 2018 plus 20%
    hack/capacity.py --v1x 5                          five times what V1 collected
    hack/capacity.py --jobs 30                        30 new jobs a second
    hack/capacity.py --days 10                        ... with another ingest.retentionDays
    hack/capacity.py --add-field mon_jdls=400         400 more bytes in every job description
    hack/capacity.py --add-table cpu_samples=50,120   a new table: 50 rows a second of 120 bytes
    hack/capacity.py --add-table x=50,120,300         ... of which rows are updated 300 times a second
    hack/capacity.py --without trace_text             a table less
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


def limits(days: int | None = None) -> dict:
    """The limits as they are in the charts; `days`: another ingest.retentionDays."""
    values = lambda tier: yaml.safe_load((ROOT / f"envs/prod/{tier}/values.yaml").read_text())  # noqa: E731
    storage, orchestration = values("storage"), values("orchestration")
    landing, backups = storage["landingDb"], storage["backups"]
    found = lambda path, pattern: int(re.search(pattern, (ROOT / path).read_text(), re.M)[1])  # noqa: E731
    return {
        # A replaced file of the lake, at the most: the snapshots that name it are kept, the maintenance that removes
        # it comes weekly, and the versioned bucket keeps what is removed.
        "old_version_days": found("ingest/src/alice_ingest/maintenance.py",
                                  r'^DEFAULT_TRINO_MAINTENANCE_RETENTION_THRESHOLD = "(\d+)d"$')
        + 7 + found("hack/lake-versioning.sh", r"^OLD_VERSION_DAYS=(\d+)$"),
        "disk": gb(landing["storageSize"]) * 0.98,  # the file system's own share
        "wal": gb(landing["parameters"]["max_slot_wal_keep_size"]) + gb(landing["parameters"]["max_wal_size"]),
        "max_wal": gb(landing["parameters"]["max_wal_size"]),
        "slot": gb(landing["parameters"]["max_slot_wal_keep_size"]),
        "connections": int(landing["maxConnections"]),
        "retention_days": days or int(orchestration["ingest"]["retentionDays"]),
        "backup_days": int(backups["landing"]["retention"].rstrip("d")),
        "stop_below": backups["landing"]["stopBelowGB"],
        "nightly_hours": orchestration["ingest"]["activeDeadlineSeconds"]["nightly"] / 3600,
    }


def load(model: dict, args) -> dict:
    """Rates and bytes of one scenario."""
    given = model["jobs_per_s"]
    jobs = args.jobs or (given["v1"] * args.v1x if args.v1x else given["busy" if args.busy else "now"])
    for name in args.without:
        if name not in model["tables"]:
            sys.exit(f"--without: no table {name}; there are {', '.join(model['tables'])}")
    known = {name: t for name, t in model["tables"].items() if name not in args.without}
    tables = {name: [jobs, float(t["bytes"])] for name, t in known.items()}
    updates = jobs * model["updates_per_job"]
    for name, extra in args.add_field:
        if name not in tables:
            sys.exit(f"--add-field: no table {name}; there are {', '.join(tables)}")
        tables[name][1] += extra
    for name, rows, size, changed in args.add_table:
        tables[name] = [rows, size]
        updates += changed
    kept = {**known, **model["dropped_tables"]}
    # A longer row (--add-field) is longer in the lake by the same share.
    in_lake = {n: t["lake_bytes"] * (tables[n][1] / t["bytes"] if n in tables else 1) for n, t in kept.items() if "lake_bytes" in t}
    return {
        "jobs": jobs,
        "tables": tables,
        "updates": updates,
        "dropped": {n: (jobs * t["rows_per_job"], float(t["bytes"]), t["days"]) for n, t in model["dropped_tables"].items()},
        "in_lake": in_lake,
        "rewritten": {n: t["rewritten_days"] for n, t in kept.items() if "rewritten_days" in t},
        "packed": {n for n, t in known.items() if t.get("packed")},
        "extra": sum(rows for _, rows, _, _ in args.add_table),
    }


def forecast(model: dict, limit: dict, scenario: dict, ingest: bool = True) -> dict:
    """All results in GB, GB a day, days. Kept apart from the printing for the tests."""
    jobs, tables, dropped = scenario["jobs"], scenario["tables"], scenario["dropped"]
    per_day = sum(rows * size for rows, size in tables.values()) * DAY / GB
    packed = sum(rows * size for name, (rows, size) in tables.items() if name in scenario["packed"]) * DAY / GB
    listed = sum(rows * size for rows, size, _ in dropped.values()) * DAY / GB  # what drops its old days itself
    wal = scenario["updates"] * model["wal_bytes_per_update"] * DAY / GB + (per_day + listed) * model["wal_bytes_per_new_byte"]
    constant = sum(rows * size * days for rows, size, days in dropped.values()) * DAY / GB + model["by_the_clock_gb_per_year"]
    room = limit["disk"] - limit["wal"] - constant
    held = limit["retention_days"] * model["table_bloat"]
    kept = per_day * held
    # What no backup makes smaller counts whole, in the base backup and in the change log.
    base = (constant + kept - packed * held) * model["base_backup_ratio"] + packed * limit["retention_days"]
    logged = (wal - packed * model["wal_bytes_per_new_byte"]) * model["wal_ratio"] + packed * model["wal_bytes_per_new_byte"]
    days = limit["backup_days"] + 7  # deleted backup files stay as old versions for another week (bucket rule)
    backups = (base + logged) * days
    a_second = {name: rows * scenario["in_lake"].get(name, size * model["lake_bytes_per_db_byte"])
                for name, (rows, size) in tables.items()}
    # A table that drops its old days in landing can keep them all in the lake.
    a_second |= {name: rows * scenario["in_lake"].get(name, 0) for name, (rows, _, _) in dropped.items()}
    lake = sum(a_second.values()) * DAY / GB
    # What the nights write anew, held for as long as a replaced file lives: an amount, not a growth. A new table: as
    # the one written anew most.
    rewritten = scenario.get("rewritten", {})
    most = max(rewritten.values(), default=0)
    old_versions = sum(bytes_ * rewritten.get(name, most) for name, bytes_ in a_second.items())
    old_versions *= DAY / GB * limit["old_version_days"]
    peak = model["peak_over_average"]
    questions = jobs * model["fetcher"]["requests_per_job"]
    loading = (jobs * model["nightly_s_per_1000_jobs"] + scenario["extra"] * model["nightly_s_per_1000_other_rows"]) * DAY / 1000
    retention = jobs * DAY / 1000 * model["retention_s_per_1000_jobs"]
    free = limit["disk"] - limit["max_wal"] - constant - kept
    return {
        "per_day": per_day,
        "wal": wal,
        "tables": kept,
        "room": room,
        # A volume on which that many days leave a quarter of it free, in GiB as the charts have it.
        "volume": (limit["wal"] + constant + kept) / 0.75 / 0.98 * GB / 2**30,
        "days_without_ingest": room / per_day,
        "days_after_ingest_fails": max(0.0, (room - kept) / per_day),
        "base": base,
        "logged": logged,
        "backups": backups,
        "backup_objects": (wal * GB / 2**24) * days,
        "files_per_day": wal * GB / 2**24,
        "archiver": wal * GB / DAY / 1e6 / model["archiver_mb_per_s"],
        "cpus": jobs * peak * model["database_cpu_ms_per_job"] / 1000,
        "nightly_hours": (loading + retention) / 3600,
        # The first one after a failover reads the last three days again (pipeline.py, CATCH_UP_DAYS).
        "nightly_after_failover_hours": (3 * loading + retention) / 3600,
        "hours_until_a_replica_is_lost": limit["slot"] / wal * 24,
        "xids": jobs * model["xids_per_job"] * DAY,
        "lake_per_year": lake * 365,
        "lake_old_versions": old_versions,
        "years_of_s3": max(0.0, (model["limits"]["s3_gb"] - backups - old_versions) / (lake * 365)),
        "days_after_s3_refuses_backups": max(0.0, free) / wal,
        # wal-guard gives the backups up before that, and what is free then has to last one checkpoint.
        "hours_until_backups_are_given_up": max(0.0, free - limit["stop_below"]) / wal * 24,
        "hours_left_then": limit["stop_below"] / wal * 24,
        "connections": model["collector"]["connections"] + model["fetcher"]["connections"] + 30,  # Trino 20, ingest and system 10
        "changes_peak": sum(rows for rows, _, _ in dropped.values()) * peak,
        "questions": questions,
        "questions_peak": questions * peak,
        "ingest": ingest,
    }


def report(f: dict, model: dict, limit: dict) -> list[tuple[str, str, str, str]]:
    """(state, what, figures, what to do) per resource."""
    state = lambda use, warn=0.7: "FULL" if use > 1 else "tight" if use > warn else "ok"  # noqa: E731
    rows = []
    if f["ingest"]:
        rows.append((state(f["tables"] / f["room"], 0.8) if f["room"] > 0 else "FULL", "landing database, disk",
                     f"{f['tables']:.0f} of {f['room']:.0f} GB for {limit['retention_days']} days of rows",
                     f"fewer retentionDays first; then a volume of {f['volume']:.0f} GiB, one instance after the other (docs/capacity/README.md)"))
        left = f["days_after_ingest_fails"]
        rows.append(("FULL" if left < 2 else "tight" if left < 4 else "ok", "... if the nightly ingest stops",
                     f"full {left:.1f} days later", "that is how long a broken ingest may stay unnoticed"))
    else:
        left = f["days_without_ingest"]
        rows.append(("FULL" if left < 14 else "tight" if left < 60 else "ok", "landing database, disk",
                     f"+{f['per_day']:.1f} GB a day, full in {left:.0f} days", "switch on ingest and retention before that"))
    left = f["hours_until_backups_are_given_up"]
    rows.append(("FULL" if left < 4 else "tight" if left < 24 else "ok", "... if S3 refuses the backups", f"given up {left:.0f} hours later",
                 f"wal-guard does it below {limit['stop_below']} GB free, or the disk would be full after {f['days_after_s3_refuses_backups']:.1f} days; repair S3 before that"))
    rows.append((state(f["connections"] / limit["connections"], 0.8), "landing database, connections", f"{f['connections']:.0f} of {limit['connections']}",
                 "raise maxConnections together with the memory limit (hack/tests/test_postgres_sizing.py)"))
    rows.append((state(f["cpus"] / model["limits"]["database_cpus"], 0.6), "landing database, CPUs in peaks", f"{f['cpus']:.1f} of {model['limits']['database_cpus']}",
                 "larger database nodes"))
    rows.append((state(f["nightly_hours"] / limit["nightly_hours"], 0.5), "nightly, loading and retention",
                 f"{f['nightly_hours']:.1f} of {limit['nightly_hours']:.0f} hours on the faster node, twice that on a worker", "parse in several processes"))
    rows.append((state(f["nightly_after_failover_hours"] / limit["nightly_hours"], 0.9), "... the first one after a failover",
                 f"{f['nightly_after_failover_hours']:.1f} of {limit['nightly_hours']:.0f} hours", "activeDeadlineSeconds.nightly, up to 10 hours: maintenance starts at 12:00 on Sundays"))
    left = f["hours_until_a_replica_is_lost"]
    rows.append(("tight" if left < 6 else "ok", "a replica that is away", f"has to be copied anew, or catch up from S3, after {left:.0f} hours",
                 "max_slot_wal_keep_size, if the disk has room"))
    rows.append(("ok" if f["xids"] < 1e9 else "tight", "landing database, transaction ids",
                 f"{f['xids'] / 1e6:.1f} million a day: every table frozen again every {200e6 / f['xids']:.0f} days", "several rows in one statement"))
    tried, most = model["collector"]["changes_per_s"], model["fetcher"]["max_requests_per_s"]
    rows.append((state(f["changes_peak"] / tried), "collector, changes of status in peaks", f"{f['changes_peak']:.0f} a second, {tried} tried", "try more before it comes"))
    # In peaks jobs wait; an average close to the ceiling leaves no room to catch up.
    waiting = "FULL" if f["questions"] > 0.9 * most else "tight" if f["questions_peak"] > most else "ok"
    rows.append((waiting, "questions to CERN", f"{f['questions']:.0f} of {most} a second, {f['questions_peak']:.0f} in peaks",
                 "raise the ceiling in the program and in values.schema.json, in steps, and tell CERN"))
    rows.append((state(f["archiver"]), "S3, archiving the change log", f"{100 * f['archiver']:.0f}% of what one instance can archive", "wal.maxParallel in the ObjectStore"))
    deleting = f["files_per_day"] / model["s3_deletes_per_s"] / 3600
    rows.append((state(deleting / 24), "S3, files in the backup bucket", f"{f['backup_objects']:,.0f}; listing them takes {f['backup_objects'] * model['s3_list_ms_per_file'] / 1000:.0f} s, deleting a day's {deleting:.1f} hours",
                 "larger change-log files (walSegmentSize, new cluster only)"))
    rows.append((state(f["backups"] / model["limits"]["s3_gb"]), "S3, database backups", f"{f['backups']:.0f} GB, constant",
                 "shorter backup retention for landing"))
    years = f["years_of_s3"]
    rows.append(("FULL" if years < 0.5 else "tight" if years < 1.5 else "ok", "S3, the lake",
                 f"+{f['lake_per_year']:.0f} GB a year and {f['lake_old_versions']:.0f} GB of old versions, room for {years:.1f} years",
                 "ask for more space in time"))
    return rows


def show(args) -> None:
    model = yaml.safe_load((ROOT / "docs/capacity/model.yaml").read_text())
    limit = limits(args.days)
    scenario = load(model, args)
    f = forecast(model, limit, scenario, not args.no_ingest)
    print(f"Measured {model['measured']}.\n\n  {scenario['jobs']:.1f} new jobs a second")
    for name, (rows, size) in scenario["tables"].items():
        print(f"  {name:<14}{rows:>8.1f} rows/s x {size:>6.0f} bytes = {rows * size * DAY / GB:6.2f} GB/day")
    for name, (rows, size, days) in scenario["dropped"].items():
        print(f"  {name}: {rows:.0f} rows/s x {size:.0f} bytes, {days} days kept = {rows * size * DAY * days / GB:.1f} GB, constant")
    print(f"  {'change log':<14}{scenario['updates']:>8.0f} updates/s{'':<15}= {f['wal']:6.1f} GB/day\n")
    for state, what, figures, todo in report(f, model, limit):
        print(f"  {state:<6}{what:<39}{figures}")
        if state != "ok":
            print(f"        -> {todo}")
    print("\nNot modelled: the ingest's and Trino's memory, the time trace_text takes at night, the catalog database.")


def options(**given) -> argparse.Namespace:
    return argparse.Namespace(**{"jobs": None, "busy": False, "v1x": None, "add_field": [], "add_table": [], "without": [], **given})


PLANNED_DAYS = (14, 10, 7, 5)


def forecast_table() -> list[str]:
    """The rows of the README's forecast: the mean of the last year, the busiest week plus 20%, five times V1."""
    model = yaml.safe_load((ROOT / "docs/capacity/model.yaml").read_text())
    scenarios = [load(model, options(**one)) for one in ({}, {"busy": True}, {"v1x": 5})]
    limit = limits()
    columns = [forecast(model, limit, one) for one in scenarios]
    line = lambda name, cells: f"| {name} | " + " | ".join(cells) + " |"  # noqa: E731
    lines = []
    for days in PLANNED_DAYS:
        there = [forecast(model, limits(days), one) for one in scenarios]
        lines.append(line(f"`landing`, disk for {days} days of rows (the nightly may stand still for)",
                          [f"{f['tables']:.0f} of {f['room']:.0f} GB ({f['days_after_ingest_fails']:.1f} days)" for f in there]))
    lines.append(line("a volume that holds 10 days with a quarter free", [f"{forecast(model, limits(10), one)['volume']:.0f} GiB" for one in scenarios]))
    rows = {
        "change log a day": lambda f: f"{f['wal']:.0f} GB",
        "a replica that is away is lost after": lambda f: f"{f['hours_until_a_replica_is_lost']:.0f} hours",
        f"`landing`, connections, of {limit['connections']}": lambda f: f"{f['connections']:.0f}",
        f"`landing`, processors in peaks, of {model['limits']['database_cpus']}": lambda f: f"{f['cpus']:.1f}",
        f"changes of status a second in peaks, {model['collector']['changes_per_s']:,} tried": lambda f: f"{f['changes_peak']:.0f}",
        f"questions to CERN a second (peaks), of {model['fetcher']['max_requests_per_s']}": lambda f: f"{f['questions']:.0f} ({f['questions_peak']:.0f})",
        f"nightly with retention, of {limit['nightly_hours']:.0f} hours (the first after a failover)": lambda f: f"{f['nightly_hours']:.1f} ({f['nightly_after_failover_hours']:.1f})",
        "S3, files in the backup bucket": lambda f: f"{round(f['backup_objects'], -3):,.0f}",
        f"S3, database backups, of {model['limits']['s3_gb'] / 1000:.0f} TB for everything": lambda f: f"{f['backups'] / 1000:.1f} TB",
        "S3, the lake, per year": lambda f: f"{f['lake_per_year'] / 1000:.2f} TB",
        "... and its old versions, constant": lambda f: f"{f['lake_old_versions'] / 1000:.2f} TB",
    }
    return lines + [line(name, [show(f) for f in columns]) for name, show in rows.items()]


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
    return name, rows, size, updates[0] if updates else 0.0


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("command", nargs="?", choices=["measure", "table"])
    p.add_argument("--jobs", type=float, metavar="N", help="N new jobs a second")
    p.add_argument("--busy", action="store_true", help="the busiest week since 2018 plus 20%%")
    p.add_argument("--v1x", type=float, metavar="N", help="N times V1")
    p.add_argument("--days", type=int, metavar="N", help="another ingest.retentionDays than the chart's")
    p.add_argument("--without", action="append", default=[], metavar="TABLE")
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
