"""Stops the archiving of a database before its volume is full (templates/wal-guard.yaml
runs this every five minutes; docs/runbooks/volume-full.md is for people).

PostgreSQL keeps every WAL file it could not archive and stops when the volume is full.
pgBackRest has a setting against that, archive-push-queue-max: past the limit it reports
the files as archived and drops them, because it is "better to lose the backup than have
PostgreSQL go down". The Barman Cloud plugin has none, so this does the same from outside:
when free space falls below a mark AND files are really waiting, it does what
`hack/db-backups.sh stop` does. From then on nothing written can be restored, until a
person starts again in a new directory. It never starts anything again by itself.

Both conditions, because each alone would be wrong: rows that fill the volume are no
reason to give up the backups, and files that wait do no harm while there is room.

One case it cannot do: a NEW Cluster (created or restored) that has never archived a file
asks S3 whether the directory is empty before anything else, and goes on failing there. To
skip that takes an annotation on the Cluster, and this may not change Clusters. It says so
at once then; `hack/db-backups.sh stop` by hand does it (tried on 2026-12-24).

It asks the operator's own metrics, not PostgreSQL and not Prometheus, and may change
three kinds of objects, by name. Whatever it cannot read is an error, never a zero.
"""

from __future__ import annotations

import datetime
import json
import os
import re
import ssl
import sys
import urllib.request

ACCOUNT = "/var/run/secrets/kubernetes.io/serviceaccount"
NAMESPACE = "datalake-storage"
# What a file system of these sizes leaves of its volume: measured 0.979 of 100Gi, 0.974 of 10Gi (a grown one: the same file system).
USABLE = 0.97
NOTHING = ["--version"]  # Barman then prints its version and reports success
DRAINED_AFTER = 3600  # seconds: 45 GB are 2,700 files, 0.4 s each


class Failure(Exception):
    pass


def state_of(metrics: str) -> dict:
    """What counts, from the metrics of the primary."""

    def values(name: str, labels: str = "") -> list[float]:
        found = re.findall(rf"^{name}{labels} (\S+)$", metrics, re.MULTILINE)
        if not found or any(v == "NaN" for v in found):
            raise Failure(f"the metric {name} is missing")
        return [float(v) for v in found]

    if values("cnpg_pg_replication_in_recovery") != [0]:
        raise Failure("this is not the primary")
    return {
        "waiting": int(values("cnpg_collector_pg_wal_archive_status", r'\{value="ready"\}')[0]),
        "used": sum(values("cnpg_pg_database_size_bytes", r"\{[^}]*\}")) + values("cnpg_collector_pg_wal", r'\{value="size"\}')[0],
        "archived": values("cnpg_pg_stat_archiver_last_archived_time")[0],
    }


def must_stop(state: dict, database: dict) -> bool:
    return free(state, database) < database["stopBelowGB"] * 1e9 and state["waiting"] > database["waitingWal"]


def free(state: dict, database: dict) -> float:
    return database["volumeGi"] * 2**30 * USABLE - state["used"]


def moment(seconds: float) -> str:
    return datetime.datetime.fromtimestamp(seconds, datetime.timezone.utc).strftime("%Y-%m-%dT%H:%MZ")


def alert(database: dict, directory: str, now: float, good_until: str, free_gb: float) -> dict:
    """What makes the PrometheusRule of this database fire until `hack/db-backups.sh verify` clears it."""
    name, cluster = f"wal-archiving-stopped-{database['cluster']}", database["cluster"]
    return {
        "metadata": {"annotations": {"directory": directory, "good-until": good_until, "stopped-at": moment(now),
                                     "why": "S3 did not take the WAL and the volume was filling (wal-guard)"}},
        "spec": {"groups": [{"name": name, "rules": [{
            "alert": "WALArchivingStopped",
            "expr": "vector(1)",
            "labels": {"severity": "critical", "cluster": cluster, "namespace": NAMESPACE, "stopped": "by-itself"},
            "annotations": {
                "summary": f"Archiving of {cluster} was stopped at {moment(now)}; there is no backup since",
                "description": (
                    f"S3 did not take its WAL and only {free_gb:.1f} GB were free, so the WAL is thrown away and the "
                    f"database goes on. Nothing written since {good_until} can be restored. When S3 takes files again: "
                    f"hack/db-backups.sh start {database['database']}. This alert ends when a new base backup is proven."),
                "runbook_url": "docs/runbooks/volume-full.md",
            }}]}]},
    }


class Api:
    """The three kinds of objects, over the Kubernetes API."""

    PATHS = {
        "objectstores": "barmancloud.cnpg.io/v1",
        "scheduledbackups": "postgresql.cnpg.io/v1",
        "prometheusrules": "monitoring.coreos.com/v1",
    }

    def __init__(self) -> None:
        self.server = f"https://{os.environ['KUBERNETES_SERVICE_HOST']}:{os.environ['KUBERNETES_SERVICE_PORT']}"
        self.tls = ssl.create_default_context(cafile=f"{ACCOUNT}/ca.crt")

    def call(self, method: str, kind: str, name: str, body: dict | None = None) -> dict:
        with open(f"{ACCOUNT}/token") as token:
            headers = {"Authorization": f"Bearer {token.read()}", "Content-Type": "application/merge-patch+json"}
        url = f"{self.server}/apis/{self.PATHS[kind]}/namespaces/{NAMESPACE}/{kind}/{name}?fieldManager=wal-guard"
        request = urllib.request.Request(url, json.dumps(body).encode() if body else None, headers, method=method)
        with urllib.request.urlopen(request, timeout=20, context=self.tls) as answer:
            return json.load(answer)

    def get(self, kind: str, name: str) -> dict:
        return self.call("GET", kind, name)

    def patch(self, kind: str, name: str, body: dict) -> dict:
        return self.call("PATCH", kind, name, body)


def is_stopped(store: dict) -> bool:
    return store["spec"]["configuration"].get("wal", {}).get("archiveAdditionalCommandArgs") == NOTHING


def stop(api, database: dict, state: dict, now: float) -> list[str]:
    """The same three steps as `hack/db-backups.sh stop`. The alert comes first, because
    afterwards the database looks healthy; but nothing may keep the last step, which is
    the stop itself, from being tried. Returns what went wrong."""
    name, directory = f"wal-archiving-stopped-{database['cluster']}", database["directory"]
    good_until = moment(state["archived"]) if state["archived"] > 0 else "the beginning"
    steps = (
        ("prometheusrules", name, alert(database, directory, now, good_until, free(state, database) / 1e9)),
        ("scheduledbackups", directory, {"spec": {"suspend": True}}),
        ("objectstores", database["store"], {"spec": {"configuration": {"wal": {"archiveAdditionalCommandArgs": NOTHING}}}}),
    )
    problems = []
    for kind, object_name, body in steps:
        try:
            api.patch(kind, object_name, body)
        except Exception as exc:  # noqa: BLE001 -- the next step has to be tried
            problems.append(f"{kind}/{object_name}: {type(exc).__name__}: {exc}")
    return problems


def after_the_stop(api, database: dict, state: dict, now: float) -> list[str]:
    """It is stopped, by this or by a person. Is it complete, and does it help?"""
    name = f"wal-archiving-stopped-{database['cluster']}"
    rule = api.get("prometheusrules", name)
    if not rule["spec"].get("groups") or not api.get("scheduledbackups", database["directory"])["spec"].get("suspend"):
        return [f"the stop was not complete, done again: {p}" for p in stop(api, database, state, now) or ["now it is"]]
    at = (rule["metadata"].get("annotations") or {}).get("stopped-at")
    if state["waiting"] > database["waitingWal"] and state["archived"] <= 0:
        return [f"stopped, but this database has never archived a file and {state['waiting']} are still waiting. By hand, now: "
                f'hack/db-backups.sh stop {database["database"]} "why"']
    if state["waiting"] > database["waitingWal"] and (not at or now - datetime.datetime.fromisoformat(at).timestamp() > DRAINED_AFTER):
        return [f"stopped, but {state['waiting']} files are still waiting: docs/runbooks/volume-full.md"]
    return []


def look_after(api, database: dict, metrics: str, now: float) -> tuple[str, list[str]]:
    state = state_of(metrics)
    line = f"{database['cluster']}: {state['waiting']} files waiting, {free(state, database) / 1e9:.1f} GB free, stops below {database['stopBelowGB']}"
    if must_stop(state, database):
        # Before the question whether it is stopped already: the answer may not come.
        try:
            stopped = is_stopped(api.get("objectstores", database["store"]))
        except Exception:  # noqa: BLE001
            stopped = False
        if not stopped:
            return f"{line}: STOPPING", stop(api, database, state, now)
    if is_stopped(api.get("objectstores", database["store"])):
        return f"{line}: stopped, nothing is backed up", after_the_stop(api, database, state, now)
    return line, []


def main() -> int:
    api, failed = Api(), False
    for database in json.loads(os.environ["DATABASES"]):
        # One after the other and each for itself: a broken catalog must not keep landing from being looked after.
        try:
            with urllib.request.urlopen(database["metrics"], timeout=20) as answer:
                metrics = answer.read().decode()
            line, problems = look_after(api, database, metrics, datetime.datetime.now(datetime.timezone.utc).timestamp())
            print(line, flush=True)
        except Exception as exc:  # noqa: BLE001
            problems = [f"{type(exc).__name__}: {exc}"]
        for problem in problems:
            failed = True
            print(f"FAIL {database['cluster']}: {problem}", file=sys.stderr, flush=True)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
