"""Shared helpers for the render-level tests in this directory.

Every test module that needs the rendered manifests of a tier chart goes
through `render()` here, so "every environment" means the same thing
everywhere: the explicit ENVIRONMENTS matrix below, which `hack/lint.sh`'s
own render loop and `hack/check-seam.sh` mirror. A values file that exists
in a chart directory but is missing from this matrix fails
`test_every_values_file_is_in_the_matrix` (test_environments_matrix.py), so
a new overlay cannot ship without being rendered by these tests.

Stdlib + PyYAML only (PyYAML is installed by .github/workflows/lint.yaml;
`python3 -c 'import yaml'` locally). Requires `helm` on PATH and the chart
dependencies already built (`helm dependency build`) -- hack/lint.sh runs
these tests after that step. A missing prerequisite FAILS the test, never
skips it: a skipped safety test is the same as no test.
"""

from __future__ import annotations

import functools
import re
import subprocess
from pathlib import Path

import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
CHARTS = ("storage", "compute", "orchestration")

# environment name -> {chart: [values files, in -f order]}.
# `prod` is exactly what the platform's ApplicationSet hydrates: values.yaml
# only. The `prod+...` states are gates of values.yaml that are still off, each
# switched on by an overlay that nothing deploys. `kind` is the kind Applications' own valueFiles list
# (environments/kind/apps/*.yaml): the S3-stand-in overlays
# (values-kind-s3.yaml) are part of the default kind state. `kind-no-s3` is
# what `hack/kind-up.sh --no-s3` deploys: the same minus those overlays.
ENVIRONMENTS: dict[str, dict[str, list[str]]] = {
    "prod": {
        "storage": ["values.yaml"],
        "compute": ["values.yaml"],
        "orchestration": ["values.yaml"],
    },
    "prod+lake": {
        "storage": ["values.yaml"],
        "compute": ["values.yaml", "values-lake.yaml"],
        "orchestration": ["values.yaml"],
    },
    # The databases' backups to S3 (docs/runbooks/bootstrap-cyfronet.md), off until
    # the platform team has installed the Barman Cloud plugin.
    "prod+backups": {
        "storage": ["values.yaml", "values-backups.yaml"],
        "compute": ["values.yaml"],
        "orchestration": ["values.yaml"],
    },
    # MLClient as V1 runs it, with its own loops and without the job details fetcher: the way back
    # from it, rendered and checked whatever production has.
    "prod+mlclient": {
        "storage": ["values.yaml", "values-mlclient.yaml"],
        "compute": ["values.yaml"],
        "orchestration": ["values.yaml", "values-mlclient.yaml"],
    },
    # MLClient beside the new collector, its own loops off and the fetcher asking: the way back from
    # MLClient being off (docs/runbooks/mlclient.md). Only its two switches differ from production.
    "prod+mlclient-beside": {
        "storage": ["values.yaml", "values-mlclient-beside.yaml"],
        "compute": ["values.yaml"],
        "orchestration": ["values.yaml", "values-mlclient-beside.yaml"],
    },
    # The job details fetcher looking at the database only, beside MLClient's own loops (stage 1
    # of its runbook). Not what production has.
    "prod+fetcher-looks": {
        "storage": ["values.yaml", "values-fetcher.yaml"],
        "compute": ["values.yaml"],
        "orchestration": ["values.yaml", "values-fetcher-looks.yaml"],
    },
    # The job details fetcher asking CERN, and MLClient's own loops off (stage 2). Production is
    # at stage 5.
    "prod+fetcher": {
        "storage": ["values.yaml", "values-fetcher.yaml"],
        "compute": ["values.yaml"],
        "orchestration": ["values.yaml", "values-fetcher.yaml"],
    },
    "kind": {
        "storage": ["values.yaml", "values-kind.yaml"],
        "compute": ["values.yaml", "values-kind.yaml", "values-kind-s3.yaml"],
        "orchestration": ["values.yaml", "values-kind.yaml", "values-kind-s3.yaml"],
    },
    "kind-no-s3": {
        "storage": ["values.yaml", "values-kind.yaml"],
        "compute": ["values.yaml", "values-kind.yaml"],
        "orchestration": ["values.yaml", "values-kind.yaml"],
    },
}


def chart_dir(chart: str) -> Path:
    return REPO_ROOT / "envs" / "prod" / chart


@functools.lru_cache(maxsize=None)
def render(chart: str, files: tuple[str, ...], sets: tuple[str, ...] = ()) -> tuple[dict, ...]:
    """`helm template` one chart with the given values files (and optional
    `--set k=v` overrides, used by tests that prove a guard trips); return
    the parsed YAML documents (None/empty documents dropped)."""
    cdir = chart_dir(chart)
    cmd = ["helm", "template", str(cdir), "-n", f"datalake-{chart}"]
    for f in files:
        cmd += ["-f", str(cdir / f)]
    for kv in sets:
        cmd += ["--set", kv]
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
    except FileNotFoundError as exc:  # pragma: no cover - environment problem
        raise AssertionError("`helm` not found on PATH -- these tests need it") from exc
    if proc.returncode != 0:
        raise AssertionError(
            f"helm template failed for {chart} {list(files)} {list(sets)} "
            f"(dependencies built? run `helm dependency build {cdir}`):\n{proc.stderr}"
        )
    return tuple(d for d in yaml.safe_load_all(proc.stdout) if d)


#: Site Sonar's CronWorkflow is there only with an image of its own (values.yaml): a made-up one for the tests
SITESONAR_PINNED = "images.ingestSitesonar=ghcr.io/agh-alice/datalake-v2-ingest@sha256:" + "1" * 64


def render_env(env: str, chart: str, sets: tuple[str, ...] = ()) -> tuple[dict, ...]:
    return render(chart, tuple(ENVIRONMENTS[env][chart]), sets)


def of_kind(docs, kind: str) -> list[dict]:
    return [d for d in docs if d.get("kind") == kind]


def pools(pod: dict, workflow: dict | None = None) -> set[str] | None:
    """The node pools a pod may land in; None: any. `pod` is a pod's spec, or a template of
    the Workflow whose spec is `workflow`: Argo 4.1 lets a template's nodeSelector replace
    the workflow's, and its affinity the workflow's affinity, but neither replaces the
    other, so both hold (addSchedulingConstraints, workflow/controller/workflowpod.go)."""
    selector = pod.get("nodeSelector") or (workflow or {}).get("nodeSelector") or {}
    affinity = pod.get("affinity") or (workflow or {}).get("affinity") or {}
    allowed = {selector["pool"]} if "pool" in selector else None
    required = affinity.get("nodeAffinity", {}).get("requiredDuringSchedulingIgnoredDuringExecution")
    if required:
        (term,) = required["nodeSelectorTerms"]  # several would be alternatives: not read here
        for wanted in term["matchExpressions"]:
            if wanted["key"] == "pool":
                assert wanted["operator"] == "In", wanted
                allowed = set(wanted["values"]) if allowed is None else allowed & set(wanted["values"])
    return allowed


def bootstrap(cluster: dict) -> dict:
    """Database and owner of a CNPG Cluster: made empty, or from a backup after a
    recovery (hack/recover_database.py)."""
    how = cluster["spec"]["bootstrap"]
    return how.get("initdb") or how["recovery"]


def values_of(chart: str, files: list[str]) -> dict:
    """Merged top-level values of the given files (shallow-ish deep merge,
    enough for reading scalar settings back out; NOT a Helm merge)."""
    out: dict = {}
    for f in files:
        with open(chart_dir(chart) / f) as fh:
            _deep_update(out, yaml.safe_load(fh) or {})
    return out


def _deep_update(dst: dict, src: dict) -> None:
    for k, v in src.items():
        if isinstance(v, dict) and isinstance(dst.get(k), dict):
            _deep_update(dst[k], v)
        else:
            dst[k] = v


# --- unit parsing ----------------------------------------------------------

_K8S_UNITS = {
    "Ki": 1024, "Mi": 1024**2, "Gi": 1024**3, "Ti": 1024**4,
    "k": 1000, "K": 1000, "M": 1000**2, "G": 1000**3, "T": 1000**4,
    "": 1,
}
_PG_UNITS = {"B": 1, "kB": 1024, "MB": 1024**2, "GB": 1024**3, "TB": 1024**4}


def k8s_bytes(quantity) -> int:
    """Kubernetes memory/storage quantity -> bytes. Raises on anything it
    cannot parse (including a bare YAML number's float repr -- a
    quantity must be written as a string or an int)."""
    s = str(quantity).strip()
    m = re.fullmatch(r"(\d+)(Ki|Mi|Gi|Ti|k|K|M|G|T)?", s)
    if not m:
        raise ValueError(f"unparseable Kubernetes quantity: {quantity!r}")
    return int(m.group(1)) * _K8S_UNITS[m.group(2) or ""]


def pg_bytes(setting) -> int:
    """PostgreSQL memory setting -> bytes. A unitless number is REJECTED:
    its unit depends on the parameter (8kB blocks for shared_buffers, kB
    for work_mem, MB for max_wal_size), so `shared_buffers: 2048` is a
    2048-block (16 MB) setting nobody meant -- always write the unit."""
    s = str(setting).strip()
    m = re.fullmatch(r"(\d+)\s*(B|kB|MB|GB|TB)", s)
    if not m:
        raise ValueError(f"unparseable (or unit-less) PostgreSQL memory setting: {setting!r}")
    return int(m.group(1)) * _PG_UNITS[m.group(2)]
