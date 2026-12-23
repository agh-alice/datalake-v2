# Digest-pinned per the repo's no-mutable-tags convention (see chart/values.yaml): the
# multi-arch index of `python:3.14-slim` as Docker Hub reports it (2026-12-23). The same
# minor version as in hack/lock-ingest.sh and the workflows.
FROM python:3.14-slim@sha256:6d1ef73b35eb9aa9e2e268517bc82e2e8ec7a74dbac397b46c70b020331084d0

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

WORKDIR /app

# Only the package's build/runtime inputs -- tests/fixtures stay out of the
# shipped image (see .dockerignore); pytest runs on the host VM per Task 2.
COPY pyproject.toml requirements.lock ./
COPY src ./src

# Exactly the versions CI tests, checked by hash (requirements.lock, written by
# hack/lock-ingest.sh). `pip check` fails the build if pyproject.toml asks for
# something the lock does not satisfy.
RUN pip install --no-cache-dir --require-hashes -r requirements.lock \
    && pip install --no-cache-dir --no-deps . \
    && pip check

# Non-root runtime user (brief requirement, Step 5).
RUN groupadd --system --gid 10001 alice \
    && useradd --system --uid 10001 --gid 10001 --home-dir /home/alice --create-home alice \
    && chown -R alice:alice /app
USER alice

ENTRYPOINT ["alice-ingest"]
