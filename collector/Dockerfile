# The collector's image, unchanged, plus our own classes in /app/fetcher. The base is
# the image of `images.mlclient` in envs/prod/orchestration/values.yaml
# (hack/tests/test_job_details_fetcher.py compares them): its Java, its JAliEn library.
FROM groundnuty/mlclient@sha256:6a254de3263160ada63b9ecf9ab9e601a38950081acd22579241e4b7390ca06d AS base

FROM base AS build
COPY src /src
RUN javac -Xlint:all,-processing,-path -Werror -d /fetcher -cp "bin:lib/*" /src/*.java

FROM base
COPY --from=build /fetcher /app/fetcher
