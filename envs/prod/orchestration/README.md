# Manifest Hydration

To hydrate the manifests in this repository, run the following commands:

```shell
git clone git@github.com:agh-alice/datalake-v2.git
# cd into the cloned directory
git checkout 010f5970ca26f265ac226bacbff19c3af2fea462
helm template . --name-template datalake-orchestration --namespace datalake-orchestration --values ./envs/prod/orchestration/values.yaml --include-crds
```
