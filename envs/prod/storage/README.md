# Manifest Hydration

To hydrate the manifests in this repository, run the following commands:

```shell
git clone git@github.com:agh-alice/datalake-v2.git
# cd into the cloned directory
git checkout d98423ac471d7c078406b41567dba318533c651f
helm template datalake-storage . --namespace datalake-storage --values ./envs/prod/storage/values.yaml --include-crds
```
