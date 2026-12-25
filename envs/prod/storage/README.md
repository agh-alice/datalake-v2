# Manifest Hydration

To hydrate the manifests in this repository, run the following commands:

```shell
git clone git@github.com:agh-alice/datalake-v2.git
# cd into the cloned directory
git checkout f90631eed72f16fd6556cf1e4d159e3a3ff91083
helm template datalake-storage . --namespace datalake-storage --values ./envs/prod/storage/values.yaml --include-crds
```
