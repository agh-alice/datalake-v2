# Manifest Hydration

To hydrate the manifests in this repository, run the following commands:

```shell
git clone git@github.com:agh-alice/datalake-v2.git
# cd into the cloned directory
git checkout 39198454baeef8689e4e43264bfa4ed7f66badce
helm template . --name-template datalake-storage --namespace datalake-storage --values ./envs/prod/storage/values.yaml --include-crds
```
