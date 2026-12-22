# Manifest Hydration

To hydrate the manifests in this repository, run the following commands:

```shell
git clone git@github.com:agh-alice/datalake-v2.git
# cd into the cloned directory
git checkout b569bc437e4387d1bcbd10c25c5fe6f1973cb8b4
helm template . --name-template datalake-compute --namespace datalake-compute --values ./envs/prod/compute/values.yaml --include-crds
```
