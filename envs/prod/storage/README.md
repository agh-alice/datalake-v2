# Manifest Hydration

To hydrate the manifests in this repository, run the following commands:

```shell
git clone git@github.com:agh-alice/datalake-v2.git
# cd into the cloned directory
git checkout 452585284b62cec7b8112410b0e290415221efa7
helm template datalake-storage . --namespace datalake-storage --values ./envs/prod/storage/values.yaml --include-crds
```
