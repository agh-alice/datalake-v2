# Manifest Hydration

To hydrate the manifests in this repository, run the following commands:

```shell
git clone git@github.com:agh-alice/datalake-v2.git
# cd into the cloned directory
git checkout 63b9b1df754a903c03ddb45e5cd53128f52cacac
helm template datalake-storage . --namespace datalake-storage --values ./envs/prod/storage/values.yaml --include-crds
```
