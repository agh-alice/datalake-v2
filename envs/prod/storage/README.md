# Manifest Hydration

To hydrate the manifests in this repository, run the following commands:

```shell
git clone git@github.com:agh-alice/datalake-v2.git
# cd into the cloned directory
git checkout 1380119605da4f7c0d0c2e916a4a3719977d9284
helm template datalake-storage . --namespace datalake-storage --values ./envs/prod/storage/values.yaml --include-crds
```
