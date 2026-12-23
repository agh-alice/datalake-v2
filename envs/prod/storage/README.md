# Manifest Hydration

To hydrate the manifests in this repository, run the following commands:

```shell
git clone git@github.com:agh-alice/datalake-v2.git
# cd into the cloned directory
git checkout a7c41bd58b65ce62fdc37e17521b45c02d7e009f
helm template . --name-template datalake-storage --namespace datalake-storage --values ./envs/prod/storage/values.yaml --include-crds
```
