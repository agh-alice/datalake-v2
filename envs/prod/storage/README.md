# Manifest Hydration

To hydrate the manifests in this repository, run the following commands:

```shell
git clone git@github.com:agh-alice/datalake-v2.git
# cd into the cloned directory
git checkout f05dc8aed41959c8f814ea950416fdd6fe7b096c
helm template . --name-template datalake-storage --namespace datalake-storage --values ./envs/prod/storage/values.yaml --include-crds
```
