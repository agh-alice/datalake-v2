# Manifest Hydration

To hydrate the manifests in this repository, run the following commands:

```shell
git clone git@github.com:agh-alice/datalake-v2.git
# cd into the cloned directory
git checkout de3043430568d436f7c3e05b41c1fea2e626dde4
helm template . --name-template datalake-orchestration --namespace datalake-orchestration --include-crds
```
