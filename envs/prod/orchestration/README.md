# Manifest Hydration

To hydrate the manifests in this repository, run the following commands:

```shell
git clone git@github.com:agh-alice/datalake-v2.git
# cd into the cloned directory
git checkout f12b102f098681dcc869bc4b6a13afb771cb88eb
helm template . --name-template datalake-orchestration --namespace datalake-orchestration --include-crds
```
