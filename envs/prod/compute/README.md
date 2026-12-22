# Manifest Hydration

To hydrate the manifests in this repository, run the following commands:

```shell
git clone git@github.com:agh-alice/datalake-v2.git
# cd into the cloned directory
git checkout 0f0b4a6f00fc794eef67fd1d3671b3b2e7d05ac7
helm template . --name-template datalake-compute --namespace datalake-compute --include-crds
```
