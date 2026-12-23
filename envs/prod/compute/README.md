# Manifest Hydration

To hydrate the manifests in this repository, run the following commands:

```shell
git clone git@github.com:agh-alice/datalake-v2.git
# cd into the cloned directory
git checkout 0753dfbf627214d434fcbf9b5641a971572b6009
helm template . --name-template datalake-compute --namespace datalake-compute --values ./envs/prod/compute/values.yaml --include-crds
```
