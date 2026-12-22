# Manifest Hydration

To hydrate the manifests in this repository, run the following commands:

```shell
git clone git@github.com:agh-alice/datalake-v2.git
# cd into the cloned directory
git checkout 37bf441a41915de8c62dc206f3d5c5a37387bfd8
helm template . --name-template datalake-compute --namespace datalake-compute --values ./envs/prod/compute/values.yaml --include-crds
```
