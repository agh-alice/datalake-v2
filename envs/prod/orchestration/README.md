# Manifest Hydration

To hydrate the manifests in this repository, run the following commands:

```shell
git clone git@github.com:agh-alice/datalake-v2.git
# cd into the cloned directory
git checkout a94766ec2e044a47269f88041e02a489663cc130
helm template . --name-template datalake-orchestration --namespace datalake-orchestration --values ./envs/prod/orchestration/values.yaml --include-crds
```
