# Kubernetes test environments

Check `kubectl config current-context` and `kubectl get nodes` first. Use a trusted
test cluster with a default StorageClass, kubectl and Helm 3. Use Node.js 26.
Run commands from the repository root. Set `HELM` if Helm is outside PATH.

## Images

For a standalone adapter build the first image. The lab uses the same kcli
image for workload and chaos Jobs. Run the controlling CLI on the host with
Helm, kubectl and a kubeconfig. The Job image needs no cluster credentials.
Run the import on the Docker host managing k3d. Use your actual cluster name.

```sh
docker build -t kurrentdb-adapter:local .
docker build -f cli/Dockerfile -t kcli:local .
docker run --rm kcli:local lab list
k3d image import -c k3s-default kurrentdb-adapter:local kcli:local
```

Alternatively use registry images with unique tags. Set `LAB_ADAPTER_IMAGE` and
`LAB_WORKER_IMAGE` for kcli or set `images.adapter` and `images.worker` in Helm.
The development scenario uses only public images.

## GitHub Actions

The lab job creates a disposable kind cluster on the runner, builds both images
from the checkout and loads them into that cluster. It needs no development
cluster credentials. All five smoke workers must reach the start barrier
together. They request 500m CPU and 1920Mi memory in total, in addition to
the database, adapter, proxy and Kubernetes components. Each worker can use
up to one CPU. On failure, check the `lab-results` artifact for scheduling
events, node capacity, pod details and worker logs.

## Development and standalone deployments

```sh
npm ci
npm run dev
```

This starts PostgreSQL, MongoDB and KurrentDB in Kubernetes, forwards 5432,
27017 and 2114 and starts Nest locally. Use `replicaSet=rs0&directConnection=true`
when accessing MongoDB over the local port forward.

| Command | Namespace | Stop |
|---|---|---|
| `npm run dev` | adapter-dev | `npm run stop -- dev` |
| `npm start` or `npm run start:postgres` | adapter-postgres | `npm run stop` |
| `npm run start:mongodb` | adapter-mongodb | `npm run stop -- mongodb` |

Standalone adapter commands forward port 2113. Ctrl+C ends local processes.
Stop scales down cluster workloads while retaining data. Set `KUBE_NAMESPACE`
for both start and stop to override the namespace.

Use one release per namespace because service names are fixed. Helm examples
for independent environments follow.

```sh
helm upgrade --install adapter deploy -n pg --create-namespace --set adapter.replicas=3 --wait
helm upgrade --install adapter deploy -n mongo --create-namespace -f deploy/scenarios/mongodb.yaml --wait
helm upgrade --install adapter deploy -n dev --create-namespace -f deploy/scenarios/dev.yaml --wait
helm upgrade --install adapter deploy -n lab --create-namespace -f deploy/scenarios/soak.yaml -f deploy/scenarios/monitoring.yaml --wait
```

The last command installs idle infrastructure. Use [kcli lab](../doc/soak-testing.md)
for actual workloads. It creates a separate namespace per run, installs the
same chart, then renders and submits the Job manifests once services are ready.
The caller needs namespace create/get/list/label/delete and permissions for the
chart resources, ConfigMaps, Secrets, Jobs, Pods and logs. Workers receive no
service account credentials.

```sh
npm ci --prefix cli
node cli/dist/index.js lab run smoke --output lab-results --cleanup
node cli/dist/index.js lab run mixed --backend postgres --replicas 3 --monitoring
```

### Three-member MongoDB lab (experimental)

`mongodb-cluster-8h` opts into three MongoDB data-bearing members; other
scenarios retain the single-member default. The plan is idle until explicitly
run with `node cli/dist/index.js lab run mongodb-cluster-8h`. It uses the
normal per-run namespace and six existing workload clients. Inspect the plan,
available host resources and disk capacity before authorizing a long run.
Each claim in this scenario requests `LAB_VOLUME_SIZE` (default 10Gi): three
members plus artifacts, Prometheus and Grafana. A PVC request is not necessarily
an enforced disk quota; monitor actual host free space. The burst worker targets
one stream with 100,000 synthetic events, 240 per approximately 1 MiB JSON
append (the final append is smaller), with no delay between burst batches.
Each event has a nominal 4096-byte payload setting; the precise encoded size
is recorded per attempt in the ledger. Post-burst traffic is mostly reads.
A complete burst and full deterministic readback are required for PASS; the
final burst stream read has a five-minute deadline. Prometheus and Grafana are
enabled. This scenario does not schedule an election or inject faults.

Use a unique new namespace and release for manual Helm tests:
set `backend=mongodb` and `mongodb.topology=replicaSet`. Never upgrade an
existing single-member release in place: this is not a data migration.

Members have stable StatefulSet DNS names and separate retained PVCs. Bootstrap
is attempted only by member 0 for an uninitialized set; it never reconfigures
an existing set. The adapter seeds all three members and requests majority,
journaled writes. StatefulSet claims are retained on scale-down or Helm
uninstall, but namespace deletion still deletes them. Existing single-member
data is not mounted or copied. Port-forwarding a single member does not make
the advertised cluster DNS reachable from the host.

This is an unauthenticated, unencrypted test setup, restricted to a trusted
cluster and subject to the NetworkPolicy/CNI caveat below. All members share
one host in single-node k3d: it is not host-level HA or a production durability
test. Render validation is not proof of election, failover, recovery or an 8h
soak; verify those separately before relying on the topology.

## Storage and access

The chart uses ClusterIP services and a NetworkPolicy allowing pod ingress from
the same release. Use a CNI enforcing NetworkPolicy. Egress is unrestricted.
Grafana allows anonymous viewing. MongoDB, the reference node, Toxiproxy and
the adapter are unauthenticated. PostgreSQL uses a public test password.
Keep deployments private.

Each claim requests `storage.size` (kcli variable `LAB_VOLUME_SIZE`, default 2Gi).
The artifact volume must be shared between workers. With multiple nodes use a
shared filesystem and `LAB_ARTIFACTS_ACCESS_MODE=ReadWriteMany`, or ensure
workers share a node. Allow sufficient space for database and journal growth.

For standalone Helm releases `helm uninstall` retains claims. Reuse the same
namespace and release name to reattach them. Deleting a namespace also deletes
the claims. Export artifacts before using `lab clean` or `--cleanup`.
