# weftplane-lens-collector chart

Chart version `1.0.2`. User-cluster edge collector DaemonSet for T2/T3
topologies (design-lens §3.1): each node runs `otel/opentelemetry-collector-contrib`,
receives agent OTLP on 4317/4318, redacts credential shapes at the edge, batches,
and forwards OTLP/HTTP to `lens-ingest` with a persistent `file_storage` queue.
It is outbound-only and has no Kubernetes API access
(`automountServiceAccountToken: false`, no RBAC).

T0/T1 installs that send OTLP directly to `lens-ingest` do not need this chart.

## Install

This chart ships from the `weftplane-lens` repository. Install from a checkout
(pin the chart version in your release tooling):

```sh
helm install weftplane-lens-collector ./charts/weftplane-lens-collector \
  --namespace weftplane-telemetry --create-namespace \
  --set lens.endpoint=https://lens-ingest.weftplane.example \
  --set lens.tokenSecret=lens-ingest-token
```

Create the ingest token Secret out of band first (key `token` by default); token
material is never stored in chart values or the ConfigMap. The container mounts
`/etc/otelcol-contrib/config.yaml` from the ConfigMap and reads one environment
variable, `LENS_INGEST_TOKEN`, via `secretKeyRef`.

The `file_storage` hostPath is created by Kubernetes as `root:root` mode `0755`
when absent, which UID 10001 cannot write. By default the chart runs a root
`storage-init` initContainer (busybox; `CHOWN`/`FOWNER` capabilities only) that
runs `chmod 0750` and `chown 10001:10001` on `storage.path`. For air-gapped or
restricted nodes, pre-create the directory on every node instead and set
`storage.initContainer.enabled=false`:

```sh
sudo install -d -o 10001 -g 10001 -m 0750 /var/lib/weftplane-lens-collector
```

If the node's kubelet cannot pull `busybox`, mirror the image or use the
pre-create step and disable the initContainer. On clusters enforcing the
restricted Pod Security Standard, prefer the pre-create step plus
`storage.initContainer.enabled=false` so no root initContainer is rendered.

For node-local scraping, enable host ports (`hostPort.enabled=true`); otherwise
send agents to the chart's Service (`<release>-weftplane-lens-collector:4317`
for gRPC, `:4318` for HTTP).

## Values

| Key | Default | Description |
| --- | --- | --- |
| `image.repository` | `otel/opentelemetry-collector-contrib` | Collector image repository. |
| `image.tag` | `0.115.0` | Collector image tag. |
| `image.pullPolicy` | `IfNotPresent` | Image pull policy. |
| `imagePullSecrets` | `[]` | Pod-level image pull secrets. |
| `nameOverride` | `""` | Overrides the chart name used in labels and names. |
| `fullnameOverride` | `""` | Overrides the `release-chart` resource name prefix. |
| `lens.endpoint` | `http://lens-ingest:4318` | Base URL of `lens-ingest`; the exporter appends `/v1/traces`. Use the management-cluster ingest URL in T2/T3. |
| `lens.tokenSecret` | `lens-ingest-token` | Existing Secret carrying the per-cluster ingest token. |
| `lens.tokenSecretKey` | `token` | Key inside `lens.tokenSecret` (maps to `LENS_INGEST_TOKEN`). |
| `receivers.otlp.grpcPort` | `4317` | OTLP/gRPC receiver port. |
| `receivers.otlp.httpPort` | `4318` | OTLP/HTTP receiver port. |
| `hostPort.enabled` | `false` | Publish collector receiver ports on the node via `hostPort`. |
| `hostPort.grpc` | `4317` | Host port for OTLP/gRPC when `hostPort.enabled=true`. |
| `hostPort.http` | `4318` | Host port for OTLP/HTTP when `hostPort.enabled=true`. |
| `service.type` | `ClusterIP` | Collector Service type. |
| `service.metricsPort` | `8888` | Collector internal metrics port. |
| `service.healthPort` | `13133` | Health-check extension port backing the probes. |
| `storage.path` | `/var/lib/weftplane-lens-collector` | Node host path for the `file_storage` WAL/queue; must be writable by UID 10001 (or override `securityContext`). See the pre-create command above when disabling the initContainer. |
| `storage.initContainer.enabled` | `true` | Run a root `storage-init` initContainer to `chmod 0750`/`chown` `storage.path` to the collector UID/GID (required when Kubernetes creates the hostPath as `root:root`). Disable after pre-creating the directory as UID 10001. |
| `storage.initContainer.image.repository` | `busybox` | Image for the storage-init initContainer (must exist in air-gapped registries/mirrors). |
| `storage.initContainer.image.tag` | `1.36.1` | Tag for the storage-init image. |
| `storage.initContainer.image.pullPolicy` | `IfNotPresent` | Pull policy for the storage-init image. |
| `processors.memoryLimiter.checkInterval` | `1s` | `memory_limiter` check interval. |
| `processors.memoryLimiter.limitMiB` | `400` | Soft memory limit in MiB. |
| `processors.memoryLimiter.spikeLimitMiB` | `100` | Spike allowance in MiB. |
| `processors.batch.timeout` | `5s` | Batch flush timeout. |
| `processors.batch.sendBatchSize` | `2048` | Maximum spans per batch. |
| `exporter.timeout` | `10s` | `otlphttp` export timeout. |
| `exporter.queueSize` | `5000` | Persistent sending-queue capacity. |
| `exporter.numConsumers` | `4` | Export consumer goroutines. |
| `exporter.retryInitialInterval` | `5s` | First retry interval after export failure. |
| `exporter.retryMaxInterval` | `30s` | Maximum retry interval. |
| `exporter.compression` | `gzip` | Export compression (`gzip` or `none`). |
| `resourceAttributes` | `[]` | Optional extra `resource` processor attributes (OTel resource attr processor YAML list). |
| `tolerations` | `[]` | Pod tolerations (all-nodes DaemonSet default tolerates none). |
| `nodeSelector` | `{}` | Node selector. |
| `affinity` | `{}` | Pod affinity/anti-affinity. |
| `resources.requests.cpu` / `memory` | `100m` / `200Mi` | Container resource requests. |
| `resources.limits.cpu` / `memory` | `500m` / `512Mi` | Container resource limits. |
| `securityContext` | non-root UID/GID 10001, RuntimeDefault seccomp | Pod security context. |
| `serviceAccount.create` | `true` | Create a ServiceAccount (`automountServiceAccountToken: false`). |
| `serviceAccount.name` | `""` | ServiceAccount name override. |
| `networkPolicy.enabled` | `true` | Render the default-deny NetworkPolicy for the collector pods. |
| `networkPolicy.ingress.from` | `[]` | Optional NetworkPolicyPeer list allowed to reach OTLP receivers (4317/4318); empty allows any source on those ports only. |
| `networkPolicy.ingress.metricsFrom` | `[]` | Optional NetworkPolicyPeer list allowed to reach health/metrics (13133/8888); empty allows any source on those ports only. |
| `networkPolicy.egress.dns.enabled` | `true` | Allow UDP/TCP 53 to cluster DNS. |
| `networkPolicy.egress.dns.namespace` | `kube-system` | Namespace label for the DNS rule. |
| `networkPolicy.egress.dns.podLabels` | `{k8s-app: kube-dns}` | Pod labels for the DNS rule. |
| `networkPolicy.egress.lens.cidr` | `""` | Optional `ipBlock` CIDR restricting egress to `lens.endpoint`; empty allows any destination on the derived lens port (80/443 or explicit `lens.endpoint` port). |

## Pipeline

- **receivers:** `otlp` (gRPC + HTTP).
- **processors:** `memory_limiter` → `redaction` (bearer, `x-api-key`/`api-key`/`authorization`, `sk-` provider keys, AWS access keys, Slack tokens, JWTs) → optional `resource` → `batch`.
- **exporters:** `otlphttp` with `Authorization: Bearer ${env:LENS_INGEST_TOKEN}`, gzip, persistent `file_storage` sending queue, and retry-on-failure.
- **extensions:** `health_check` and `file_storage` (persistent queue under `/var/lib/otelcol/storage`, backed by `storage.path`).
- **network policy:** default-deny ingress/egress; ingress permits OTLP receivers (4317/4318) and optional health/metrics peers, egress permits cluster DNS and TCP to the `lens.endpoint` port (default derived from the URL scheme: 80/http, 443/https, or an explicit port).

Lens re-applies its own full redaction ruleset as defense in depth; edge
redaction here reduces what crosses the cluster boundary.
