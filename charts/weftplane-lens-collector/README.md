# weftplane-lens-collector chart

Chart version `1.0.3`. User-cluster edge collector DaemonSet for T2/T3
topologies (design-lens §3.1): each node runs `otel/opentelemetry-collector-contrib`,
receives agent OTLP on 4317/4318, redacts credential shapes at the edge, batches,
and forwards OTLP/HTTP to `lens-ingest` with a `file_storage` queue (an
unprivileged `emptyDir` by default; node-local `hostPath` persistence is
opt-in). It is outbound-only and has no Kubernetes API access
(`automountServiceAccountToken: false`, no RBAC). The collector and busybox
images are pinned by digest by default.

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
variable, `LENS_INGEST_TOKEN`, via `secretKeyRef`. The destination Lens must have
OTLP enabled (`/v1/traces` mounted when OTLP bindings are configured).

### Storage: safe emptyDir default, opt-in hostPath

By default the queue lives in an `emptyDir` volume (`storage.type=emptyDir`,
optional `storage.emptyDir.sizeLimit`): no hostPath, no privileged initContainer,
and compatible with the restricted Pod Security Standard. The queue is lost when
the pod is rescheduled (the collector re-creates it and retries in-flight
batches).

For node-local persistence across restarts, opt into the hostPath backend:

```yaml
storage:
  type: hostPath
  path: /var/lib/weftplane-lens-collector
```

`DirectoryOrCreate` creates that path `root:root` mode `0755` when absent, which
UID 10001 cannot write. Choose one of:

1. **Pre-create on every node (recommended; no root initContainer):**

   ```sh
   sudo install -d -o 10001 -g 10001 -m 0750 /var/lib/weftplane-lens-collector
   ```

   Leave `storage.initContainer.enabled=false` (the default).

2. **Enable the root `storage-init` initContainer explicitly:**

   ```yaml
   storage:
     type: hostPath
     initContainer:
       enabled: true
   ```

   It runs the digest-pinned busybox image as root (capabilities `CHOWN` and
   `FOWNER` only, `allowPrivilegeEscalation: false`, read-only root filesystem)
   and runs `chmod 0750` / `chown 10001:10001` on the mounted storage path before
   the collector starts. `storage.initContainer.enabled=true` with
   `storage.type=emptyDir` fails the render.

### Images and digests

The default collector image is `otel/opentelemetry-collector-contrib:0.115.1` and
the busybox init image is `busybox:1.36.1`, both pinned by digest
(`image.digest` and `storage.initContainer.image.digest`, resolved with
`docker buildx imagetools inspect` and `DOCKER_DEFAULT_PLATFORM` unset). When a
digest is set the image renders `repository@digest` (tag ignored); a malformed
digest fails the render. Clear the digest to fall back to the tag, e.g.
`--set image.digest="" --set image.tag=0.115.1`. For air-gapped installs mirror
the images and set `image.repository` / `image.digest` (and the busybox image
digest) to the mirrored values.

For node-local scraping, enable host ports (`hostPort.enabled=true`); otherwise
send agents to the chart's Service (`<release>-weftplane-lens-collector:4317`
for gRPC, `:4318` for HTTP).

## Values

| Key | Default | Description |
| --- | --- | --- |
| `image.repository` | `otel/opentelemetry-collector-contrib` | Collector image repository. |
| `image.tag` | `0.115.1` | Collector image tag (ignored when `image.digest` is set). |
| `image.digest` | `sha256:d2da12c4…` | Pinned multi-arch digest for `0.115.1`; renders `repository@digest`. A malformed digest fails the render; set `""` to use the tag. |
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
| `storage.type` | `emptyDir` | Queue backend: `emptyDir` (safe default, no hostPath/root init) or `hostPath` (opt-in node-local persistence). |
| `storage.emptyDir.sizeLimit` | `""` | Optional `emptyDir` size limit when `storage.type=emptyDir`. |
| `storage.path` | `/var/lib/weftplane-lens-collector` | Node host path used only when `storage.type=hostPath`; must be writable by UID 10001 (or override `securityContext`). |
| `storage.hostPath.type` | `DirectoryOrCreate` | `hostPath.type` when `storage.type=hostPath`. |
| `storage.initContainer.enabled` | `false` | Opt-in root `storage-init` initContainer (only valid with `storage.type=hostPath`) to `chmod 0750`/`chown` `storage.path` to the collector UID/GID. Pairing `true` with `emptyDir` fails the render. |
| `storage.initContainer.image.repository` | `busybox` | Image for the storage-init initContainer (must exist in air-gapped registries/mirrors). |
| `storage.initContainer.image.tag` | `1.36.1` | Tag for the storage-init image (ignored when digest is set). |
| `storage.initContainer.image.digest` | `sha256:73aaf090…` | Pinned multi-arch digest for `busybox:1.36.1`; renders `repository@digest`. A malformed digest fails the render; set `""` to use the tag. |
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
- **exporters:** `otlphttp` with `Authorization: Bearer ${env:LENS_INGEST_TOKEN}`, gzip, `file_storage` sending queue, and retry-on-failure.
- **extensions:** `health_check` and `file_storage` (queue under `/var/lib/otelcol/storage`; backed by `emptyDir` by default, or the `storage.path` hostPath when `storage.type=hostPath`).
- **network policy:** default-deny ingress/egress; ingress permits OTLP receivers (4317/4318) and optional health/metrics peers, egress permits cluster DNS and TCP to the `lens.endpoint` port (default derived from the URL scheme: 80/http, 443/https, or an explicit port).

Lens re-applies its own full redaction ruleset as defense in depth; edge
redaction here reduces what crosses the cluster boundary.
