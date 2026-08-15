# Kubernetes deployment

Manifests for the whole stack: Kafka, Redis, the Hive metastore and HiveServer2, the Spark
Structured Streaming job, the API, and the load generator.

**None of this has been applied to a cluster.** No cluster was available in the environment these
manifests were written in. Every YAML document parses, every image tag was confirmed to exist
against the Docker Hub tag API, every `apiVersion` was confirmed current against the Kubernetes
deprecation guide, and `verify.py` asserts the structural rules below — but "the manifests are
well-formed and internally consistent" is a much weaker claim than "the stack comes up", and this
directory only supports the first one. Read [Known unknowns](#known-unknowns) before you start
debugging something, because several of the things most likely to break are already listed there.

Last verified: 2026-08-15.

---

## Contents

| File | What is in it |
|---|---|
| `base/namespace.yaml` | The `rt-analytics` namespace and its Pod Security Admission labels |
| `base/rbac.yaml` | Service accounts; the Role the Spark driver needs to create executor pods |
| `base/configmap.yaml` | Four ConfigMaps: shared endpoints, and one per deployable |
| `base/secret.yaml` | Secret **template**. Placeholder values only |
| `base/networkpolicy.yaml` | Default-deny ingress, then per-service allows |
| `base/kafka.yaml` | KRaft StatefulSet, headless + bootstrap Services, per-pod startup shim |
| `base/redis.yaml` | Redis StatefulSet and Service |
| `base/hive.yaml` | Warehouse PVC, Postgres, schema-init Job, Metastore, HiveServer2 |
| `base/streaming-job.yaml` | Checkpoint PVC and the `SparkApplication` |
| `base/analytics-api.yaml` | Deployment, Service, HPA, PodDisruptionBudget |
| `base/event-producer.yaml` | Deployment |
| `base/kustomization.yaml` | Base layer. Not applied directly |
| `overlays/local/` | kind / minikube: one node, RWO volumes, one replica of everything |
| `overlays/cloud/` | Multi-node: three brokers, RWX volumes, registry images, anti-affinity |
| `verify.py` | Static checks. No cluster, no kubectl, no kustomize needed |

---

## Prerequisites

Two cluster-scoped components are **not** installed by these manifests, deliberately. Both are
shared infrastructure; bundling somebody else's operator into an application's manifests is how a
cluster ends up with two copies of it.

**1. The Kubeflow Spark Operator.** Installs the `SparkApplication` CRD.

```bash
helm repo add spark-operator https://kubeflow.github.io/spark-operator
helm install spark-operator spark-operator/spark-operator \
  --namespace spark-operator --create-namespace \
  --set 'spark.jobNamespaces={rt-analytics}'
```

`spark.jobNamespaces` matters: by default the operator watches every namespace, and a
`SparkApplication` in a namespace it is not watching sits there with no status and no events,
which looks exactly like a broken CRD.

Without the CRD, `apply -k` fails with `no matches for kind "SparkApplication"`. That is the
correct error and needs no other diagnosis.

**2. metrics-server.** The `analytics-api` HPA reads CPU and memory from it.

```bash
kubectl apply -f https://github.com/kubernetes-sigs/metrics-server/releases/latest/download/components.yaml
```

Without it the HPA reports `<unknown>/70%` indefinitely and never scales. It does not error; it
just does nothing. On kind you additionally need `--kubelet-insecure-tls` on the deployment, because
the kubelet serving certificates are self-signed.

---

## Building the images

There is no registry in the local flow. Build, then load into the cluster's node.

```bash
# From the repository root. The build context is the root for all three, because every module
# depends on `common` and Maven needs the reactor.
docker build -f analytics-api/Dockerfile   -t rt-analytics/analytics-api:1.0.0-local   .
docker build -f event-producer/Dockerfile  -t rt-analytics/event-producer:1.0.0-local  .
docker build -f streaming-job/Dockerfile   -t rt-analytics/streaming-job:1.0.0-local   .

# kind
kind load docker-image rt-analytics/analytics-api:1.0.0-local
kind load docker-image rt-analytics/event-producer:1.0.0-local
kind load docker-image rt-analytics/streaming-job:1.0.0-local

# minikube: build directly into the node's daemon instead
#   eval $(minikube docker-env)   and then the docker build commands above
```

The tags end in `-local` because `overlays/local` sets that tag and `imagePullPolicy: IfNotPresent`.
An image that is present on the node and a pull policy of `Always` produces `ErrImagePull` on an
image that is sitting right there.

---

## Applying

```bash
kubectl apply -k kubernetes/overlays/local
```

That is the whole command. **Do not apply `base/` directly** — it asks for `ReadWriteMany` volumes,
which no single-node provisioner offers, and the result is pods stuck `Pending` on unbound PVCs
with no obvious cause.

### There is no apply order, and that is the point

`kubectl` sorts by kind, and nothing in Kubernetes waits for anything else. The stack converges
because each component retries, not because it is sequenced:

| Component | What it does while its dependency is missing |
|---|---|
| `hive-metastore-db` | Comes up first; depends on nothing |
| `hive-schema-init` | Polls Postgres on `/dev/tcp` for up to 5 minutes, then runs `schematool` |
| `hive-metastore` | `CrashLoopBackOff` until the schema exists. This is expected, not a fault |
| `hive-server2` | Not ready until the metastore answers; readiness keeps it out of the Service |
| `kafka` | Depends on nothing; forms its own single-node quorum |
| `redis` | Depends on nothing |
| `analytics-api` | Starts, reports `DEGRADED`, serves the dashboard with empty panels |
| `streaming-job` | Operator retries submission every 60s (`onSubmissionFailureRetryInterval`) |
| `event-producer` | Kafka client retries `bootstrap.servers` internally, forever |

The visible consequence: **for the first two to five minutes the namespace looks broken.** Pods
restarting, `0/1 Ready`, the API returning `DEGRADED`. That is convergence, not failure. Give it
five minutes before diagnosing anything.

If you would rather watch it in order:

```bash
kubectl -n rt-analytics get pods -w
kubectl -n rt-analytics wait --for=condition=ready pod -l app.kubernetes.io/name=kafka --timeout=300s
kubectl -n rt-analytics wait --for=condition=complete job/hive-schema-init --timeout=300s
kubectl -n rt-analytics get sparkapplication streaming-job -o jsonpath='{.status.applicationState.state}'
```

### Reaching the dashboard

```bash
kubectl -n rt-analytics port-forward svc/analytics-api 8082:8082
# then http://localhost:8082/
```

No Ingress and no LoadBalancer is provided. Both are cluster-specific (ingress class names,
annotations, certificate issuers, DNS), and a guessed Ingress is worse than none: it applies
cleanly and routes nowhere. The API listens on **8082**, not 8080 — 8080 and 8081 belong to the
Spark master and worker UIs in `docker-compose.yml`, and the port is kept identical across compose,
the image's `EXPOSE`, the probes and the Service so there is one number to change.

### The Spark driver UI

```bash
kubectl -n rt-analytics port-forward svc/streaming-job-ui-svc 4040:4040
# UI                 http://localhost:4040/
# Prometheus metrics http://localhost:4040/metrics/prometheus
```

The operator creates that Service; this directory does not define it.

---

## Tearing down

```bash
kubectl delete -k kubernetes/overlays/local
```

**That does not delete your data.** PVCs created from a StatefulSet's `volumeClaimTemplates`
(Kafka's `data-kafka-0`, Redis's `data-redis-0`, Postgres's `pgdata-hive-metastore-db-0`) are
deliberately *not* garbage-collected when the StatefulSet goes away — that is Kubernetes protecting
you from a `kubectl delete` that silently destroys a database. Standalone PVCs (`warehouse`,
`spark-checkpoints`) are deleted, because they are named in the kustomization.

To remove everything including the retained volumes:

```bash
kubectl delete -k kubernetes/overlays/local
kubectl -n rt-analytics delete pvc --all
kubectl delete namespace rt-analytics
```

Deleting the namespace alone is sufficient and is faster, but it will hang if a finalizer is stuck;
`delete -k` first gives you a clearer failure if something does not go away.

**Before you delete the checkpoint PVC**, read the checkpoint section of
[`../docs/RUNBOOK.md`](../docs/RUNBOOK.md). It is not a cache. Deleting it re-enables duplicate
writes to the Hive archive, because the Hive sink's per-batch commit markers live inside it.

---

## Verifying without a cluster

```bash
pip install pyyaml
python3 kubernetes/verify.py
```

Nine checks, all of which fail the exit code:

1. Every YAML document parses.
2. Every document has `apiVersion`, `kind` and `metadata.name`.
3. Every `apiVersion` is on an allow-list of versions verified current against the deprecation
   guide.
4. No container image uses `latest` or an implicit tag.
5. Every container sets **both** `resources.requests` and `resources.limits`, for cpu and memory.
6. Every container in a Deployment or StatefulSet has **both** a liveness and a readiness probe.
7. Every `configMapKeyRef` and `secretKeyRef` names a key that exists.
8. Every Service selector matches at least one pod template.
9. Every environment variable set anywhere here is read by name somewhere in the Java or in
   `application.yml`.

Check 9 is the one that earns its keep. `JobConfig#envOr` and Spring's `${NAME:default}` both fall
back to a built-in default when a variable is absent, so setting `KAFKA_BOOTSTRAP` where the code
reads `KAFKA_BOOTSTRAP_SERVERS` produces a job that starts cleanly, reports healthy, and connects
to `localhost:9092` forever. Nothing logs an error. The check parses the actual `envOr(env, "...")`
call sites and the actual `${...}` placeholders rather than a hand-maintained list, so it cannot
drift from the code.

Also worth running, if you have the tools:

```bash
kustomize build kubernetes/overlays/local | kubectl apply --dry-run=client -f -
kubectl apply -k kubernetes/overlays/local --dry-run=server   # needs a cluster; validates against the real schemas
```

`--dry-run=server` is the one that would have caught anything `verify.py` cannot: field names the
API server rejects, CRD schema violations, admission webhook objections. It has not been run.

---

## Decisions worth defending

### Kafka: a hand-rolled StatefulSet, and why you should replace it with Strimzi

The StatefulSet in `base/kafka.yaml` runs Kafka in KRaft mode with no Zookeeper, derives each
broker's node id from its pod ordinal, and builds the controller quorum voter list from a replica
count. It works for one broker and is written to work for three.

It is still the wrong way to run Kafka in production, and the gap is not about polish:

- **Rolling restarts do not respect in-sync replicas.** `kubectl rollout restart` walks the
  ordinals and waits for pod readiness. A broker is Ready as soon as it answers a metadata request,
  which is long before its partitions have caught up. With `min.insync.replicas=2` a three-broker
  roll can take the second broker down while the first is still under-replicated. The
  PodDisruptionBudget in `overlays/cloud` narrows that window and does not close it.
- **Scale-out does not rebalance.** `replicas: 4` gives you an idle broker; Kafka does not move
  partitions on its own.
- **Scale-in loses data.** Removing a broker that still leads partitions loses them.
- **The KRaft quorum is static.** `KAFKA_CLUSTER_SIZE` and `replicas` must be changed together, and
  changing the controller count on a live cluster is a procedure, not a field edit.
- No TLS, no SASL, no topic or user management as resources, no certificate rotation.

Strimzi does all of it, its KRaft support is the supported path, and `Kafka`/`KafkaNodePool`/
`KafkaTopic`/`KafkaUser` are a better interface than a StatefulSet plus a shell script.

So why is the StatefulSet here at all? Because a repository that says "run this" should have
something you can actually run, and because one `kubectl apply -k` that stands the whole stack up
is worth more for reading and for a demo than a page telling you to go install an operator first.
The recommendation is: **local and demo — this file; anything else — Strimzi, and delete this file
from the kustomization.** That is a real trade-off consciously made, not an oversight.

### The Spark job is a `SparkApplication`, not a Deployment

`sparkoperator.k8s.io/v1beta2`, verified on 2026-08-15 against `kubeflow/spark-operator` on
`master` (`api/v1beta2/sparkapplication_types.go`, `examples/spark-pi.yaml`). There is no `v1beta3`
and no `v1`; the group has not moved. Worth stating plainly because "v1beta2 is stale" is a common
assumption and it is wrong — what *is* stale in older material is the pre-donation
`GoogleCloudPlatform/spark-on-k8s-operator` repository path and its `v1beta1` API.

A Spark driver is not a Deployment. It creates and destroys executor pods, it owns a checkpoint
whose lifecycle is not the pod's, and restarting it is not the same operation as replacing it. The
operator models that; a Deployment does not.

Note there are no probes on the driver or executors. That is not an omission: `SparkPodSpec` in the
v1beta2 CRD has no probe fields, and the driver's health is not a pod-level question anyway. What
needs alerting on is streaming query progress — a metric, not a probe. `verify.py` exempts
`SparkApplication` from the probe rule and checks its `cores`/`coreLimit`/`memory`/`memoryOverhead`
instead, which is the vocabulary this CRD uses for the same "requests and limits" idea.

### Prometheus via `PrometheusServlet`, not the JMX exporter

The operator's `monitoring.prometheus` block wants a `jmxExporterJar` path inside the image. The
plain `apache/spark` image does not ship one — which is exactly why the operator's own Prometheus
example uses a special `apache/spark:4.0.4-gcs-prometheus` variant rather than the base tag. Rather
than maintain a variant of a variant, `base/streaming-job.yaml` uses the sink Spark already has:
`PrometheusServlet` serves OpenMetrics on the driver UI port at `/metrics/prometheus`, and
`spark.ui.prometheus.enabled=true` puts executor metrics on the same endpoint. `prometheus` is
optional in `MonitoringSpec` (verified in the CRD's Go types), so omitting it is valid rather than
a missing field.

### The Kafka connector is baked into the image, not resolved at submit time

`spec.deps.packages` would become `--packages`, and Ivy would resolve from Maven Central inside the
driver pod on **every** start. For a job that is meant to run forever and to restart unattended,
that makes recovery depend on outbound internet and on Maven Central being up. The jars are copied
into `/opt/spark/jars` at image build time instead; see the comment block in
`streaming-job/Dockerfile`.

One detail from that: the image ships **kafka-clients 3.9.2**, not the 4.1.2 this project pins
elsewhere. 3.9.2 is what `spark-sql-kafka-0-10_2.13:4.2.0` declares and was compiled against, read
from its POM on Maven Central. The 4.1.2 pin belongs to `event-producer`, a different JVM. A 3.9
client talks to a 4.1 broker without trouble; a connector linked against the wrong client does not.

### Redis and Kafka have no authentication; the NetworkPolicy is the access control

Both run PLAINTEXT with no credentials. That is defensible for an in-cluster data plane and
indefensible if anything in the cluster can reach them, so `base/networkpolicy.yaml` is
default-deny with explicit per-service allows.

**It does nothing unless your CNI enforces NetworkPolicy.** kind's default (kindnet) does not:
the objects are accepted, appear in `kubectl get netpol`, and have no effect. Same for minikube's
default. Calico, Cilium and every managed offering do enforce them. Check before assuming:

```bash
kubectl -n rt-analytics get netpol
kubectl get pods -n kube-system -o name | grep -Ei 'calico|cilium|kindnet|weave'
```

On a local cluster, treat that file as documentation of intent.

### `DEGRADED` is why the API's probes look asymmetric

`livenessProbe` hits `/healthz`, which returns 200 whenever the process is serving HTTP at all.
`readinessProbe` hits `/actuator/health/readiness`, whose group is `readinessState` +
`hotMetrics` and which deliberately **excludes** `hive`.

So: Redis down or empty → out of the load balancer, because the live dashboard cannot be served.
HiveServer2 down → the pod stays in, reports `DEGRADED`, and serves the realtime half. Restarting
the API does not fix HiveServer2; it removes the component that was still working and still able to
tell a user what was wrong. See `docs/API.md`.

---

## Known unknowns

Everything below is a real risk, not a disclaimer. They are listed in roughly descending order of
how likely you are to hit them.

**1. Hive is the least verified part of this repository, and always has been.** `docs/VERSIONS.md`
says the metastore/HiveServer2 pair was never started and its environment-variable configuration is
unverified; `base/hive.yaml` is a translation of that unverified compose configuration into
Kubernetes, so it inherits every unknown and adds a few. `SERVICE_NAME`, `SERVICE_OPTS` and
`IS_RESUME` come from the image's documentation, not from a running pod.

One concrete discrepancy carried over: `docker-compose.yml` sets `IS_RESUME=true` (which tells the
entrypoint to *skip* schema initialisation) while its comment describes `-initSchema` running on
first boot. Those disagree and the compose stack has never been started, so which wins in practice
is unknown. Rather than carry the ambiguity across, schema creation here is a separate one-shot Job
and the metastore always runs with `IS_RESUME=true`. That is the better shape regardless — schema
migration is not something a long-running server should do on every start, silently, in parallel
with other replicas trying the same thing.

If Hive fights you, set `HIVE_ENABLED=false` in **both** `streaming-job-config` and
`analytics-api-config` and come back to it. The rest of the stack is designed for exactly that:
the hot path never touches Hive, and the API degrades rather than failing.

**2. Container uids are read from upstream Dockerfiles, not observed.** `runAsUser: 999` for Redis
and `runAsUser: 70` for Postgres are the documented uids in those images. Kafka and Hive get
`runAsNonRoot: true` with an `fsGroup` and no `runAsUser`, so the image's own `USER` applies. If a
Hive pod fails with `container has runAsNonRoot and image will run as root`, that assumption has
failed loudly — which is the intended outcome. The fix is to drop `runAsNonRoot` for that workload
and set the uid the image actually uses, having looked it up:

```bash
docker run --rm --entrypoint id apache/hive:4.2.0
```

**3. `hive-schema-init` is not idempotent.** `schematool -initSchema` fails if the schema already
exists, so the Job is *expected* to fail on a second run against an initialised database.
`ttlSecondsAfterFinished: 3600` cleans it up after an hour; within that hour, re-applying needs
`kubectl -n rt-analytics delete job hive-schema-init` first.

**4. The HiveServer2 readiness probe path is a guess.** `httpGet: /` on the 10002 web UI. It has
not been checked against a running HiveServer2. If it 404s, readiness never passes and the pod
stays out of its Service while being perfectly healthy.

**5. The metastore readiness probe is weaker than it looks.** A TCP check on a Thrift port passes
while the metastore's JDO connection to Postgres is broken — the exact failure it most needs to
catch. A real check issues `get_all_databases`, which needs a Thrift client the image does not
ship. `docs/RUNBOOK.md` says what to run by hand instead.

**6. `event-producer` has no meaningful readiness signal.** Its probes read `/proc/1/cmdline` and
check the JVM is still there. That catches a dead JVM in a live container and nothing else — a
producer that is running, connected and silently failing to publish passes. The correct fix is a
health endpoint in `EventProducerApp`, which is a change to the Java that this layer does not own.

**7. Resource requests and limits are reasoned, not measured.** Nothing has been profiled. Every
number here is a starting point sized against the shape of the workload, and the first thing a real
deployment should do is replace them with observed values. The same is true of
`KAFKA_MAX_OFFSETS_PER_TRIGGER`; `docs/RUNBOOK.md` explains how to pick it.

**8. `overlays/cloud` has never been applied to anything.** Its storage class names (`standard-rwo`,
`standard-rwx`) are GKE's. On EKS they are `gp3` and `efs-sc`; on AKS, `managed-csi` and
`azurefile-csi`. A wrong name leaves PVCs `Pending` forever with an event you have to go looking
for. Its image names point at a `ghcr.io` path nothing has been pushed to.
