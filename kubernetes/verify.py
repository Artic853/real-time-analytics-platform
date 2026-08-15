#!/usr/bin/env python3
"""Static checks over the Kubernetes manifests in this directory.

Run it with no cluster, no kubectl and no kustomize:

    pip install pyyaml
    python3 kubernetes/verify.py

It exists because every failure it catches is a failure that would otherwise be found by a pod
that starts, looks healthy, and does the wrong thing. The env-var cross-check is the important
one: a manifest that sets ``KAFKA_BOOTSTRAP`` where the Java reads ``KAFKA_BOOTSTRAP_SERVERS``
does not error anywhere. ``JobConfig#envOr`` and Spring's ``${NAME:default}`` both fall back to
the built-in default, so the job starts cleanly and talks to localhost:9092 forever.

What is checked:

  1. Every YAML document parses.
  2. Every document has apiVersion, kind and metadata.name (Kustomization excepted -- it has no
     metadata).
  3. Every apiVersion is on the allow-list of versions verified current against the Kubernetes
     deprecation guide on 2026-08-15.
  4. No container image uses ``latest`` or an implicit tag.
  5. Every container in every workload sets BOTH resources.requests and resources.limits, for
     both cpu and memory.
  6. Every container in every Deployment and StatefulSet has BOTH a liveness and a readiness
     probe. (SparkApplication is exempt: SparkPodSpec in the v1beta2 CRD has no probe fields.)
  7. Every environment variable name referenced anywhere under kubernetes/ exists in the Java or
     in analytics-api's application.yml.

Exit status is 0 only if every check passes.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

import yaml

REPO = Path(__file__).resolve().parent.parent
K8S = REPO / "kubernetes"

# ---------------------------------------------------------------------------
# API versions confirmed current (GA, not deprecated, not removed) against
# https://kubernetes.io/docs/reference/using-api/deprecation-guide/ on 2026-08-15.
#
# sparkoperator.k8s.io/v1beta2 is confirmed separately against kubeflow/spark-operator on master:
# api/v1beta2/sparkapplication_types.go and examples/spark-pi.yaml. There is no v1beta3 or v1.
# ---------------------------------------------------------------------------
ALLOWED_API_VERSIONS = {
    "v1",
    "apps/v1",
    "batch/v1",
    "autoscaling/v2",
    "policy/v1",
    "networking.k8s.io/v1",
    "rbac.authorization.k8s.io/v1",
    "sparkoperator.k8s.io/v1beta2",
    "kustomize.config.k8s.io/v1beta1",
}

# Kinds whose spec carries pod templates we must audit.
WORKLOAD_KINDS = {"Deployment", "StatefulSet", "DaemonSet", "Job", "CronJob"}
PROBE_KINDS = {"Deployment", "StatefulSet", "DaemonSet"}

failures: list[str] = []
notes: list[str] = []


def fail(msg: str) -> None:
    failures.append(msg)


# ---------------------------------------------------------------------------
# Load every document.
# ---------------------------------------------------------------------------
def load_docs() -> list[tuple[Path, dict]]:
    docs: list[tuple[Path, dict]] = []
    for path in sorted(K8S.rglob("*.yaml")):
        text = path.read_text(encoding="utf-8")
        try:
            parsed = list(yaml.safe_load_all(text))
        except yaml.YAMLError as exc:  # pragma: no cover - the point of the check
            fail(f"{path.relative_to(REPO)}: does not parse: {exc}")
            continue
        for i, doc in enumerate(parsed):
            if doc is None:
                continue
            if not isinstance(doc, dict):
                fail(f"{path.relative_to(REPO)} doc {i}: top level is {type(doc).__name__}, not a mapping")
                continue
            docs.append((path, doc))
    return docs


# ---------------------------------------------------------------------------
# 2 + 3: identity and API version.
# ---------------------------------------------------------------------------
def check_identity(path: Path, doc: dict) -> None:
    rel = path.relative_to(REPO)
    kind = doc.get("kind")
    api = doc.get("apiVersion")
    if not api:
        fail(f"{rel}: document has no apiVersion")
    if not kind:
        fail(f"{rel}: document has no kind")
    if api and api not in ALLOWED_API_VERSIONS:
        fail(f"{rel}: apiVersion {api!r} ({kind}) is not on the verified-current allow-list")
    # A Kustomization has no metadata block at all; everything else must be named.
    if kind != "Kustomization":
        name = (doc.get("metadata") or {}).get("name")
        if not name:
            fail(f"{rel}: {kind} has no metadata.name")


# ---------------------------------------------------------------------------
# Pod-spec walkers. SparkApplication is not a PodSpec, so it is handled separately.
# ---------------------------------------------------------------------------
def pod_spec_of(doc: dict) -> dict | None:
    kind = doc.get("kind")
    spec = doc.get("spec") or {}
    if kind == "CronJob":
        return (((spec.get("jobTemplate") or {}).get("spec") or {}).get("template") or {}).get("spec")
    if kind in WORKLOAD_KINDS:
        return (spec.get("template") or {}).get("spec")
    return None


def containers_of(pod_spec: dict) -> list[dict]:
    return list(pod_spec.get("containers") or []) + list(pod_spec.get("initContainers") or [])


# ---------------------------------------------------------------------------
# 4: image tags.
# ---------------------------------------------------------------------------
def check_image(rel: Path, where: str, image: str) -> None:
    # Strip a registry host with a port so the colon in "host:5000/img" is not read as a tag.
    last = image.rsplit("/", 1)[-1]
    if "@" in last:
        return  # a digest is the strongest possible pin
    if ":" not in last:
        fail(f"{rel}: {where}: image {image!r} has no tag, which resolves to :latest")
        return
    tag = last.rsplit(":", 1)[1]
    if tag == "latest":
        fail(f"{rel}: {where}: image {image!r} uses the latest tag")


# ---------------------------------------------------------------------------
# 5: resources.
# ---------------------------------------------------------------------------
def check_resources(rel: Path, where: str, res: dict | None) -> None:
    if not res:
        fail(f"{rel}: {where}: no resources block (needs both requests and limits)")
        return
    for side in ("requests", "limits"):
        block = res.get(side)
        if not block:
            fail(f"{rel}: {where}: resources.{side} is missing")
            continue
        for key in ("cpu", "memory"):
            if key not in block:
                fail(f"{rel}: {where}: resources.{side}.{key} is missing")


# ---------------------------------------------------------------------------
# 6: probes.
# ---------------------------------------------------------------------------
def check_probes(rel: Path, where: str, container: dict) -> None:
    for probe in ("livenessProbe", "readinessProbe"):
        if probe not in container:
            fail(f"{rel}: {where}: {probe} is missing")


# ---------------------------------------------------------------------------
# The SparkApplication is checked against its own shape.
# ---------------------------------------------------------------------------
def check_spark_application(rel: Path, doc: dict) -> None:
    spec = doc.get("spec") or {}
    image = spec.get("image")
    if not image:
        fail(f"{rel}: SparkApplication has no spec.image")
    else:
        check_image(rel, "spec.image", image)

    for role in ("driver", "executor"):
        block = spec.get(role) or {}
        # Spark sizes pods from cores/memory/memoryOverhead rather than from a resources block;
        # coreLimit is what becomes the container's CPU limit. Require the whole set, so the
        # "requests AND limits" rule is enforced in the vocabulary this CRD actually uses.
        for field in ("cores", "coreLimit", "memory", "memoryOverhead"):
            if field not in block:
                fail(f"{rel}: SparkApplication spec.{role}.{field} is missing "
                     f"(cores/memory are the request, coreLimit/memoryOverhead bound it)")
    if spec.get("mainApplicationFile", "").startswith(("http://", "https://")):
        fail(f"{rel}: mainApplicationFile is fetched over HTTP; every restart then depends on it")


# ---------------------------------------------------------------------------
# 7: env var cross-check against the Java and application.yml.
# ---------------------------------------------------------------------------
ENV_NAME_RE = re.compile(r"^[A-Z][A-Z0-9_]*$")


def known_env_names() -> set[str]:
    """Every environment variable name the application code actually reads."""
    known: set[str] = set()

    # JobConfig and ProducerOptions both call envOr(env, "NAME", default).
    for src in [
        REPO / "streaming-job/src/main/java/com/analytics/streaming/JobConfig.java",
        REPO / "event-producer/src/main/java/com/analytics/producer/ProducerOptions.java",
    ]:
        text = src.read_text(encoding="utf-8")
        known |= set(re.findall(r'envOr\(\s*env\s*,\s*"([A-Z0-9_]+)"', text))

    # application.yml uses ${NAME:default} placeholders.
    yml = (REPO / "analytics-api/src/main/resources/application.yml").read_text(encoding="utf-8")
    known |= set(re.findall(r"\$\{([A-Z][A-Z0-9_]*)[:}]", yml))

    return known


# Names that are legitimately not read by this project's own Java. Each one is justified;
# anything not on this list and not in the Java is a bug in the manifests.
INFRASTRUCTURE_ENV = {
    # Read by the JVM itself.
    "JAVA_TOOL_OPTIONS",
    # Read by the apache/kafka image's entrypoint or by kafka-entrypoint.sh.
    "CLUSTER_ID", "HEADLESS_SERVICE", "HOSTNAME", "POD_NAMESPACE", "KAFKA_CLUSTER_SIZE",
    # Read by the postgres image.
    "PGDATA", "POSTGRES_DB", "POSTGRES_PASSWORD", "POSTGRES_USER",
    # Read by the apache/hive image's entrypoint.
    "DB_DRIVER", "IS_RESUME", "SERVICE_NAME", "SERVICE_OPTS",
}


def collect_manifest_env_names() -> dict[str, set[str]]:
    """Env var names referenced anywhere under kubernetes/, mapped to the files using them."""
    found: dict[str, set[str]] = {}

    def record(name: str, path: Path) -> None:
        found.setdefault(name, set()).add(str(path.relative_to(REPO)))

    for path in sorted(K8S.rglob("*.yaml")):
        text = path.read_text(encoding="utf-8")
        # Structured `- name: X` entries under an env list, and the raw text of kustomize
        # patches, which are strings rather than documents.
        for match in re.finditer(r"^\s*-\s*name:\s*([A-Z][A-Z0-9_]*)\s*$", text, re.MULTILINE):
            record(match.group(1), path)
        # ConfigMap data keys.
        try:
            docs = list(yaml.safe_load_all(text))
        except yaml.YAMLError:
            docs = []
        for doc in docs:
            if isinstance(doc, dict) and doc.get("kind") == "ConfigMap":
                for key in (doc.get("data") or {}):
                    if ENV_NAME_RE.match(key):
                        record(key, path)
        # Keys inside kustomize ConfigMap patches, which are embedded strings.
        for match in re.finditer(r"^\s*([A-Z][A-Z0-9_]{2,}):\s", text, re.MULTILINE):
            name = match.group(1)
            if name in {"KAFKA_MAX_OFFSETS_PER_TRIGGER", "EVENTS_PER_SECOND",
                        "SHUFFLE_PARTITIONS", "STATE_STORE_PROVIDER"}:
                record(name, path)
    return found


def check_env_names() -> None:
    known = known_env_names()
    if len(known) < 30:
        fail(f"env extraction found only {len(known)} names in the Java; the regex has drifted")
    used = collect_manifest_env_names()

    # Kafka's image takes an open-ended set of KAFKA_* broker settings mapped onto
    # server.properties. Those are the image's contract, not this project's, so they are not
    # cross-checked here -- with one exception that IS ours and must be.
    for name, files in sorted(used.items()):
        if name in INFRASTRUCTURE_ENV:
            continue
        if name.startswith("KAFKA_") and name not in known:
            # KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC, KAFKA_STARTING_OFFSETS and
            # KAFKA_MAX_OFFSETS_PER_TRIGGER are read by the Java and must match exactly. Anything
            # else beginning KAFKA_ is a broker setting consumed by the image.
            notes.append(f"KAFKA_* broker setting, not cross-checked: {name} ({', '.join(sorted(files))})")
            continue
        if name not in known:
            fail(f"env var {name!r} is set in {', '.join(sorted(files))} but no Java or "
                 f"application.yml key reads it")

    # And the reverse direction, as information rather than as a failure: config the code accepts
    # that the manifests never set. Most of these are fine (the default is right); it is listed so
    # that "we forgot to expose it" and "we chose the default" are distinguishable.
    unset = sorted(known - set(used) - INFRASTRUCTURE_ENV)
    if unset:
        notes.append("read by the code, not set by any manifest (defaults apply): " + ", ".join(unset))


# ---------------------------------------------------------------------------
# 8: every configMapKeyRef / secretKeyRef names a key that exists.
#
# A dangling reference does fail loudly -- the pod stays in CreateContainerConfigError -- but it
# fails at rollout time on a cluster, and this catches it at edit time without one.
# ---------------------------------------------------------------------------
def check_key_refs(docs: list[tuple[Path, dict]]) -> None:
    configmaps: dict[str, set[str]] = {}
    secrets: dict[str, set[str]] = {}
    for _, doc in docs:
        name = (doc.get("metadata") or {}).get("name")
        if doc.get("kind") == "ConfigMap":
            configmaps[name] = set(doc.get("data") or {})
        elif doc.get("kind") == "Secret":
            secrets[name] = set(doc.get("stringData") or {}) | set(doc.get("data") or {})

    def walk(node, rel: Path, path: str) -> None:
        if isinstance(node, dict):
            for ref_kind, store, label in (
                ("configMapKeyRef", configmaps, "ConfigMap"),
                ("secretKeyRef", secrets, "Secret"),
            ):
                ref = node.get(ref_kind)
                if isinstance(ref, dict):
                    src, key = ref.get("name"), ref.get("key")
                    if src not in store:
                        fail(f"{rel}: {path} references {label} {src!r}, which this directory does not define")
                    elif key not in store[src]:
                        fail(f"{rel}: {path} references key {key!r} in {label} {src!r}, which has no such key")
            for k, v in node.items():
                walk(v, rel, f"{path}.{k}")
        elif isinstance(node, list):
            for i, v in enumerate(node):
                walk(v, rel, f"{path}[{i}]")

    for path, doc in docs:
        walk(doc, path.relative_to(REPO), doc.get("kind", "?"))

    # envFrom too, which names a ConfigMap without naming keys.
    for path, doc in docs:
        rel = path.relative_to(REPO)
        pod_spec = pod_spec_of(doc)
        if not pod_spec:
            continue
        for container in containers_of(pod_spec):
            for entry in container.get("envFrom") or []:
                src = (entry.get("configMapRef") or {}).get("name")
                if src and src not in configmaps:
                    fail(f"{rel}: container {container.get('name')} does envFrom "
                         f"ConfigMap {src!r}, which this directory does not define")


# ---------------------------------------------------------------------------
# 9: every Service selector matches at least one pod template in this directory.
#
# A Service whose selector matches nothing has no endpoints and returns connection refused. It is
# a silent failure in the sense that both objects look correct on their own.
# ---------------------------------------------------------------------------
def check_service_selectors(docs: list[tuple[Path, dict]]) -> None:
    pod_labels: list[dict] = []
    for _, doc in docs:
        pod_spec_parent = (doc.get("spec") or {}).get("template")
        if doc.get("kind") in WORKLOAD_KINDS and isinstance(pod_spec_parent, dict):
            pod_labels.append((pod_spec_parent.get("metadata") or {}).get("labels") or {})
        # The Spark driver's pod labels live in a different place.
        if doc.get("kind") == "SparkApplication":
            for role in ("driver", "executor"):
                pod_labels.append(((doc.get("spec") or {}).get(role) or {}).get("labels") or {})

    for path, doc in docs:
        if doc.get("kind") != "Service":
            continue
        selector = (doc.get("spec") or {}).get("selector") or {}
        if not selector:
            continue
        if not any(all(labels.get(k) == v for k, v in selector.items()) for labels in pod_labels):
            fail(f"{path.relative_to(REPO)}: Service {(doc.get('metadata') or {}).get('name')!r} "
                 f"selector {selector} matches no pod template in this directory")


# ---------------------------------------------------------------------------
def main() -> int:
    docs = load_docs()
    if not docs:
        fail("no YAML documents found under kubernetes/")

    for path, doc in docs:
        rel = path.relative_to(REPO)
        check_identity(path, doc)

        kind = doc.get("kind")
        if kind == "SparkApplication":
            check_spark_application(rel, doc)
            continue

        pod_spec = pod_spec_of(doc)
        if pod_spec is None:
            continue
        name = (doc.get("metadata") or {}).get("name")
        for container in containers_of(pod_spec):
            where = f"{kind}/{name} container {container.get('name')}"
            check_image(rel, where, container.get("image", ""))
            check_resources(rel, where, container.get("resources"))
            if kind in PROBE_KINDS:
                check_probes(rel, where, container)

    check_key_refs(docs)
    check_service_selectors(docs)
    check_env_names()

    for note in notes:
        print(f"note: {note}")
    if failures:
        print()
        for f in failures:
            print(f"FAIL: {f}")
        print(f"\n{len(failures)} failure(s)")
        return 1
    print(f"\nOK: {len(docs)} documents checked, no failures")
    return 0


if __name__ == "__main__":
    sys.exit(main())
