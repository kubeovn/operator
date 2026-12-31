#!/usr/bin/env python3
"""Run a single Operator lifecycle on an isolated Docker-backed Kind cluster."""

import argparse
import fcntl
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parents[2]
BASE = ROOT / "dist" / "kind"
SCRIPTS = ROOT / "hack" / "e2e"

# Chart, placement and adoption each create their own Installation.
FLOWS = {
    "management": ["management", "blocked"],
    "blocked": ["blocked"],
    "install": ["install", "smoke", "admission", "network"],
    "upgrade": ["upgrade"],
    "placement": ["placement", "smoke"],
    "chart": ["chart", "smoke"],
    "adopt": ["adopt", "smoke", "network"],
    "adopt-edit": ["adopt-edit", "smoke"],
    "adopt-failure": ["adopt-failure"],
}
NODE_FLOWS = ("worker", "failover", "central-failure", "replace-offline")
for _suite in ("smoke", "admission", "network", "reconcile", "repair",
               "rollout", "central", "single", "replace", "uninstall", "tls", *NODE_FLOWS):
    FLOWS[_suite] = ["install", _suite]

NETWORK_IMAGE = "docker.io/rancher/mirrored-library-busybox:1.36.1"
NETWORK_FLOWS = {flow for flow, suites in FLOWS.items() if "network" in suites}
NETWORK_FLOWS.update(("adopt-edit", "upgrade", "repair", *NODE_FLOWS))

RANGES = {
    "ipv4": ("10.16.0.0/16", "10.96.0.0/12"),
    "ipv6": ("fd00:10:16::/56", "fd00:10:96::/112"),
}
RANGES["dual"] = tuple(",".join(pair) for pair in zip(*RANGES.values()))


def node_image():
    if "KIND_NODE_IMAGE" in os.environ:
        return os.environ["KIND_NODE_IMAGE"]
    # Direct Python invocations use the same default as the Make targets and CI.
    version = os.getenv("K8S_VERSION") or run("make", "-s", "kind-k8s-version", capture=True)
    return f"kindest/node:{version}"


def settings(suite):
    if suite not in FLOWS:
        raise ValueError(f"unknown KIND_SUITE {suite!r}")
    family = os.getenv("E2E_IP_FAMILY", "ipv4")
    if family not in RANGES:
        raise ValueError("E2E_IP_FAMILY must be ipv4, ipv6 or dual")
    small = suite in ("management", "blocked", "admission", "single", "worker", "failover")
    replicas = int(os.getenv("CENTRAL_REPLICAS", "1" if small else "3"))
    if replicas not in (1, 3):
        raise ValueError("CENTRAL_REPLICAS must be 1 or 3")
    if suite in ("single", "worker", "failover") and replicas != 1:
        raise ValueError(f"{suite} requires CENTRAL_REPLICAS=1")
    if suite in ("replace", "placement", "central-failure", "replace-offline") and replicas != 3:
        raise ValueError(f"{suite} requires CENTRAL_REPLICAS=3")
    minimum = max(replicas, {"single": 2, "replace": 4, "placement": 5, "repair": 2,
                             "worker": 3, "failover": 3, "central-failure": 4, "replace-offline": 4}.get(suite, 1))
    if "network" in FLOWS[suite]:
        minimum = max(minimum, 2)
    nodes = int(os.getenv("KIND_NODES", "6" if suite == "placement" else str(minimum)))
    if nodes < minimum:
        raise ValueError(f"{suite} requires KIND_NODES >= {minimum}")
    pod, service = RANGES[family]
    return dict(KIND_SUITE=suite, KIND_NODES=str(nodes), CENTRAL_REPLICAS=str(replicas),
                E2E_IP_FAMILY=family, KIND_POD_CIDR=pod, KIND_SERVICE_CIDR=service,
                KIND_NODE_IMAGE=node_image(),
                OPERATOR_IMAGE=os.getenv("OPERATOR_IMAGE", "kubeovn/operator:dev"),
                E2E_OPERATOR_NAMESPACE=os.getenv("E2E_OPERATOR_NAMESPACE", "kube-ovn-operator"),
                E2E_OPERAND_NAMESPACE=os.getenv("E2E_OPERAND_NAMESPACE", "kube-system"),
                E2E_OPERATOR_NAME="kube-ovn-operator",
                E2E_HELM_RELEASE=os.getenv("E2E_HELM_RELEASE", "kube-ovn"),
                E2E_HELM_NAMESPACE=os.getenv("E2E_HELM_NAMESPACE", "kube-system"),
                E2E_IMAGE_REGISTRY=os.getenv("E2E_IMAGE_REGISTRY", ""))


def run(*args, capture=False, env=None, stdin_text=None):
    result = subprocess.run(args, text=True, check=True, cwd=ROOT, env=env,
                            stdout=subprocess.PIPE if capture else None, input=stdin_text)
    return result.stdout.strip() if capture else None


class Cluster:
    def __init__(self, name):
        if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,46}[a-z0-9]|[a-z0-9]", name):
            raise ValueError("use a short DNS label for KIND_CLUSTER_NAME")
        self.name = name
        self.state = BASE / name
        if self.state.is_symlink():
            raise ValueError(f"refusing symlinked Kind state directory: {self.state}")
        self.record = self.state / "cluster.json"
        self.context = "kind-" + name
        self.config = self.state / "kubeconfig"
        self.created = False
        self.kubectl = ["kubectl", "--kubeconfig", str(self.config), "--context", self.context]
        os.environ.update(KIND_CLUSTER_NAME=name, KIND_STATE_DIR=str(self.state),
                          KUBECONFIG=str(self.config), E2E_CONTEXT=self.context,
                          KIND_EXPERIMENTAL_PROVIDER="docker",
                          E2E_INSTALLATION=str(self.state / "installation.json"),
                          E2E_CHART_VALUES=str(self.state / "values.json"),
                          E2E_CHART_PATH=str(ROOT / "charts/kube-ovn-operator"))
        os.environ.setdefault("E2E_TIMEOUT", "10m")

    def generate(self):
        self.state.mkdir(mode=0o700, exist_ok=True)
        run(sys.executable, SCRIPTS / "fixtures.py")
        print(f"Kind configuration: {self.state}", flush=True)

    def identity(self):
        return run("docker", "inspect", "--type", "container", "--format", "{{.Id}}",
                   self.name + "-control-plane", capture=True)

    def verify(self):
        # An unrelated cluster can reuse the same name after a manual rebuild.
        record = json.loads(self.record.read_text())
        if not record["id"] or self.identity() != record["id"]:
            raise ValueError(f"refusing to operate on a different cluster named {self.name}")
        return record

    def save(self, record):
        tmp = self.record.with_suffix(".tmp")
        tmp.write_text(json.dumps(record))
        tmp.replace(self.record)

    def create(self, profile):
        if self.record.exists() or self.name in run("kind", "get", "clusters", capture=True).splitlines():
            raise ValueError(f"cluster {self.name} already exists; use a different KIND_CLUSTER_NAME")
        self.generate()
        try:
            self.config.unlink()
        except FileNotFoundError:
            pass
        run("kind", "create", "cluster", "--name", self.name, "--image", profile["KIND_NODE_IMAGE"],
            "--config", self.state / "kind.json", "--kubeconfig", self.config)
        self.created = True
        identity = self.identity()
        if not identity:
            raise ValueError("Docker returned an empty Kind control-plane container ID")
        self.save(dict(id=identity, profile=profile, stage="init"))
        nodes = run("kind", "get", "nodes", "--name", self.name, capture=True).splitlines()
        if len(nodes) != int(profile["KIND_NODES"]):
            raise ValueError(f"unexpected Kind node inventory: {nodes}")
        if profile["KIND_SUITE"] in NODE_FLOWS:
            record = self.verify()
            record["workers"] = self.workers(nodes)
            self.save(record)
        # Nodes are NotReady by design until the primary CNI has been installed.
        for node in nodes:
            run(*self.kubectl, "wait", "--for=create", "node/" + node, "--timeout=120s")
        cp = self.name + "-control-plane"
        node = json.loads(run(*self.kubectl, "get", "node", cp, "-o", "json", capture=True))
        key = "node-role.kubernetes.io/control-plane"
        tainted = any(t["key"] == key and t["effect"] == "NoSchedule" for t in node["spec"].get("taints", []))
        # Make the default Operator tolerations necessary on the only available node.
        if profile["KIND_SUITE"] == "management" and len(nodes) == 1:
            if not tainted:
                run(*self.kubectl, "taint", "node", cp, key + ":NoSchedule")
        elif tainted:
            run(*self.kubectl, "taint", "node", cp, key + ":NoSchedule-")

    def workers(self, nodes):
        # Only hand the test immutable IDs of this session's Kind workers.
        # Never pass a Node name from the Kubernetes API to docker stop.
        rows = run("docker", "ps", "--no-trunc", "--filter", "label=io.x-k8s.kind.cluster=" + self.name,
                   "--filter", "label=io.x-k8s.kind.role=worker", "--format", "{{.Names}} {{.ID}}",
                   capture=True)
        workers = dict(row.split() for row in rows.splitlines())
        cp = self.name + "-control-plane"
        if cp not in nodes or set(workers) != set(nodes) - {cp} or not workers:
            raise ValueError("Kind worker containers do not match the cluster inventory")
        return workers

    def clean(self):
        if self.record.exists():
            self.verify()
        elif self.created:
            # Creation returned successfully, but the container ID was not
            # saved. The private kubeconfig still identifies this cluster.
            created_ca = self.cluster_ca(self.config)
            current_config = run("kind", "get", "kubeconfig", "--name", self.name, capture=True)
            if not created_ca or created_ca != self.cluster_ca("/dev/stdin", current_config):
                raise ValueError(f"refusing to operate on a different cluster named {self.name}")
        else:
            print(f"No managed Kind cluster recorded for {self.name}")
            return
        run("kind", "delete", "cluster", "--name", self.name, "--kubeconfig", self.config)
        shutil.rmtree(self.state)

    def cluster_ca(self, path, stdin_text=None):
        return run("kubectl", "--kubeconfig", str(path), "--context", self.context,
                   "config", "view", "--minify", "--raw",
                   "-o", "jsonpath={.clusters[0].cluster.certificate-authority-data}",
                   capture=True, stdin_text=stdin_text)

    def connect(self):
        record = self.verify()
        # Always use credentials obtained from this Kind node, including for
        # manual stages invoked in a different shell.
        config = run("kind", "get", "kubeconfig", "--name", self.name, capture=True)
        if not config:
            raise ValueError("Kind returned an empty kubeconfig")
        self.config.write_text(config + "\n")
        return record

    def prepare(self, action):
        record = self.connect()
        profile = record["profile"]
        suite = profile["KIND_SUITE"]
        if record["stage"] == "init" or action == "load":
            # These references can be supplied after init. Pin them when
            # loading so a later stage uses the same images in a new shell.
            if suite in NETWORK_FLOWS:
                profile["E2E_NETWORK_IMAGE"] = os.environ.setdefault("E2E_NETWORK_IMAGE", NETWORK_IMAGE)
            if suite == "upgrade":
                profile["E2E_UPGRADE_IMAGE"] = os.environ["E2E_UPGRADE_IMAGE"]
                # Pin the expected workload names with the image pair. The
                # default same-version fixture requires equivalent templates.
                profile["E2E_EXPECTED_TEMPLATE_CHANGES"] = os.getenv("E2E_EXPECTED_TEMPLATE_CHANGES", "")
            run("bash", SCRIPTS / "load-images.sh")
            if record["stage"] == "init":
                record["stage"] = "loaded"
                self.save(record)
        if action == "load" or record["stage"] == "installed":
            return
        if suite.startswith("adopt"):
            run("bash", SCRIPTS / "adopt.sh")
        if suite != "chart":
            run("bash", SCRIPTS / "install.sh")
        if not suite.startswith("adopt") and suite not in ("management", "blocked"):
            manifest = json.loads((self.state / "installation.json").read_text())
            namespace = manifest["spec"]["config"]["namespace"]
            if not run(*self.kubectl, "get", "namespace", namespace, "--ignore-not-found", "-o", "name", capture=True):
                run(*self.kubectl, "create", "namespace", namespace)
        record["stage"] = "installed"
        self.save(record)

    def diagnostics(self):
        self.connect()
        run("bash", SCRIPTS / "diagnostics.sh")

    def test(self, suites, artifacts):
        record = self.verify()
        workers = record.get("workers", {})
        env = {}
        if workers:
            env["E2E_KIND_WORKERS"] = json.dumps(workers)
        if "worker" not in suites:
            return self.run_suites(suites, artifacts, env)

        # Kind joins every worker at creation. Hold one back before the CNI
        # exists so the suite can exercise a real, new Node registration.
        name = self.name + "-worker2"
        uid = run(*self.kubectl, "get", "node", name, "-o", "jsonpath={.metadata.uid}", capture=True)
        run("docker", "exec", workers[name], "systemctl", "stop", "kubelet")
        try:
            run(*self.kubectl, "delete", "node", name, "--timeout=120s")
            env.update(E2E_JOIN_NODE=name, E2E_JOIN_OLD_UID=uid)
            self.run_suites(suites, artifacts, env)
        finally:
            run("docker", "exec", workers[name], "systemctl", "start", "kubelet")

    def run_suites(self, suites, artifacts, extra):
        binary = Path(os.getenv("E2E_BIN", ROOT / "bin/e2e.test")).resolve()
        for suite in suites:
            env = dict(os.environ, E2E_DISPOSABLE="true", E2E_SUITE=suite, **extra)
            if suite == "upgrade":
                # The source release can have a different Central template.
                # The upgrade suite verifies its readiness before changing it.
                run(*self.kubectl, "create", "-f", env["E2E_INSTALLATION"])
            if suite in ("replace", "single", "replace-offline"):
                nodes = run(*self.kubectl, "get", "nodes", "-o", "json", capture=True)
                members = run(*self.kubectl, "get", "ovncentralmembers", "-o", "json", capture=True)
                used = {m["spec"]["nodeName"] for m in json.loads(members)["items"]}
                spare = sorted(n["metadata"]["name"] for n in json.loads(nodes)["items"]
                               if n["metadata"]["name"] not in used)
                if not spare:
                    raise ValueError("no spare node for replacement")
                env["E2E_REPLACEMENT_NODE"] = spare[0]
            if suite == "uninstall":
                # This flow always creates its own singleton in the preceding install suite.
                env["E2E_UNINSTALL_UID"] = run(*self.kubectl, "get", "kubeovninstallation", "cluster",
                                              "-o", "jsonpath={.metadata.uid}", capture=True)
            print(f"Running {suite} on {self.context}", flush=True)
            run(binary, "-test.v", "-test.timeout=" + env.get("E2E_GO_TIMEOUT", "90m"),
                "-ginkgo.v", "-ginkgo.no-color", "-ginkgo.junit-report=" + str(artifacts / (suite + ".xml")), env=env)


def main(action):
    os.umask(0o077)
    cluster = Cluster(os.getenv("KIND_CLUSTER_NAME", "kube-ovn-operator-e2e"))
    BASE.mkdir(parents=True, exist_ok=True)
    with (BASE / (cluster.name + ".lock")).open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if action == "clean":
            return cluster.clean()
        if action in ("init", "config") and cluster.record.exists():
            raise ValueError("Kind session already exists; choose another name or run kind-clean")
        staged = cluster.record.exists()
        if staged:
            profile = cluster.verify()["profile"]
            # The generated fixtures and loaded images must describe the same run.
            for key, value in profile.items():
                if action != "diagnose" and key in os.environ and os.environ[key] != value:
                    raise ValueError(f"{key} differs from the existing Kind session")
        else:
            profile = settings(os.getenv("KIND_SUITE", "install"))
        os.environ.update(profile)
        if action == "config":
            return cluster.generate()
        if action in ("load", "install", "diagnose") and not staged:
            raise ValueError("run make kind-init first")
        suite = profile["KIND_SUITE"]
        required = ()
        if suite.startswith("adopt") and action in ("install", "run"):
            required = ("E2E_HELM_CHART", "E2E_HELM_VALUES")
        elif suite == "upgrade" and action in ("load", "install", "run"):
            required = ("E2E_UPGRADE_IMAGE",) if action == "load" else ("E2E_UPGRADE_IMAGE", "E2E_TARGET_VERSION")
        for key in required:
            if not os.getenv(key):
                raise ValueError(f"{suite} requires {key}")
        artifacts = Path(os.getenv("ARTIFACTS", ROOT / "dist/e2e")).resolve()
        artifacts.mkdir(parents=True, exist_ok=True)
        output = Path(tempfile.mkdtemp(prefix=cluster.name + "-", dir=artifacts))
        os.environ["ARTIFACTS"] = str(output)
        print(f"Artifacts: {output}", flush=True)
        if action == "diagnose":
            return cluster.diagnostics()
        failed = True
        try:
            if not staged:
                cluster.create(profile)
            if action != "init":
                cluster.prepare(action)
            if action == "run":
                cluster.test(FLOWS[suite], output)
            failed = False
        except (OSError, ValueError, subprocess.CalledProcessError, KeyboardInterrupt):
            if cluster.record.exists() and (staged or cluster.created):
                try:
                    cluster.diagnostics()
                except (OSError, ValueError, subprocess.CalledProcessError) as exc:
                    print(f"Diagnostics failed: {exc}", file=sys.stderr)
            raise
        finally:
            if cluster.created and (failed or action == "run") and os.getenv("KIND_KEEP") != "true":
                try:
                    cluster.clean()
                except (OSError, ValueError, subprocess.CalledProcessError) as exc:
                    if not failed:
                        raise
                    print(f"Cleanup failed: {exc}", file=sys.stderr)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["config", "init", "load", "install", "run", "diagnose", "clean"])
    try:
        main(parser.parse_args().action)
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        sys.exit(f"Kind E2E: {error}")
