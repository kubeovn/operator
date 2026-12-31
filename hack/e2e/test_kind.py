"""Offline tests for Kind ownership, stage ordering and teardown."""

import io
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import kind


@patch.dict(os.environ, {"TMPDIR": tempfile.gettempdir()}, clear=True)
class KindVersion(unittest.TestCase):
    def test_default_node_image_matches_ci_kubectl(self):
        version = kind.run("make", "-s", "kind-k8s-version", capture=True)
        self.assertRegex(version, r"^v\d+\.\d+\.\d+$")
        self.assertEqual(kind.settings("install")["KIND_NODE_IMAGE"], f"kindest/node:{version}")

    def test_version_and_image_overrides(self):
        os.environ["K8S_VERSION"] = "v1.35.1"
        self.assertEqual(kind.run("make", "-s", "kind-k8s-version", capture=True), "v1.35.1")
        self.assertEqual(kind.settings("install")["KIND_NODE_IMAGE"], "kindest/node:v1.35.1")
        os.environ["KIND_NODE_IMAGE"] = "mirror.example/kindest/node:custom"
        self.assertEqual(kind.settings("install")["KIND_NODE_IMAGE"], os.environ["KIND_NODE_IMAGE"])


class KindWorkflow(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.base = Path(temp.name)
        self.events = []
        self.suites = []
        self.identity = "first"
        self.workers = {}
        self.current_ca = "first-ca"
        self.failure = None
        self.existing = ""
        # Never access a real runtime or the user's kubeconfig from this suite.
        for change in [
            patch.dict(os.environ, {"KUBECONFIG": "external", "ARTIFACTS": temp.name,
                                    "K8S_VERSION": "v1.35.1"}, clear=True),
            patch.object(kind, "BASE", self.base),
            patch.object(kind, "run", self.command),
            patch("sys.stdout", new_callable=io.StringIO),
        ]:
            change.start()
            self.addCleanup(change.stop)

    def command(self, *args, capture=False, env=None, stdin_text=None):
        program, *params = map(str, args)
        name = os.environ["KIND_CLUSTER_NAME"]
        self.assertEqual(os.environ["KUBECONFIG"], str(self.base / name / "kubeconfig"))
        self.assertEqual(os.environ["E2E_CONTEXT"], "kind-" + name)
        if program == "kind":
            self.events.append(" ".join(params[:2]))
            if params[:2] == ["get", "clusters"]:
                return self.existing
            self.assertIn(name, params)
            if params[0] == "create":
                self.identity = "first"
                self.existing = name
                (self.base / name / "kubeconfig").write_text(self.current_ca)
            if params[:2] == ["get", "nodes"]:
                self.workers = {name + "-worker" + (str(i) if i > 1 else ""): f"{i:064x}"
                                for i in range(1, int(os.environ["KIND_NODES"]))}
                return "\n".join([name + "-control-plane", *self.workers])
            if params[:2] == ["get", "kubeconfig"]:
                return self.current_ca
        elif program == "docker":
            if self.failure == "inspect":
                raise subprocess.CalledProcessError(12, args)
            if params[0] == "ps":
                self.assertIn("label=io.x-k8s.kind.cluster=" + name, params)
                self.assertIn("label=io.x-k8s.kind.role=worker", params)
                return "\n".join(f"{worker} {uid}" for worker, uid in self.workers.items())
            if params[0] == "exec":
                self.assertEqual(params[1], self.workers[name + "-worker2"])
                self.events.append(" ".join(params[2:]))
                return
            return self.identity
        elif program == "kubectl":
            self.assertEqual(params[3], "kind-" + name)
            if params[4:6] == ["create", "-f"]:
                self.assertEqual(params[6], str(self.base / name / "installation.json"))
                self.events.append("create baseline")
                return
            if params[4:6] == ["config", "view"]:
                if params[1] == "/dev/stdin":
                    return stdin_text
                return Path(params[1]).read_text()
            if params[4:6] == ["delete", "node"]:
                self.assertEqual(params[6], name + "-worker2")
                self.events.append("delete worker")
                return
            if params[4:7] == ["get", "node", name + "-worker2"]:
                return "old-worker-uid"
            if params[4:7] == ["get", "node", name + "-control-plane"] and self.workers:
                return '{"spec":{"taints":[{"key":"node-role.kubernetes.io/control-plane","effect":"NoSchedule"}]}}'
            if params[4:6] == ["taint", "node"]:
                self.assertEqual(params[6], name + "-control-plane")
                self.events.append(" ".join(params[7:]))
                return
            if "nodes" in params:
                return '{"items":[{"metadata":{"name":"a"}},{"metadata":{"name":"b"}}]}'
            if "ovncentralmembers" in params:
                return '{"items":[{"spec":{"nodeName":"a"}}]}'
            if "kubeovninstallation" in params:
                return "created-uid"
            return '{"spec":{}}'
        elif program == "bash":
            self.events.append(Path(params[0]).name)
        elif program == kind.sys.executable:
            config = self.base / name / "installation.json"
            config.write_text('{"spec":{"config":{"namespace":"kube-system"}}}')
        else:
            self.assertEqual(env["E2E_DISPOSABLE"], "true")
            self.suites.append(env["E2E_SUITE"])
            self.events.append(env["E2E_SUITE"])
            if env["KIND_SUITE"] in kind.NODE_FLOWS:
                self.assertEqual(json.loads(env["E2E_KIND_WORKERS"]), self.workers)
                self.assertIn("E2E_NETWORK_IMAGE", env)
            if env["E2E_SUITE"] == "worker":
                self.assertEqual(env["E2E_JOIN_NODE"], name + "-worker2")
                self.assertEqual(env["E2E_JOIN_OLD_UID"], "old-worker-uid")
            if env["E2E_SUITE"] in ("single", "replace", "replace-offline"):
                self.assertEqual(env["E2E_REPLACEMENT_NODE"], "b")
            if env["E2E_SUITE"] == "uninstall":
                self.assertEqual(env["E2E_UNINSTALL_UID"], "created-uid")
        if self.failure and self.events[-1] == self.failure:
            raise subprocess.CalledProcessError(12, args)

    def test_staged_session_refuses_reused_name(self):
        os.environ["KIND_SUITE"] = "management"
        kind.main("init")
        kind.main("load")
        kind.main("install")
        kind.main("run")
        self.assertEqual(self.events.count("load-images.sh"), 1)
        self.assertEqual(self.events.count("install.sh"), 1)
        self.assertNotIn("delete cluster", self.events)
        self.identity = "other"
        with self.assertRaisesRegex(ValueError, "different cluster"):
            kind.main("clean")
        self.assertNotIn("delete cluster", self.events)

    def test_unowned_cluster(self):
        self.existing = "kube-ovn-operator-e2e"
        with self.assertRaisesRegex(ValueError, "already exists"):
            kind.main("run")
        kind.main("clean")
        self.assertEqual(self.events, ["get clusters"])

    def test_staged_session_rejects_changed_image_inputs(self):
        os.environ.update(OPERATOR_IMAGE="operator:v1", E2E_IMAGE_REGISTRY="registry.example/release")
        kind.main("init")
        for key, value in (("OPERATOR_IMAGE", "operator:v2"), ("E2E_IMAGE_REGISTRY", "mirror.example")):
            with self.subTest(key=key), patch.dict(os.environ, {key: value}):
                with self.assertRaisesRegex(ValueError, key + " differs"):
                    kind.main("load")
        self.assertNotIn("load-images.sh", self.events)
        del os.environ["OPERATOR_IMAGE"], os.environ["E2E_IMAGE_REGISTRY"]
        kind.main("load")
        self.assertEqual(os.environ["OPERATOR_IMAGE"], "operator:v1")
        self.assertEqual(os.environ["E2E_IMAGE_REGISTRY"], "registry.example/release")

    def test_staged_upgrade_uses_fixture_from_load(self):
        os.environ.update(KIND_SUITE="upgrade", E2E_TARGET_VERSION="v1.18.0")
        kind.main("init")
        with self.assertRaisesRegex(ValueError, "upgrade requires E2E_UPGRADE_IMAGE"):
            kind.main("load")
        fixture = {"E2E_UPGRADE_IMAGE": "operator:v2", "E2E_NETWORK_IMAGE": "busybox:v1",
                   "E2E_EXPECTED_TEMPLATE_CHANGES": "kube-ovn-controller,ovs-ovn"}
        with patch.dict(os.environ, fixture):
            kind.main("load")
        for key in fixture:
            with self.subTest(key=key), patch.dict(os.environ, {key: "different:v3"}):
                with self.assertRaisesRegex(ValueError, key + " differs"):
                    kind.main("run")
        self.assertNotIn("install.sh", self.events)
        self.assertFalse(self.suites)
        with patch.dict(os.environ, {"ARTIFACTS": str(self.base), "E2E_TARGET_VERSION": "v1.18.0"}, clear=True):
            kind.main("run")
            self.assertEqual(self.events[-3:], ["install.sh", "create baseline", "upgrade"])
            self.assertEqual(self.suites, ["upgrade"])
            self.assertEqual(self.events.count("load-images.sh"), 1)
            for key, value in fixture.items():
                self.assertEqual(os.environ[key], value)

    def test_failed_kind_create_leaves_cleanup_to_kind(self):
        self.failure = "create cluster"
        with self.assertRaises(subprocess.CalledProcessError):
            kind.main("run")
        self.assertNotIn("get kubeconfig", self.events)
        self.assertNotIn("delete cluster", self.events)

    def test_failed_inspect_cleans_matching_unrecorded_cluster(self):
        self.failure = "inspect"
        with self.assertRaises(subprocess.CalledProcessError) as caught:
            kind.main("run")
        self.assertEqual(caught.exception.returncode, 12)
        self.assertEqual(self.events[-2:], ["get kubeconfig", "delete cluster"])
        self.assertFalse((self.base / self.existing).exists())

    def test_failed_record_write_cleans_matching_unrecorded_cluster(self):
        with patch.object(kind.Cluster, "save", side_effect=OSError("cannot write ownership record")):
            with self.assertRaisesRegex(OSError, "cannot write ownership record"):
                kind.main("run")
        self.assertEqual(self.events[-2:], ["get kubeconfig", "delete cluster"])
        self.assertFalse((self.base / self.existing).exists())

    def test_failed_record_write_leaves_same_name_replacement_alone(self):
        def replace_cluster_before_failed_save(*args):
            self.current_ca = "other-ca"
            raise OSError("cannot write ownership record")

        with patch.object(kind.Cluster, "save", side_effect=replace_cluster_before_failed_save):
            with patch("sys.stderr", new_callable=io.StringIO) as stderr:
                with self.assertRaisesRegex(OSError, "cannot write ownership record"):
                    kind.main("run")
        self.assertIn("refusing to operate on a different cluster", stderr.getvalue())
        self.assertNotIn("delete cluster", self.events)

    def test_invalid_suites_fail_before_provisioning(self):
        for suite in ("invalid", "adopt", "upgrade"):
            with self.subTest(suite=suite), patch.dict(os.environ, KIND_SUITE=suite):
                with self.assertRaises(ValueError):
                    kind.main("run")
                self.assertFalse(self.events)

    def test_failed_suite_stops_the_chain(self):
        self.failure = "install"
        with self.assertRaises(subprocess.CalledProcessError):
            kind.main("run")
        self.assertEqual(self.suites, ["install"])
        self.assertEqual(self.events[-2:], ["diagnostics.sh", "delete cluster"])

    def test_default_install_flow_starts_with_install(self):
        kind.main("run")
        self.assertIn("node-role.kubernetes.io/control-plane:NoSchedule-", self.events)
        self.assertEqual(self.suites, ["install", "smoke", "admission", "network"])
        self.assertNotIn("management", self.suites)
        self.assertEqual(self.events.count("install.sh"), 1)

    def test_management_flow_is_independent(self):
        os.environ["KIND_SUITE"] = "management"
        kind.main("run")
        taint = "node-role.kubernetes.io/control-plane:NoSchedule"
        self.assertLess(self.events.index(taint), self.events.index("install.sh"))
        self.assertNotIn(taint + "-", self.events)
        self.assertEqual(self.suites, ["management", "blocked"])
        self.assertNotIn("install", self.suites)
        self.assertEqual(self.events.count("install.sh"), 1)

    def test_load_exact_images_and_preserve_failure(self):
        for name, body in {
            "docker": 'echo "$@" >> inspected',
            "kind": 'echo "$@" > loaded; exit 7',
        }.items():
            command = self.base / name
            command.write_text("#!/bin/sh\n" + body + "\n")
            command.chmod(0o700)
        env = dict(PATH=str(self.base), KIND_CLUSTER_NAME="test", KIND_SUITE="upgrade",
                   OPERATOR_IMAGE="localhost:5000/op:v1", E2E_UPGRADE_IMAGE="localhost:5000/op:v2",
                   KIND_LOAD_IMAGES="one:v1 two:v1", E2E_NETWORK_IMAGE="network:v1")
        result = subprocess.run(["/bin/bash", kind.SCRIPTS / "load-images.sh"], cwd=self.base, env=env)
        self.assertEqual(result.returncode, 7)
        images = ["localhost:5000/op:v1", "localhost:5000/op:v2", "one:v1", "two:v1", "network:v1"]
        self.assertEqual((self.base / "inspected").read_text().splitlines(),
                         ["image inspect -- " + ref for ref in images])
        self.assertEqual((self.base / "loaded").read_text().split(),
                         ["load", "docker-image", "--name", "test", "--"] + images)

    def test_failure_diagnostics_precede_cleanup(self):
        self.failure = "load-images.sh"
        with self.assertRaises(subprocess.CalledProcessError) as caught:
            kind.main("run")
        self.assertEqual(caught.exception.returncode, 12)
        self.assertEqual(self.events[-2:], ["diagnostics.sh", "delete cluster"])
        self.assertFalse(self.suites)

    def test_adoption_order_and_keep(self):
        os.environ.update(KIND_SUITE="adopt", KIND_KEEP="true",
                          E2E_HELM_CHART="chart", E2E_HELM_VALUES="values")
        kind.main("run")
        self.assertEqual(self.events[-5:], ["adopt.sh", "install.sh", "adopt", "smoke", "network"])
        self.assertNotIn("delete cluster", self.events)
        kind.main("clean")
        self.assertEqual(self.events[-1], "delete cluster")

    def test_workflow_prerequisites(self):
        for suite in ("single", "replace", "placement", "chart", "uninstall", "install", "repair", *kind.NODE_FLOWS):
            with self.subTest(suite=suite), patch.dict(os.environ):
                self.existing = ""
                self.events.clear()
                self.suites.clear()
                os.environ["KIND_SUITE"] = suite
                kind.main("run")
                self.assertEqual(self.events[-1], "delete cluster")
                if suite == "chart":
                    self.assertNotIn("install.sh", self.events)
                if suite in ("chart", "placement"):
                    self.assertNotIn("install", self.suites)
                if suite in ("single", "replace", "uninstall", "repair", *kind.NODE_FLOWS):
                    self.assertEqual(self.suites, ["install", suite])

    def test_worker_registration_restored_on_install_failure(self):
        self.failure = "install"
        os.environ["KIND_SUITE"] = "worker"
        with self.assertRaises(subprocess.CalledProcessError):
            kind.main("run")
        start = self.events.index("systemctl stop kubelet")
        self.assertEqual(self.events[start:start + 4], ["systemctl stop kubelet", "delete worker",
                                                      "install", "systemctl start kubelet"])
        self.assertEqual(self.events[-2:], ["diagnostics.sh", "delete cluster"])

    def test_unexpected_worker_inventory_is_rejected(self):
        cluster = kind.Cluster("test")
        self.workers = {"test-worker": "worker-id"}
        for nodes in (["test-worker"], ["test-control-plane", "other-worker"],
                      ["test-control-plane", "test-worker", "test-worker2"]):
            with self.subTest(nodes=nodes), self.assertRaisesRegex(ValueError, "worker containers"):
                cluster.workers(nodes)

    def test_namespaces(self):
        profile = kind.settings("install")
        self.assertEqual(profile["E2E_OPERATOR_NAMESPACE"], "kube-ovn-operator")
        self.assertEqual(profile["E2E_OPERAND_NAMESPACE"], "kube-system")
        os.environ.update(E2E_OPERATOR_NAMESPACE="mgmt", E2E_OPERAND_NAMESPACE="data-plane")
        profile = kind.settings("chart")
        self.assertEqual(profile["E2E_OPERATOR_NAMESPACE"], "mgmt")
        self.assertEqual(profile["E2E_OPERAND_NAMESPACE"], "data-plane")

    def test_topologies(self):
        for suite, nodes, voters in [("management", 1, 1), ("single", 2, 1), ("install", 3, 3),
                                     ("worker", 3, 1), ("failover", 3, 1), ("repair", 3, 3),
                                     ("central-failure", 4, 3), ("replace-offline", 4, 3),
                                     ("replace", 4, 3), ("placement", 6, 3)]:
            profile = kind.settings(suite)
            self.assertEqual((int(profile["KIND_NODES"]), int(profile["CENTRAL_REPLICAS"])), (nodes, voters))
        os.environ["KIND_NODES"] = "5"
        self.assertEqual(kind.settings("placement")["KIND_NODES"], "5")
        os.environ["KIND_NODES"] = "3"
        with self.assertRaises(ValueError):
            kind.settings("replace")

    def test_network_flows_need_two_nodes_even_with_one_voter(self):
        os.environ["CENTRAL_REPLICAS"] = "1"
        for suite in ("install", "adopt", "network", "repair"):
            with self.subTest(suite=suite), patch.dict(os.environ):
                self.assertEqual(kind.settings(suite)["KIND_NODES"], "2")
                os.environ["KIND_NODES"] = "1"
                with self.assertRaisesRegex(ValueError, "requires KIND_NODES >= 2"):
                    kind.settings(suite)
        self.assertEqual(kind.settings("smoke")["KIND_NODES"], "1")

    def install_scripts(self, state):
        self.base.mkdir(exist_ok=True)
        state.mkdir(exist_ok=True)
        scripts = {
            "helm": "#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$HELM_LOG\"\nexit \"${HELM_EXIT:-0}\"\n",
            "kubectl": """#!/bin/sh
printf '%s\\n' "$*" >> "$KUBECTL_LOG"
case " $* " in
  *" wait --for=condition=Established "*)
    exit "${WAIT_EXIT:-0}" ;;
  *" get validatingadmissionpolicy/"*|*" get validatingadmissionpolicybinding/"*)
    case " $* " in
      *"${MISSING_RESOURCE:-unmatched}"*) exit 1 ;;
    esac
    exit 0 ;;
  *" create --dry-run=server -f - "*)
    cat > "$PROBE_MANIFEST"
    printf '%s' "${DRY_RUN_OUTPUT:-}"
    exit "${DRY_RUN_EXIT:-1}" ;;
  *) echo "unexpected kubectl: $*" >&2; exit 90 ;;
esac
""",
        }
        for name, body in scripts.items():
            command = self.base / name
            command.write_text(body)
            command.chmod(0o700)
        log = state / "kubectl.log"
        helm_log = state / "helm.log"
        probe = state / "probe.yaml"
        env = dict(
            PATH=f"{self.base}:{Path(kind.sys.executable).parent}:/usr/bin:/bin",
            E2E_OPERATOR_NAMESPACE="management", E2E_OPERATOR_NAME="operator",
            KUBECONFIG="fixture", E2E_CONTEXT="kind-lab", E2E_CHART_PATH="chart",
            KIND_STATE_DIR=str(state), E2E_TIMEOUT="1m2.5s",
            HELM_LOG=str(helm_log), KUBECTL_LOG=str(log),
            PROBE_MANIFEST=str(probe),
        )
        return env, log, probe, helm_log

    def test_install_submits_without_wait_and_checks_native_admission(self):
        state = self.base / "state"
        env, log, probe, helm_log = self.install_scripts(state)
        denial = (
            'Error from server (Forbidden): error when creating "STDIN": '
            'kubeovninstallations.operator.kubeovn.io "cluster" is forbidden: '
            "ValidatingAdmissionPolicy 'kube-ovn-operator-installation' with binding "
            "'kube-ovn-operator-installation' denied request: ConfigImportRequired: "
            "Adopt CREATE must omit spec.config\n"
        )
        result = subprocess.run(
            ["/bin/bash", kind.SCRIPTS / "install.sh"],
            env=dict(env, DRY_RUN_OUTPUT=denial, DRY_RUN_EXIT="1"),
            capture_output=True, text=True, timeout=10,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        helm_log = helm_log.read_text().strip()
        self.assertEqual(
            helm_log,
            f"install operator chart --namespace management --create-namespace "
            f"--kubeconfig fixture --kube-context kind-lab -f {state}/operator.json "
            f"--timeout 1m2.5s",
        )
        helm_args = helm_log.split()
        for flag in ("--wait", "--wait-for-jobs", "--atomic", "--rollback-on-failure"):
            self.assertNotIn(flag, helm_args)
        calls = log.read_text().splitlines()
        self.assertTrue(any("wait --for=condition=Established" in call for call in calls))
        for policy in (
            "kube-ovn-operator-installation", "kube-ovn-operator-member",
            "kube-ovn-operator-member-delete",
            "kube-ovn-operator-status", "kube-ovn-operator-network-warning",
        ):
            for kind_name in ("validatingadmissionpolicy", "validatingadmissionpolicybinding"):
                self.assertTrue(any(f"get {kind_name}/{policy} -o name" in call for call in calls), calls)
        creates = [call for call in calls if " create " in call]
        self.assertEqual(len(creates), 1, calls)
        self.assertIn("create --dry-run=server -f -", creates[0])
        self.assertFalse(any(word in " ".join(calls) for word in (" delete ", " apply ", " patch ")))
        manifest = probe.read_text()
        self.assertIn("kind: KubeOVNInstallation", manifest)
        self.assertIn("name: cluster", manifest)
        self.assertIn("mode: Adopt", manifest)
        self.assertIn("config: {}", manifest)
        joined = " ".join(calls)
        for readiness in (
            "rollout status", "wait --for=condition=Available", "wait --for=condition=Ready",
            "get deployment", "get deployments", "get pods", "get pod",
        ):
            self.assertNotIn(readiness, joined)

    def test_install_rejects_missing_policy_or_binding(self):
        denial = (
            'Error from server (Forbidden): kube-ovn-operator-installation '
            "denied request: ConfigImportRequired\n"
        )
        for missing in (
            "validatingadmissionpolicy/kube-ovn-operator-member",
            "validatingadmissionpolicy/kube-ovn-operator-member-delete",
            "validatingadmissionpolicybinding/kube-ovn-operator-network-warning",
        ):
            with self.subTest(missing=missing):
                state = Path(tempfile.mkdtemp(dir=self.base))
                env, _, _, _ = self.install_scripts(state)
                result = subprocess.run(
                    ["/bin/bash", kind.SCRIPTS / "install.sh"],
                    env=dict(env, E2E_TIMEOUT="0s", MISSING_RESOURCE=missing,
                             DRY_RUN_OUTPUT=denial, DRY_RUN_EXIT="1"),
                    capture_output=True, text=True, timeout=10,
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(missing, result.stderr)
                self.assertIn("not active", result.stderr)

    def test_install_rejects_unrelated_or_allowed_dry_run_probe(self):
        for name, output, code, snippet in [
            ("allowed", "kubeovninstallation.operator.kubeovn.io/cluster created (server dry run)\n", 0, "server dry run"),
            ("unrelated", 'Error from server (Invalid): spec.adoption must use a known mode\n', 1, "spec.adoption"),
            ("wrong-code", "Error from server (Forbidden): kube-ovn-operator-installation denied: OtherReason\n", 1, "OtherReason"),
        ]:
            with self.subTest(name=name):
                state = Path(tempfile.mkdtemp(dir=self.base))
                env, log, _, _ = self.install_scripts(state)
                result = subprocess.run(
                    ["/bin/bash", kind.SCRIPTS / "install.sh"],
                    env=dict(env, E2E_TIMEOUT="0s", DRY_RUN_OUTPUT=output, DRY_RUN_EXIT=str(code)),
                    capture_output=True, text=True, timeout=10,
                )
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("native admission policies were not active", result.stderr)
                self.assertIn(snippet, result.stderr)
                self.assertFalse(any(" delete " in line for line in log.read_text().splitlines()))

    def test_install_preserves_crd_wait_failure(self):
        state = self.base / "wait-state"
        env, _, _, _ = self.install_scripts(state)
        result = subprocess.run(
            ["/bin/bash", kind.SCRIPTS / "install.sh"],
            env=dict(env, WAIT_EXIT="7"),
            capture_output=True, text=True, timeout=10,
        )
        self.assertEqual(result.returncode, 7, result.stderr)
