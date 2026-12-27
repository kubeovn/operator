"""Offline tests for Kind ownership, stage ordering and teardown."""

import io
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

import kind


class KindWorkflow(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.base = Path(temp.name)
        self.events = []
        self.suites = []
        self.identity = "first"
        self.current_ca = "first-ca"
        self.failure = None
        self.existing = ""
        # Never access a real runtime or the user's kubeconfig from this suite.
        for change in [
            patch.dict(os.environ, {"KUBECONFIG": "external", "ARTIFACTS": temp.name}, clear=True),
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
                return "\n".join(name + "-" + str(i) for i in range(int(os.environ["KIND_NODES"])))
            if params[:2] == ["get", "kubeconfig"]:
                return self.current_ca
        elif program == "docker":
            if self.failure == "inspect":
                raise subprocess.CalledProcessError(12, args)
            return self.identity
        elif program == "kubectl":
            self.assertEqual(params[3], "kind-" + name)
            if params[4:6] == ["config", "view"]:
                if params[1] == "/dev/stdin":
                    return stdin_text
                return Path(params[1]).read_text()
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
            config.write_text('{"spec":{"config":{"namespace":"kube-ovn"}}}')
        else:
            self.assertEqual(env["E2E_DISPOSABLE"], "true")
            self.suites.append(env["E2E_SUITE"])
            self.events.append(env["E2E_SUITE"])
            if env["E2E_SUITE"] in ("single", "replace"):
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

    def test_staged_upgrade_uses_images_from_load(self):
        os.environ.update(KIND_SUITE="upgrade", E2E_TARGET_VERSION="v1.18.0")
        kind.main("init")
        with self.assertRaisesRegex(ValueError, "upgrade requires E2E_UPGRADE_IMAGE"):
            kind.main("load")
        images = {"E2E_UPGRADE_IMAGE": "operator:v2", "E2E_NETWORK_IMAGE": "busybox:v1"}
        with patch.dict(os.environ, images):
            kind.main("load")
        for key in images:
            with self.subTest(key=key), patch.dict(os.environ, {key: "different:v3"}):
                with self.assertRaisesRegex(ValueError, key + " differs"):
                    kind.main("run")
        self.assertNotIn("install.sh", self.events)
        self.assertFalse(self.suites)
        with patch.dict(os.environ, {"ARTIFACTS": str(self.base), "E2E_TARGET_VERSION": "v1.18.0"}, clear=True):
            kind.main("run")
            self.assertEqual(self.suites, ["install", "upgrade"])
            self.assertEqual(self.events.count("load-images.sh"), 1)
            for key, value in images.items():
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
        self.assertEqual(self.suites, ["management", "install"])
        self.assertEqual(self.events[-2:], ["diagnostics.sh", "delete cluster"])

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
        for suite in ("single", "replace", "placement", "chart", "uninstall", "install"):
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
                if suite in ("single", "replace", "uninstall"):
                    self.assertEqual(self.suites, ["install", suite])

    def test_topologies(self):
        for suite, nodes, voters in [("management", 1, 1), ("single", 2, 1), ("install", 3, 3),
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
        for suite in ("install", "adopt", "network"):
            with self.subTest(suite=suite), patch.dict(os.environ):
                self.assertEqual(kind.settings(suite)["KIND_NODES"], "2")
                os.environ["KIND_NODES"] = "1"
                with self.assertRaisesRegex(ValueError, "requires KIND_NODES >= 2"):
                    kind.settings(suite)
        self.assertEqual(kind.settings("smoke")["KIND_NODES"], "1")

    def test_install_waits_for_any_ready_webhook_endpoint(self):
        for name, body in {
            "helm": "exit 0",
            "kubectl": """
case " $* " in
  *" wait "*) exit 0 ;;
  *" --request-timeout=1m2.5s get endpointslices -l kubernetes.io/service-name=operator-webhook --watch --output-watch-events "*)
    printf '%s' "$WATCH_EVENTS"
    exit "$WATCH_EXIT"
    ;;
  *) exit 90 ;;
esac
""",
        }.items():
            command = self.base / name
            command.write_text("#!/bin/sh\n" + body + "\n")
            command.chmod(0o700)
        env = dict(PATH=f"{self.base}:{Path(kind.sys.executable).parent}", E2E_OPERATOR_NAMESPACE="management",
                   E2E_OPERATOR_NAME="operator", KUBECONFIG="fixture", E2E_CONTEXT="kind-lab",
                   E2E_CHART_PATH="chart", KIND_STATE_DIR=str(self.base), E2E_TIMEOUT="1m2.5s")

        for events, watch_exit, expected in [
            ("", 0, 1),
            ("ADDED \n", 0, 1),
            ("ADDED false\nDELETED true\n", 0, 1),
            ("ADDED \nADDED false\nMODIFIED false true\n", 0, 0),
            ("ADDED true\n", 0, 0),
            ("", 7, 7),
        ]:
            with self.subTest(events=events, watch_exit=watch_exit):
                result = subprocess.run(["/bin/bash", kind.SCRIPTS / "install.sh"],
                                        env=dict(env, WATCH_EVENTS=events, WATCH_EXIT=str(watch_exit)),
                                        capture_output=True, text=True, timeout=10)
                self.assertEqual(result.returncode, expected, result.stderr)
                if expected == 1:
                    self.assertIn("No ready endpoint for webhook Service management/operator-webhook", result.stderr)
