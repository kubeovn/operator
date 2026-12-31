"""Offline checks for the hosted E2E matrix and JUnit accounting."""

from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import xml.etree.ElementTree as ET

import ci
import upgrade_source


class E2EMatrix(unittest.TestCase):
    def test_adoption_source_is_a_single_trimmed_tag(self):
        self.assertEqual(ci.helm_source({"minimumAdoptVersion": " v1.16.23 "}), "v1.16.23")
        for release in ({}, {"minimumAdoptVersion": "  "}, {"minimumAdoptVersion": "v1.16.23\nother"}):
            with self.subTest(release=release), self.assertRaisesRegex(ValueError, "minimumAdoptVersion"):
                ci.helm_source(release)

    def test_all_kind_suites_are_covered(self):
        flows = [row["flow"] for row in ci.matrix()["include"]]
        self.assertEqual(len(flows), len(set(flows)))
        self.assertEqual({suite for flow in flows for suite in ci.FLOWS[flow]}, set(ci.FLOWS))

    def test_preload_the_probe_image_for_traffic_checks(self):
        flows = {row["flow"] for row in ci.matrix()["include"] if row["network_image"]}
        self.assertEqual(flows, {"install", "adopt", "adopt-edit", "upgrade", "repair",
                                 "worker", "failover", "central-failure", "replace-offline"})

    def test_upgrade_baseline_uses_the_minimum_or_the_target(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            release = root / "config/kube-ovn/release.json"
            release.parent.mkdir(parents=True)
            target = {"operatorVersion": "v1.18.1",
                      "minimumAdoptVersion": "v1.18.0", "architectures": ["amd64"]}
            for tag, minimum, source, legacy in (
                ("v1.18.1", None, "v1.18.1", False),
                ("v1.18.1", "", "v1.18.1", False),
                ("v1.18.1", "v1.18.1", "v1.18.1", False),
                ("v1.18.1-rc.1", "v1.18.1", "v1.18.1-rc.1", False),
                ("v1.18.1", "v1.18.0", "v1.18.0", False),
                ("v1.18.1-rc.2", " v1.17.5 ", "v1.17.5", True),
            ):
                with self.subTest(tag=tag, minimum=minimum), patch.object(upgrade_source, "use_v117_templates") as adapt:
                    manifest = dict(target, version=tag)
                    if minimum is not None:
                        manifest["upgradeFrom"] = minimum
                    release.write_text(json.dumps(manifest))
                    version = upgrade_source.prepare(root)
                    self.assertEqual(version, "v0.0.0-e2e")
                    self.assertEqual(json.loads(release.read_text()), {
                        "operatorVersion": version, "version": source, "architectures": ["amd64"],
                    })
                    self.assertEqual(adapt.called, legacy)

    def test_operator_only_baseline_avoids_target_version_collision(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            release = root / "config/kube-ovn/release.json"
            release.parent.mkdir(parents=True)
            target = {"operatorVersion": "v0.0.0-e2e", "version": "v1.18.0", "architectures": ["amd64"]}
            release.write_text(json.dumps(target))
            version = upgrade_source.prepare(root)
            self.assertNotEqual(version, target["operatorVersion"])
            self.assertEqual(json.loads(release.read_text()), dict(target, operatorVersion=version))


class E2EResults(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.enterContext(patch.object(ci, "GROUPS", {"Central": ("central", "single")}))
        self.output = self.enterContext(redirect_stdout(io.StringIO()))
        self.report("kind-inventory/inventory.xml", ("install", "central", "single"), dry_run=True)
        for flow in ("central", "single"):
            for suite in ci.FLOWS[flow]:
                self.report(f"kind-junit-{flow}/cluster/{suite}.xml", (suite,))

    def report(self, file, passed, dry_run=False):
        path = self.root / file
        path.parent.mkdir(parents=True, exist_ok=True)
        suite = ET.Element("testsuite")
        ET.SubElement(suite, "property", name="DryRun", value=str(dry_run).lower())
        for name in ("install", "central", "single"):
            ET.SubElement(suite, "testcase", name=name, status="passed" if name in passed else "skipped")
        ET.ElementTree(suite).write(path)

    def test_count_setup_once(self):
        self.assertTrue(ci.verify(self.root))
        self.assertIn("3/3 distinct tests passed", self.output.getvalue())

    def test_skips_do_not_count(self):
        self.report("kind-junit-central/cluster/central.xml", ("install",))
        self.assertFalse(ci.verify(self.root))
        self.assertIn("Missing passing result for central", self.output.getvalue())

    def test_missing_report_fails_even_for_repeated_setup(self):
        (self.root / "kind-junit-single/cluster/install.xml").unlink()
        self.assertFalse(ci.verify(self.root))
        self.assertIn("single/install expected one JUnit report", self.output.getvalue())

    def test_discovery_cannot_replace_a_real_run(self):
        self.report("kind-junit-single/cluster/single.xml", ("single",), dry_run=True)
        self.assertFalse(ci.verify(self.root))
        self.assertIn("contains discovery results", self.output.getvalue())

    def test_failure_cannot_be_masked_by_a_pass_elsewhere(self):
        path = self.root / "kind-junit-central/cluster/install.xml"
        xml = ET.parse(path)
        xml.find("testcase").set("status", "failed")
        xml.write(path)
        self.assertFalse(ci.verify(self.root))
        self.assertIn("central/install failed", self.output.getvalue())
