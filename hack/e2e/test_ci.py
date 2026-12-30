"""Offline checks for the hosted E2E matrix and JUnit accounting."""

from contextlib import redirect_stdout
import io
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import xml.etree.ElementTree as ET

import ci


class E2EMatrix(unittest.TestCase):
    def test_all_kind_suites_are_covered(self):
        flows = [row["flow"] for row in ci.matrix()["include"]]
        self.assertEqual(len(flows), len(set(flows)))
        self.assertEqual({suite for flow in flows for suite in ci.FLOWS[flow]}, set(ci.FLOWS))

    def test_preload_the_probe_image_for_traffic_checks(self):
        flows = {row["flow"] for row in ci.matrix()["include"] if row["network_image"]}
        self.assertEqual(flows, {"install", "adopt", "adopt-edit", "upgrade", "repair",
                                 "worker", "failover", "central-failure", "replace-offline"})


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
