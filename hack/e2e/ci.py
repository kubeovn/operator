"""Describe the isolated Kind jobs and verify their combined Ginkgo results."""

import argparse
import json
from pathlib import Path
import xml.etree.ElementTree as ET

from kind import FLOWS, NETWORK_FLOWS, NETWORK_IMAGE


# Each entry runs in a separate VM and cluster. Keep setup suites in FLOWS,
# so local and hosted runs exercise the same sequences.
GROUPS = {
    "Bootstrap": ("management", "chart", "placement", "install"),
    "Reconciliation": ("reconcile", "rollout", "tls", "repair", "failover"),
    "Central": ("central", "single", "replace", "central-failure", "replace-offline"),
    "Helm adoption": ("adopt", "adopt-edit", "adopt-failure"),
    "Lifecycle": ("upgrade", "uninstall", "worker"),
}


def matrix():
    return {"include": [{"group": group, "flow": flow,
                         "network_image": NETWORK_IMAGE if flow in NETWORK_FLOWS else ""}
                        for group, flows in GROUPS.items() for flow in flows]}


def verify(root):
    # The dry run lives outside the results tree. Its cases are marked
    # "passed" by Ginkgo even though none of them ran against a cluster.
    inventory = ET.parse(root / "kind-inventory" / "inventory.xml")
    names = [case.attrib["name"] for case in inventory.iter("testcase")]
    expected = set(names)
    if not expected or len(expected) != len(names):
        raise ValueError("E2E discovery requires a nonempty list of unique test names")

    passed = set()
    errors = []
    print("## Kind E2E results\n")
    print("| Category | Kind flow | Suites | Passed in this cluster |")
    print("| --- | --- | --- | ---: |")
    for group, flows in GROUPS.items():
        for flow in flows:
            results = root / ("kind-junit-" + flow)
            completed = set()
            for suite in FLOWS[flow]:
                reports = list(results.rglob(suite + ".xml"))
                if len(reports) != 1:
                    errors.append(f"{flow}/{suite} expected one JUnit report, got {len(reports)}")
                    continue
                report = ET.parse(reports[0])
                if report.find(".//property[@name='DryRun'][@value='true']") is not None:
                    errors.append(f"{flow}/{suite} contains discovery results")
                    continue
                selected = set()
                for case in report.iter("testcase"):
                    name = case.attrib["name"]
                    status = case.attrib["status"]
                    if case.find("failure") is not None or case.find("error") is not None:
                        errors.append(f"{flow}/{suite} failed — {name}")
                    elif status == "passed":
                        selected.add(name)
                    elif status != "skipped":
                        errors.append(f"{flow}/{suite} {status} — {name}")
                if not selected:
                    errors.append(f"{flow}/{suite} passed no tests")
                completed.update(selected)
            print(f"| {group} | {flow} | {', '.join(FLOWS[flow])} | {len(completed)} |")
            passed.update(completed)

    print(f"\n**{len(passed & expected)}/{len(expected)} distinct tests passed.**")
    errors.extend(f"Missing passing result for {name}" for name in sorted(expected - passed))
    errors.extend(f"Unexpected test {name}" for name in sorted(passed - expected))
    for error in errors:
        print(f"\n- {error}")
    return not errors


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("matrix")
    commands.add_parser("verify").add_argument("root", type=Path)
    args = parser.parse_args()
    if args.command == "matrix":
        print(json.dumps(matrix()))
    elif not verify(args.root):
        raise SystemExit(1)
