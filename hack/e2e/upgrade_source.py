"""Build the disposable v1.17 upgrade source until a released Operator exists."""

import json
import os
from pathlib import Path
import shutil
import subprocess
import tempfile

import yaml


def prepare(root):
    release = root / "config/kube-ovn/release.json"
    manifest = json.loads(release.read_text())
    source = manifest.pop("upgradeFrom")[0]
    if not source.startswith("v1.17."):
        raise ValueError(f"the single-container upgrade fixture targets v1.17, got {source}")
    manifest.update(version=source, operatorVersion="v0.0.0-e2e")
    release.write_text(json.dumps(manifest, indent=2) + "\n")

    assets = root / "pkg/render/components_assets"
    central = assets / "central.yaml"
    deployment = yaml.safe_load(central.read_text())
    pod = deployment["spec"]["template"]["spec"]
    # The v1.17 image runs both databases and northd under start-db.sh.
    # Use the legacy 'central' container name so the renderer supplies real
    # startup addresses, including for the first voter, and the DB probes.
    db, = [c for c in pod["containers"] if c["name"] == "ovn-nb"]
    db.update(name="central", command=["bash", "/kube-ovn/start-db.sh"])
    db["env"] = [e for e in db["env"] if e["name"] != "OVN_CENTRAL_COMPONENT"]
    pod["containers"] = [db]
    del pod["shareProcessNamespace"]
    central.write_text(yaml.safe_dump(deployment, sort_keys=False))

    controller = assets / "controller.yaml"
    deployment = yaml.safe_load(controller.read_text())
    args = deployment["spec"]["template"]["spec"]["containers"][0]["args"]
    args.remove("--controller-runtime-mode=disabled")
    controller.write_text(yaml.safe_dump(deployment, sort_keys=False))
    return manifest["operatorVersion"]


if __name__ == "__main__":
    # Keep all test-only changes outside the checkout and target image.
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        for path in ("cmd", "pkg", "config/kube-ovn"):
            shutil.copytree(path, root / path)
        for path in ("Dockerfile", "LICENSE", "go.mod", "go.sum"):
            shutil.copy(path, root)
        version = prepare(root)
        subprocess.run(["docker", "buildx", "build", "--load", "--build-arg",
                        f"VERSION={version}", "-t", os.environ["E2E_SOURCE_IMAGE"], directory],
                       check=True)
