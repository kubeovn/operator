#!/usr/bin/env python3
"""Generate Kind, Helm and Installation inputs from one topology."""

import json
import os
from pathlib import Path

env = os.environ


def write(name, data):
    (Path(env["KIND_STATE_DIR"]) / name).write_text(json.dumps(data, indent=2) + "\n")


def cidrs(value):
    return {"v6" if ":" in subnet else "v4": subnet for subnet in value.split(",")}


def main():
    family = env["E2E_IP_FAMILY"]
    pods, services = env["KIND_POD_CIDR"], env["KIND_SERVICE_CIDR"]
    # Exercise explicit {} on hosts without the default role label.
    selector = {} if env["KIND_SUITE"] in ("install", "replace", "single") else {"kube-ovn/role": "master"}
    nodes = [{"role": "worker" if i else "control-plane", "labels": dict(selector, type="kind")}
             for i in range(int(env["KIND_NODES"]))]
    # Keep the API server available even when the current NB leader is lost.
    suite = env["KIND_SUITE"]
    if suite == "central-failure":
        del nodes[0]["labels"]["kube-ovn/role"]
    operator_nodes = {"worker": (0,), "failover": (1, 2), "central-failure": (0,), "replace-offline": (0, 1)}
    operator_selector = {"operator.kubeovn.io/e2e-operator": "true"}
    for index in operator_nodes.get(suite, ()):
        nodes[index]["labels"].update(operator_selector)
    write("kind.json", {
        "kind": "Cluster", "apiVersion": "kind.x-k8s.io/v1alpha4", "nodes": nodes,
        "networking": {"disableDefaultCNI": True, "ipFamily": family,
                       "podSubnet": pods, "serviceSubnet": services},
    })

    repo, _, tag = env["OPERATOR_IMAGE"].rpartition(":")
    if not repo or not tag or "/" in tag or "@" in env["OPERATOR_IMAGE"]:
        raise SystemExit("OPERATOR_IMAGE must be a tagged Docker image")
    operator = {"image": {"repository": repo, "tag": tag, "pullPolicy": "IfNotPresent"}}
    if suite in operator_nodes:
        operator["nodeSelector"] = operator_selector
    # Each host-network replica needs the same health port on a distinct node.
    if len(operator_nodes.get(suite, nodes)) == 1:
        operator["replicas"] = 1
    # In the default release namespace Helm uses the Chart's namespace value.
    if env.get("E2E_OPERATOR_NAMESPACE") == "default":
        operator["namespace"] = "default"
    write("operator.json", {"operator": operator, "cluster": {"create": False}})

    spec = {"managementState": "Managed"}
    if env["KIND_SUITE"].startswith("adopt"):
        spec["adoption"] = {"mode": "Adopt", "releaseName": env["E2E_HELM_RELEASE"],
                            "releaseNamespace": env["E2E_HELM_NAMESPACE"]}
        spec["upgrade"] = {"paused": True}
    else:
        spec["config"] = {
            "namespace": env["E2E_OPERAND_NAMESPACE"],
            "central": {"replicas": int(env["CENTRAL_REPLICAS"]), "nodeSelector": selector},
            # Each Kind node keeps its database on its own persistent /var volume.
            "ovsOvn": {"hostPaths": {"ovn": "/var/lib/kube-ovn-e2e/ovn"}},
            "agent": {"tunnelInterface": {"default": "eth0"}},
            "networking": {
                "stack": {"ipv4": "IPv4", "ipv6": "IPv6", "dual": "Dual"}[family],
                "pods": {"cidr": cidrs(pods)}, "services": {"cidr": cidrs(services)},
                "tls": {"enabled": True, "secureServing": True},
            },
        }
        if env.get("E2E_IMAGE_REGISTRY"):
            spec["config"]["image"] = {"registry": env["E2E_IMAGE_REGISTRY"]}
    write("installation.json", {"apiVersion": "operator.kubeovn.io/v1alpha1",
                                "kind": "KubeOVNInstallation", "metadata": {"name": "cluster"},
                                "spec": spec})
    # Helm needs null to remove the Chart defaults. The Adopt CR omits config.
    helm_spec = dict(spec, config=None) if "adoption" in spec else spec
    write("values.json", {"operator": operator, "cluster": {"create": True, "spec": helm_spec}})


if __name__ == "__main__":
    main()
