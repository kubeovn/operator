//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/netip"
	"strings"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	appsv1 "k8s.io/api/apps/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	operatorv1 "github.com/kubeovn/kube-ovn-operator/pkg/apis/operator/v1alpha1"
)

const subnetE2EControllerContainer = "kube-ovn-controller"

var subnetE2ECandidates = map[string][]string{
	"v4": {"10.244.0.0/16", "10.245.0.0/16", "172.20.0.0/16", "192.168.200.0/24"},
	"v6": {"fd00:244:1::/112", "fd00:244:2::/112", "fd00:250:1::/112"},
}

type subnetE2EFamily struct {
	key, podsCIDR, gateway, servicesCIDR, joinCIDR string
}

type subnetE2ELiveSnapshot struct {
	UID         types.UID
	Spec        map[string]any
	Allocations map[string]any
}

var _ = ginkgo.Describe("Default Subnet initialization preservation", ginkgo.Label("reconcile"), ginkgo.Serial, func() {
	ginkgo.It("rejects applied Pod CIDR and gateway changes while preserving Subnet state and recovers after restore", func(ctx ginkgo.SpecContext) {
		ready := waitReady(ctx)
		baseline := ready.DeepCopy()
		ginkgo.DeferCleanup(func(ginkgo.SpecContext) {
			cleanupCtx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			subnetE2ERestoreConfig(cleanupCtx, baseline)
		})

		namespace := operandNamespace(ctx)
		subnetName := subnetE2EDefaultSubnetName(ready)
		liveBefore := subnetE2ECapture(ctx, subnetName)
		controllerGeneration, controllerArgs := subnetE2EControllerState(ctx, namespace)
		appliedRevision := *ready.Status.AppliedRevision
		appliedConfigHash := *ready.Status.AppliedConfigHash

		for _, family := range subnetE2EFamilies(ready, liveBefore.Spec) {
			nextCIDR, nextGateway, err := subnetE2EAlternateCIDR(family)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			ginkgo.By("rejecting an applied Pod CIDR change for " + family.key)
			// Move the gateway and clear exclusions tied to the old CIDR so
			// the request reaches the default Subnet preservation check.
			subnetE2EPatchNetwork(ctx, family.key, nextCIDR, nextGateway, true)
			subnetE2EExpectRejected(ctx, "spec.config.networking.pods.cidr."+family.key, appliedRevision, appliedConfigHash)
			subnetE2EExpectPreserved(ctx, namespace, subnetName, liveBefore, controllerGeneration, controllerArgs)
			subnetE2ERestoreConfig(ctx, baseline)

			nextGateway, err = subnetE2EAlternateGateway(family.podsCIDR, family.gateway)
			gomega.Expect(err).NotTo(gomega.HaveOccurred())
			ginkgo.By("rejecting an applied Pod gateway change for " + family.key)
			subnetE2EPatchNetwork(ctx, family.key, family.podsCIDR, nextGateway, false)
			subnetE2EExpectRejected(ctx, "spec.config.networking.pods.gateways."+family.key, appliedRevision, appliedConfigHash)
			subnetE2EExpectPreserved(ctx, namespace, subnetName, liveBefore, controllerGeneration, controllerArgs)

			ginkgo.By("restoring the applied configuration for " + family.key)
			subnetE2ERestoreConfig(ctx, baseline)
			restored := waitReady(ctx)
			gomega.Expect(restored.Status.AppliedRevision).NotTo(gomega.BeNil())
			gomega.Expect(*restored.Status.AppliedRevision).To(gomega.Equal(appliedRevision))
			gomega.Expect(restored.Status.AppliedConfigHash).NotTo(gomega.BeNil())
			gomega.Expect(*restored.Status.AppliedConfigHash).To(gomega.Equal(appliedConfigHash))
		}
	})
})

func subnetE2EDefaultSubnetName(current *operatorv1.KubeOVNInstallation) string {
	name := "ovn-default"
	if cfg := current.Spec.Config; cfg != nil && cfg.Networking != nil && cfg.Networking.Pods != nil && cfg.Networking.Pods.SubnetName != nil {
		if configured := strings.TrimSpace(*cfg.Networking.Pods.SubnetName); configured != "" {
			name = configured
		}
	}
	return name
}

func subnetE2ECapture(ctx context.Context, name string) subnetE2ELiveSnapshot {
	ginkgo.GinkgoHelper()
	var snapshot subnetE2ELiveSnapshot
	gomega.Eventually(func(g gomega.Gomega) {
		live := &unstructured.Unstructured{}
		live.SetGroupVersionKind(schema.GroupVersionKind{Group: "kubeovn.io", Version: "v1", Kind: "Subnet"})
		g.Expect(f.Client.Get(ctx, client.ObjectKey{Name: name}, live)).To(gomega.Succeed())
		spec, found, nestedErr := unstructured.NestedMap(live.Object, "spec")
		g.Expect(nestedErr).NotTo(gomega.HaveOccurred())
		g.Expect(found).To(gomega.BeTrue())
		allocations := map[string]any{}
		for _, field := range []string{"v4usingIPs", "v4usingIPrange", "v6usingIPs", "v6usingIPrange"} {
			value, present, fieldErr := unstructured.NestedFieldCopy(live.Object, "status", field)
			g.Expect(fieldErr).NotTo(gomega.HaveOccurred())
			if present {
				allocations[field] = value
			}
		}
		g.Expect(allocations).NotTo(gomega.BeEmpty(), "the default Subnet status must expose IP allocations")
		snapshot = subnetE2ELiveSnapshot{UID: live.GetUID(), Spec: spec, Allocations: allocations}
	}, timeout, poll).WithContext(ctx).Should(gomega.Succeed())
	return snapshot
}

func subnetE2EControllerState(ctx context.Context, namespace string) (int64, []string) {
	ginkgo.GinkgoHelper()
	deployment := &appsv1.Deployment{}
	gomega.Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: namespace, Name: subnetE2EControllerContainer}, deployment)).To(gomega.Succeed())
	for _, container := range deployment.Spec.Template.Spec.Containers {
		if container.Name == subnetE2EControllerContainer {
			return deployment.Generation, append([]string(nil), container.Args...)
		}
	}
	ginkgo.Fail("kube-ovn-controller Deployment has no " + subnetE2EControllerContainer + " container")
	return 0, nil
}

func subnetE2EFamilies(current *operatorv1.KubeOVNInstallation, subnetSpec map[string]any) []subnetE2EFamily {
	ginkgo.GinkgoHelper()
	gomega.Expect(current.Spec.Config).NotTo(gomega.BeNil(), "a ready Installation requires spec.config")
	keys := subnetE2EActiveFamilies(current, subnetSpec)
	gomega.Expect(keys).NotTo(gomega.BeEmpty(), "the default Subnet must expose at least one address family")
	defaults := map[string]subnetE2EFamily{
		"v4": {key: "v4", podsCIDR: "10.16.0.0/16", gateway: "10.16.0.1", servicesCIDR: "10.96.0.0/12", joinCIDR: "100.64.0.0/16"},
		"v6": {key: "v6", podsCIDR: "fd00:10:16::/112", gateway: "fd00:10:16::1", servicesCIDR: "fd00:10:96::/112", joinCIDR: "fd00:100:64::/112"},
	}
	families := make([]subnetE2EFamily, 0, len(keys))
	for _, key := range keys {
		family := defaults[key]
		choose := func(v4, v6 *string, fallback string) string {
			value := v6
			if key == "v4" {
				value = v4
			}
			if value == nil || strings.TrimSpace(*value) == "" {
				return fallback
			}
			return *value
		}
		if networking := current.Spec.Config.Networking; networking != nil {
			if pods := networking.Pods; pods != nil {
				if pods.CIDR != nil {
					family.podsCIDR = choose(pods.CIDR.V4, pods.CIDR.V6, family.podsCIDR)
				}
				if pods.Gateways != nil {
					family.gateway = choose(pods.Gateways.V4, pods.Gateways.V6, family.gateway)
				}
			}
			if networking.Services != nil && networking.Services.CIDR != nil {
				family.servicesCIDR = choose(networking.Services.CIDR.V4, networking.Services.CIDR.V6, family.servicesCIDR)
			}
			if networking.Join != nil && networking.Join.CIDR != nil {
				family.joinCIDR = choose(networking.Join.CIDR.V4, networking.Join.CIDR.V6, family.joinCIDR)
			}
		}
		families = append(families, family)
	}
	return families
}

func subnetE2EActiveFamilies(current *operatorv1.KubeOVNInstallation, subnetSpec map[string]any) []string {
	if networking := current.Spec.Config.Networking; networking != nil && networking.Stack != nil {
		switch *networking.Stack {
		case operatorv1.NetworkStackIPv4:
			return []string{"v4"}
		case operatorv1.NetworkStackIPv6:
			return []string{"v6"}
		case operatorv1.NetworkStackDual:
			return []string{"v4", "v6"}
		}
	}
	switch protocol, _ := subnetSpec["protocol"].(string); protocol {
	case "IPv4":
		return []string{"v4"}
	case "IPv6":
		return []string{"v6"}
	case "Dual":
		return []string{"v4", "v6"}
	}
	raw, _ := subnetSpec["cidrBlock"].(string)
	hasV4, hasV6 := false, false
	for _, value := range strings.Split(raw, ",") {
		if prefix, err := netip.ParsePrefix(strings.TrimSpace(value)); err == nil {
			hasV4 = hasV4 || prefix.Addr().Is4()
			hasV6 = hasV6 || prefix.Addr().Is6()
		}
	}
	switch {
	case hasV4 && hasV6:
		return []string{"v4", "v6"}
	case hasV6:
		return []string{"v6"}
	case hasV4:
		return []string{"v4"}
	default:
		return nil
	}
}

func subnetE2EAlternateCIDR(family subnetE2EFamily) (string, string, error) {
	occupied := []netip.Prefix{}
	for _, raw := range []string{family.podsCIDR, family.servicesCIDR, family.joinCIDR} {
		prefix, err := netip.ParsePrefix(raw)
		if err != nil {
			return "", "", fmt.Errorf("parse configured CIDR %q: %w", raw, err)
		}
		occupied = append(occupied, prefix.Masked())
	}
	for _, raw := range subnetE2ECandidates[family.key] {
		candidate, err := netip.ParsePrefix(raw)
		if err != nil {
			return "", "", fmt.Errorf("parse candidate CIDR %q: %w", raw, err)
		}
		candidate = candidate.Masked()
		overlaps := false
		for _, other := range occupied {
			if candidate.Overlaps(other) {
				overlaps = true
				break
			}
		}
		if overlaps {
			continue
		}
		gateway := candidate.Addr().Next()
		if gateway.IsValid() && candidate.Contains(gateway) {
			return candidate.String(), gateway.String(), nil
		}
	}
	return "", "", fmt.Errorf("no candidate CIDR avoids the configured %s network ranges", family.key)
}

func subnetE2EAlternateGateway(cidr, currentGateway string) (string, error) {
	prefix, err := netip.ParsePrefix(cidr)
	if err != nil {
		return "", fmt.Errorf("parse Pod CIDR %q: %w", cidr, err)
	}
	current, err := netip.ParseAddr(currentGateway)
	if err != nil {
		return "", fmt.Errorf("parse current gateway %q: %w", currentGateway, err)
	}
	prefix = prefix.Masked()
	broadcastBytes := append([]byte(nil), prefix.Addr().AsSlice()...)
	for bit := prefix.Bits(); bit < len(broadcastBytes)*8; bit++ {
		broadcastBytes[bit/8] |= 1 << (7 - bit%8)
	}
	broadcast, _ := netip.AddrFromSlice(broadcastBytes)
	candidate := prefix.Addr()
	for range 16 {
		candidate = candidate.Next()
		if !candidate.IsValid() || !prefix.Contains(candidate) {
			break
		}
		if candidate != current && (!candidate.Is4() || candidate != broadcast) {
			return candidate.String(), nil
		}
	}
	return "", fmt.Errorf("no alternative gateway exists in %s besides %s", cidr, currentGateway)
}

func subnetE2EPatchNetwork(ctx context.Context, family, cidr, gateway string, clearExclusions bool) {
	ginkgo.GinkgoHelper()
	pods := map[string]any{
		"cidr":     map[string]any{family: cidr},
		"gateways": map[string]any{family: gateway},
	}
	if clearExclusions {
		pods["excludeIps"] = ""
	}
	payload, err := json.Marshal(map[string]any{
		"spec": map[string]any{
			"config": map[string]any{
				"networking": map[string]any{
					"pods": pods,
				},
			},
		},
	})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	patchInstallation(ctx, string(payload))
}

func subnetE2EExpectRejected(ctx context.Context, field string, revision int64, configHash string) {
	ginkgo.GinkgoHelper()
	gomega.Eventually(func(g gomega.Gomega) {
		current := &operatorv1.KubeOVNInstallation{}
		g.Expect(f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, current)).To(gomega.Succeed())
		g.Expect(current.Status.ObservedGeneration).NotTo(gomega.BeNil())
		g.Expect(*current.Status.ObservedGeneration).To(gomega.Equal(current.Generation))
		degraded := apimeta.FindStatusCondition(current.Status.Conditions, "Degraded")
		g.Expect(degraded).NotTo(gomega.BeNil())
		g.Expect(degraded.Status).To(gomega.Equal(metav1.ConditionTrue))
		diagnostic := degraded.Reason + " " + degraded.Message
		g.Expect(diagnostic).To(gomega.ContainSubstring("UnsafeDefaultSubnetChange"))
		g.Expect(diagnostic).To(gomega.ContainSubstring(field))
		g.Expect(current.Status.AppliedRevision).NotTo(gomega.BeNil())
		g.Expect(*current.Status.AppliedRevision).To(gomega.Equal(revision))
		g.Expect(current.Status.AppliedConfigHash).NotTo(gomega.BeNil())
		g.Expect(*current.Status.AppliedConfigHash).To(gomega.Equal(configHash))
	}, timeout, poll).WithContext(ctx).Should(gomega.Succeed())
}

func subnetE2EExpectPreserved(ctx context.Context, namespace, subnetName string, before subnetE2ELiveSnapshot, controllerGeneration int64, controllerArgs []string) {
	ginkgo.GinkgoHelper()
	after := subnetE2ECapture(ctx, subnetName)
	gomega.Expect(after.UID).To(gomega.Equal(before.UID), "the default Subnet was recreated")
	gomega.Expect(after.Spec).To(gomega.Equal(before.Spec), "the default Subnet spec changed")
	gomega.Expect(after.Allocations).To(gomega.Equal(before.Allocations), "default Subnet allocations changed")
	generation, args := subnetE2EControllerState(ctx, namespace)
	gomega.Expect(generation).To(gomega.Equal(controllerGeneration), "the Controller Deployment was updated")
	gomega.Expect(args).To(gomega.Equal(controllerArgs), "Controller initialization arguments changed")
}

func subnetE2ERestoreConfig(ctx context.Context, baseline *operatorv1.KubeOVNInstallation) {
	ginkgo.GinkgoHelper()
	gomega.Eventually(func(g gomega.Gomega) {
		current := &operatorv1.KubeOVNInstallation{}
		g.Expect(f.Client.Get(ctx, client.ObjectKey{Name: operatorv1.InstallationName}, current)).To(gomega.Succeed())
		previous := current.DeepCopy()
		if baseline.Spec.Config == nil {
			current.Spec.Config = nil
		} else {
			current.Spec.Config = baseline.Spec.Config.DeepCopy()
		}
		g.Expect(f.Client.Patch(ctx, current, client.MergeFrom(previous))).To(gomega.Succeed())
	}, timeout, poll).WithContext(ctx).Should(gomega.Succeed())
	waitReady(ctx)
}
