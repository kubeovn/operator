package model

import (
	"net/netip"
	"path"

	corev1 "k8s.io/api/core/v1"
)

// MatchesPodAddress accepts either address family on a host-network Pod.
// An adopted binding can use a Node's secondary InternalIP.
func (b Binding) MatchesPodAddress(pod *corev1.Pod) bool {
	address, err := netip.ParseAddr(b.Address)
	if err != nil || pod == nil {
		return false
	}
	matches := func(value string) bool {
		ip, err := netip.ParseAddr(value)
		return err == nil && ip.Unmap() == address.Unmap()
	}
	if matches(pod.Status.PodIP) {
		return true
	}
	for _, ip := range pod.Status.PodIPs {
		if matches(ip.IP) {
			return true
		}
	}
	return false
}

// A single server can still have existing Raft data. Only a fresh selection
// or a verified import can establish a standalone binding.
func Standalone(bindings []Binding) bool {
	return len(bindings) == 1 && bindings[0].Standalone
}

func (b Binding) HasRaftIDs() bool {
	return b.NBCID != "" || b.NBSID != "" || b.SBCID != "" || b.SBSID != ""
}

func (b Binding) MatchesStoragePath(observed string) bool {
	return b.StoragePath != "" && observed != "" && path.Clean(b.StoragePath) == path.Clean(observed)
}

func (o Observation) StandaloneHealthy(b Binding) bool {
	return b.Standalone && !b.HasRaftIDs() && o.Standalone && o.NB.Connected && o.SB.Connected &&
		b.MatchesStoragePath(o.StoragePath)
}

func CentralStatusMode(bindings []Binding) string {
	if Standalone(bindings) {
		return "Standalone"
	}
	return "Cluster"
}
