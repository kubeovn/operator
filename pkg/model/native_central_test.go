package model

import "testing"

func TestStandaloneHealthyRequiresMatchingStoragePath(t *testing.T) {
	for _, tc := range []struct {
		bound, observed string
		healthy         bool
	}{
		{"/etc/origin/ovn", "/etc/origin/ovn", true},
		{"/srv/ovn/", "/srv/ovn", true},
		{"/etc/origin/ovn", "/srv/ovn", false},
		{"", "", false},
	} {
		b := Binding{Standalone: true, StoragePath: tc.bound}
		o := Observation{Standalone: true, StoragePath: tc.observed, NB: Database{Connected: true}, SB: Database{Connected: true}}
		if got := o.StandaloneHealthy(b); got != tc.healthy {
			t.Errorf("bound path %q, observed path %q: healthy=%t, want %t", tc.bound, tc.observed, got, tc.healthy)
		}
	}
}
