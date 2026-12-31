package model

import (
	"strings"

	"k8s.io/apimachinery/pkg/util/version"
)

// ComponentVersion returns the three numeric parts used for managed upgrades.
// Keep the original tag for images, applied snapshots and status.
func ComponentVersion(tag string) *version.Version {
	v, err := version.ParseSemantic(tag)
	if err != nil || !strings.HasPrefix(tag, "v") {
		return nil
	}
	return version.MajorMinor(v.Major(), v.Minor()).WithPatch(v.Patch())
}

// SameComponentVersion also permits exact matches for development tags.
func SameComponentVersion(a, b string) bool {
	if a == b {
		return true
	}
	from, to := ComponentVersion(a), ComponentVersion(b)
	return from != nil && to != nil && from.EqualTo(to)
}
