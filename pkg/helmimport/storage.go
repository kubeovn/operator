package helmimport

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"strconv"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/json"
	"k8s.io/apimachinery/pkg/util/version"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Decode only the parts of release.Release used as evidence. In particular,
// hooks, notes and chart files must never enter the source inventory or CR.
type release struct {
	Name      string `json:"name"`
	Namespace string `json:"namespace"`
	Manifest  string `json:"manifest"`
	Version   int64  `json:"version"`
	Info      struct {
		Status string `json:"status"`
	} `json:"info"`
	Chart struct {
		Metadata struct {
			Name       string `json:"name"`
			Version    string `json:"version"`
			AppVersion string `json:"appVersion"`
			Type       string `json:"type"`
		} `json:"metadata"`
		Values map[string]any `json:"values"`
	} `json:"chart"`
	Config map[string]any `json:"config"`
}

func deployed(ctx context.Context, reader client.Reader, name, namespace string) (*release, error) {
	if name == "" || namespace == "" {
		return nil, errors.New("helm release name and storage namespace are required")
	}
	opts := []client.ListOption{client.InNamespace(namespace), client.MatchingLabels{"owner": "helm", "name": name}}
	var secrets corev1.SecretList
	var maps corev1.ConfigMapList
	if err := reader.List(ctx, &secrets, opts...); err != nil {
		return nil, fmt.Errorf("list Helm Secrets: %w", err)
	}
	if err := reader.List(ctx, &maps, opts...); err != nil {
		return nil, fmt.Errorf("list Helm ConfigMaps: %w", err)
	}
	if len(secrets.Items) > 0 && len(maps.Items) > 0 {
		return nil, errors.New("ambiguous Helm storage: both Secret and ConfigMap histories exist")
	}

	var current *release
	var latest int64
	var state string
	for i := 0; i < len(secrets.Items)+len(maps.Items); i++ {
		var obj client.Object
		var encoded string
		if len(secrets.Items) > 0 {
			s := &secrets.Items[i]
			if s.Type != "helm.sh/release.v1" {
				return nil, fmt.Errorf("unsupported Helm Secret type on %s", s.Name)
			}
			obj, encoded = s, string(s.Data["release"])
		} else {
			cm := &maps.Items[i]
			obj, encoded = cm, cm.Data["release"]
		}
		labels := obj.GetLabels()
		rev, err := strconv.ParseInt(labels["version"], 10, 64)
		if err != nil || rev < 1 || obj.GetName() != fmt.Sprintf("sh.helm.release.v1.%s.v%d", name, rev) || obj.GetDeletionTimestamp() != nil {
			return nil, fmt.Errorf("invalid Helm revision metadata on %s", obj.GetName())
		}
		if rev > latest {
			latest, state = rev, labels["status"]
		}
		if labels["status"] != "deployed" {
			continue
		}
		if current != nil {
			return nil, errors.New("multiple deployed Helm revisions")
		}
		r, err := decodeRelease(encoded)
		if err != nil {
			return nil, fmt.Errorf("read Helm revision %d: %w", rev, err)
		}
		if r.Name != name || r.Namespace != namespace || r.Version != rev || r.Info.Status != "deployed" {
			return nil, fmt.Errorf("deployed Helm revision %d disagrees with storage name, namespace, version or status", rev)
		}
		meta := r.Chart.Metadata
		switch meta.Name {
		case "kube-ovn", "kube-ovn-v2", "cpaas-kube-ovn":
		default:
			return nil, errors.New("unsupported Helm chart for Kube-OVN adoption")
		}
		if _, err := version.ParseSemantic(meta.Version); err != nil || (meta.Type != "" && meta.Type != "application") {
			return nil, errors.New("invalid Kube-OVN chart version or type")
		}
		current = r
	}
	// A failed upgrade can leave the last deployed revision intact. A pending
	// operation or uninstall cannot prove that the writer has drained.
	if current == nil || (state != "deployed" && state != "failed") {
		return nil, fmt.Errorf("no stable deployed Helm release for %s/%s", namespace, name)
	}
	return current, nil
}

// The Kubernetes client has already decoded Secret.data's outer base64.
// Both Helm v3 drivers store a second, Helm-specific base64 string. Pre-gzip
// Helm records contain JSON directly inside that encoding.
func decodeRelease(encoded string) (*release, error) {
	data, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return nil, errors.New("invalid Helm release base64")
	}
	if bytes.HasPrefix(data, []byte{0x1f, 0x8b, 0x08}) {
		gz, err := gzip.NewReader(bytes.NewReader(data))
		if err != nil {
			return nil, errors.New("invalid Helm release gzip header")
		}
		defer gz.Close()
		// Bound decompression of untrusted release storage, including embedded CRDs.
		const maxBytes = 64 << 20
		data, err = io.ReadAll(io.LimitReader(gz, maxBytes+1))
		if err != nil || len(data) > maxBytes {
			return nil, errors.New("corrupt or oversized Helm release gzip data")
		}
	}
	var out release
	if err := json.Unmarshal(data, &out); err != nil {
		return nil, errors.New("invalid Helm release JSON")
	}
	return &out, nil
}
