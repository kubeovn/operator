package ovntls

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
	"github.com/kubeovn/kube-ovn-operator/pkg/resource"
)

type tlsTestWriter struct {
	pass             *model.Pass
	calls            []string
	loseNextResponse bool
}

func (w *tlsTestWriter) Ensure(ctx context.Context, desired client.Object) (bool, error) {
	w.calls = append(w.calls, desired.GetName())
	if desired.GetOwnerReferences() == nil {
		desired.SetOwnerReferences([]metav1.OwnerReference{model.Owner(w.pass.UID)})
	}
	annotations := desired.GetAnnotations()
	if annotations == nil {
		annotations = map[string]string{}
	}
	annotations[model.Group+"/installation-uid"] = string(w.pass.UID)
	desired.SetAnnotations(annotations)

	key := model.Key("Secret", desired.GetNamespace(), desired.GetName())
	expectedUID := types.UID("")
	tracked := false
	if w.pass.State != nil {
		if entry, ok := w.pass.State.Inventory[key]; ok {
			expectedUID = entry.UID
			tracked = true
		} else {
			expectedUID = w.pass.State.Source[key]
		}
	}
	adopt := !tracked && expectedUID != ""
	result, changed, err := resource.Apply(ctx, w.pass.Client, desired, nil, expectedUID, adopt)
	if err != nil {
		return false, err
	}
	if changed && w.loseNextResponse {
		w.loseNextResponse = false
		return false, context.DeadlineExceeded
	}
	if w.pass.State != nil {
		w.pass.State.Inventory[key] = model.Entry{
			APIVersion: "v1", Kind: "Secret", Namespace: desired.GetNamespace(),
			Name: desired.GetName(), UID: result.GetUID(),
		}
	}
	return changed, nil
}

func (w *tlsTestWriter) Delete(context.Context, model.Entry) (bool, error) {
	return false, errors.New("unexpected delete")
}

func (w *tlsTestWriter) Save(context.Context) error  { return nil }
func (w *tlsTestWriter) Check(context.Context) error { return nil }

func newTLSFixture(t *testing.T, cfg map[string]any) (*model.Pass, *tlsTestWriter, *fake.ClientBuilder) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	uidCounter := 0
	builder := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			uidCounter++
			if obj.GetUID() == "" {
				obj.SetUID(types.UID(fmt.Sprintf("secret-uid-%d", uidCounter)))
			}
			return c.Create(ctx, obj, opts...)
		},
	})
	p := &model.Pass{
		RenderInput: model.RenderInput{
			Namespace: "kube-system",
			UID:       types.UID("installation-uid"),
			Config:    cfg,
		},
		State:   model.NewState("installation-uid"),
		Managed: true,
		Status:  map[string]any{},
		Now:     time.Date(2026, 12, 21, 8, 0, 0, 0, time.UTC),
		DB:      nil,
	}
	writer := &tlsTestWriter{pass: p}
	p.Writer = writer
	return p, writer, builder
}

func buildTLSClient(t *testing.T, builder *fake.ClientBuilder, objects ...client.Object) client.Client {
	t.Helper()
	if len(objects) > 0 {
		builder = builder.WithObjects(objects...)
	}
	return builder.Build()
}

func enabledTLSConfig() map[string]any {
	return map[string]any{
		"networking": map[string]any{
			"tls": map[string]any{"enabled": true},
		},
	}
}

func TestReconcileDisabledTLSDoesNotCreateCredentials(t *testing.T) {
	cfg := map[string]any{
		"networking": map[string]any{
			"tls": map[string]any{
				"enabled":       false,
				"secureServing": true,
				"minVersion":    "TLS12",
			},
		},
	}
	p, writer, builder := newTLSFixture(t, cfg)
	p.Client = buildTLSClient(t, builder)
	result, err := Reconcile(t.Context(), p)
	if err != nil || !result.Done {
		t.Fatalf("Reconcile() = (%+v, %v), want done", result, err)
	}
	if len(writer.calls) != 0 {
		t.Fatalf("writer calls = %v, want none", writer.calls)
	}
	var secret corev1.Secret
	err = p.Client.Get(t.Context(), client.ObjectKey{Namespace: p.Namespace, Name: SecretName}, &secret)
	if !apierrors.IsNotFound(err) {
		t.Fatalf("get disabled TLS Secret error = %v, want NotFound", err)
	}
	status := p.Status["tls"].(map[string]any)
	if status["effectiveEnabled"] != false || len(status) != 1 {
		t.Fatalf("TLS status = %#v, want only effectiveEnabled=false", status)
	}
	if p.State.TLSInitialized {
		t.Fatal("TLSInitialized = true with TLS disabled")
	}
}

func TestReconcileDisabledTLSLeavesExistingSecretUntouched(t *testing.T) {
	p, writer, builder := newTLSFixture(t, map[string]any{
		"networking": map[string]any{"tls": map[string]any{"enabled": false, "secureServing": true}},
	})
	data, hash, err := generateSecretData(p.Now)
	if err != nil {
		t.Fatal(err)
	}
	existing := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: SecretName, Namespace: p.Namespace, UID: "existing-tls",
			Annotations: map[string]string{CertificateHashAnnotation: hash},
		},
		Data: data,
	}
	p.Client = buildTLSClient(t, builder, existing)
	if result, err := Reconcile(t.Context(), p); err != nil || !result.Done {
		t.Fatalf("Reconcile() = (%+v, %v), want done", result, err)
	}
	if len(writer.calls) != 0 {
		t.Fatalf("writer calls = %v, want none", writer.calls)
	}
	live := getSecret(t, p.Client, p.Namespace)
	if !equalData(live.Data, data) || live.Annotations[CertificateHashAnnotation] != hash {
		t.Fatal("disabled TLS reconciliation mutated an existing Secret")
	}
}

func TestReconcileRejectsNonBooleanTLSMode(t *testing.T) {
	cfg := map[string]any{"networking": map[string]any{"tls": map[string]any{"enabled": "true"}}}
	p, writer, builder := newTLSFixture(t, cfg)
	p.Client = buildTLSClient(t, builder)
	result, err := Reconcile(t.Context(), p)
	if err != nil {
		t.Fatalf("Reconcile() error = %v", err)
	}
	if result.Done || result.Reason != invalidReason {
		t.Fatalf("Reconcile() = %+v, want %s", result, invalidReason)
	}
	if len(writer.calls) != 0 {
		t.Fatalf("writer calls = %v, want none", writer.calls)
	}
	if p.Status["tls"].(map[string]any)["effectiveEnabled"] != false {
		t.Fatalf("TLS status = %#v", p.Status["tls"])
	}
}

func TestReconcileInitializesTLSOnceAndPreservesNativeRotation(t *testing.T) {
	p, writer, builder := newTLSFixture(t, enabledTLSConfig())
	p.Client = buildTLSClient(t, builder)
	result, err := Reconcile(t.Context(), p)
	if err != nil || !result.Done || !result.Changed {
		t.Fatalf("first Reconcile() = (%+v, %v), want done+changed", result, err)
	}
	secret := getSecret(t, p.Client, p.Namespace)
	assertGeneratedSecret(t, &secret)
	if !p.State.TLSInitialized {
		t.Fatal("TLSInitialized = false after fresh initialization")
	}
	assertTLSStatusMatchesSecret(t, p, &secret)

	firstData := cloneData(secret.Data)
	firstHash := secret.Annotations[CertificateHashAnnotation]
	if firstHash == "" || firstHash != certificateHash(firstData) {
		t.Fatalf("hash annotation = %q, want %q", firstHash, certificateHash(firstData))
	}
	if owners := secret.OwnerReferences; len(owners) != 1 || owners[0].UID != p.UID || owners[0].Kind != "KubeOVNInstallation" {
		t.Fatalf("owner references = %#v", owners)
	}
	if _, exists := secret.Data["tls.crt"]; exists {
		t.Fatal("Secret contains unexpected tls.crt key")
	}

	writer.calls = nil
	result, err = Reconcile(t.Context(), p)
	if err != nil || !result.Done || result.Changed {
		t.Fatalf("second Reconcile() = (%+v, %v), want done unchanged", result, err)
	}
	unchanged := getSecret(t, p.Client, p.Namespace)
	if !equalData(unchanged.Data, firstData) {
		t.Fatal("second reconciliation regenerated TLS material")
	}

	rotated, rotatedHash, err := generateSecretData(p.Now.Add(48 * time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	unchanged.Data = rotated
	if unchanged.Annotations == nil {
		unchanged.Annotations = map[string]string{}
	}
	unchanged.Annotations[CertificateHashAnnotation] = rotatedHash
	if err := p.Client.Update(t.Context(), &unchanged); err != nil {
		t.Fatal(err)
	}
	p.Now = p.Now.Add(72 * time.Hour)
	writer.calls = nil
	result, err = Reconcile(t.Context(), p)
	if err != nil || !result.Done {
		t.Fatalf("rotation Reconcile() = (%+v, %v)", result, err)
	}
	afterRotation := getSecret(t, p.Client, p.Namespace)
	if !equalData(afterRotation.Data, rotated) {
		t.Fatal("Operator overwrote native certificate rotation")
	}
	if afterRotation.Annotations[CertificateHashAnnotation] != rotatedHash {
		t.Fatalf("rotation annotation = %q, want %q", afterRotation.Annotations[CertificateHashAnnotation], rotatedHash)
	}
	assertTLSStatusMatchesSecret(t, p, &afterRotation)

	// A pause must still publish native rotation, even with a pending config edit.
	p.Managed, p.Config, p.Status, writer.calls = false, nil, nil, nil
	result, err = Reconcile(t.Context(), p)
	if err != nil || !result.Done || result.Changed || len(writer.calls) != 0 {
		t.Fatalf("unmanaged observation = (%+v, %v), writes %v", result, err, writer.calls)
	}
	assertTLSStatusMatchesSecret(t, p, &afterRotation)
}

func TestUnmanagedNeverCreatesTLSSecret(t *testing.T) {
	p, writer, builder := newTLSFixture(t, enabledTLSConfig())
	p.Client, p.Managed = buildTLSClient(t, builder), false
	for _, initialized := range []bool{false, true} {
		p.State.TLSInitialized = initialized
		result, err := Reconcile(t.Context(), p)
		if err != nil || result.Done == initialized || result.Changed || len(writer.calls) != 0 {
			t.Fatalf("initialized=%t, result=(%+v, %v), writes %v", initialized, result, err, writer.calls)
		}
		if initialized && result.Reason != invalidReason {
			t.Fatalf("missing initialized Secret: %+v", result)
		}
	}
}

func TestReconcileResumesInterruptedCreateWithoutRegenerating(t *testing.T) {
	p, writer, builder := newTLSFixture(t, enabledTLSConfig())
	p.Client = buildTLSClient(t, builder)
	writer.loseNextResponse = true

	result, err := Reconcile(t.Context(), p)
	if !errors.Is(err, context.DeadlineExceeded) || result.Done {
		t.Fatalf("lost-response Reconcile() = (%+v, %v), want deadline exceeded", result, err)
	}
	created := getSecret(t, p.Client, p.Namespace)
	if p.State.TLSInitialized {
		t.Fatal("TLSInitialized persisted before failed create response was resolved")
	}
	originalData := cloneData(created.Data)

	result, err = Reconcile(t.Context(), p)
	if err != nil || !result.Done {
		t.Fatalf("recovery Reconcile() = (%+v, %v), want done", result, err)
	}
	recovered := getSecret(t, p.Client, p.Namespace)
	if !equalData(originalData, recovered.Data) {
		t.Fatal("interrupted create generated replacement credentials")
	}
	if !p.State.TLSInitialized {
		t.Fatal("TLSInitialized = false after recovered create")
	}
}

func TestReconcileNeverRecreatesMissingInitializedSecret(t *testing.T) {
	tests := []struct {
		name  string
		setup func(*model.Pass)
	}{
		{name: "initialized", setup: func(p *model.Pass) { p.State.TLSInitialized = true }},
		{name: "recorded create missing", setup: func(p *model.Pass) {
			p.State.Inventory[model.Key("Secret", p.Namespace, SecretName)] = model.Entry{
				APIVersion: "v1", Kind: "Secret", Namespace: p.Namespace, Name: SecretName, UID: "recorded-secret",
			}
		}},
		{name: "committed", setup: func(p *model.Pass) { p.State.Applied = &model.Snapshot{} }},
		{name: "adoption", setup: func(p *model.Pass) {
			p.Legacy = true
			p.State.Adoption["releaseName"] = "kube-ovn"
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			p, writer, builder := newTLSFixture(t, enabledTLSConfig())
			p.Client = buildTLSClient(t, builder)
			test.setup(p)
			p.Status["tls"] = map[string]any{
				"effectiveEnabled": true,
				"notAfterTime":     p.Now.Add(24 * time.Hour).Format(time.RFC3339),
			}
			result, err := Reconcile(t.Context(), p)
			if err != nil {
				t.Fatalf("Reconcile() error = %v", err)
			}
			if result.Done || result.Reason != invalidReason {
				t.Fatalf("Reconcile() = %+v, want %s", result, invalidReason)
			}
			if len(writer.calls) != 0 {
				t.Fatalf("writer calls = %v, want no replacement creation", writer.calls)
			}
			status := p.Status["tls"].(map[string]any)
			if status["effectiveEnabled"] != false || len(status) != 1 {
				t.Fatalf("TLS status = %#v, want observed disabled", status)
			}
		})
	}
}

func TestReconcileRejectsInvalidSecretWithoutMutationOrLeak(t *testing.T) {
	now := time.Date(2026, 12, 21, 8, 0, 0, 0, time.UTC)
	valid, _, err := generateSecretData(now)
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name   string
		mutate func(map[string][]byte)
	}{
		{name: "missing private key", mutate: func(data map[string][]byte) { delete(data, keyKeyName) }},
		{name: "malformed CA", mutate: func(data map[string][]byte) { data[caKeyName] = []byte("not a certificate") }},
		{name: "non-CA trust root", mutate: func(data map[string][]byte) {
			nonCA := customCertificateData(t, certificateOptions{now: now, caNotCA: true})
			data[caKeyName] = nonCA[caKeyName]
		}},
		{name: "untrusted CA", mutate: func(data map[string][]byte) {
			other, _, genErr := generateSecretData(now)
			if genErr != nil {
				t.Fatal(genErr)
			}
			data[caKeyName] = other[caKeyName]
		}},
		{name: "mismatched key", mutate: func(data map[string][]byte) {
			other, _, genErr := generateSecretData(now)
			if genErr != nil {
				t.Fatal(genErr)
			}
			data[keyKeyName] = other[keyKeyName]
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			data := cloneData(valid)
			test.mutate(data)
			invalid := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Name: SecretName, Namespace: "kube-system", UID: "foreign-secret"},
				Type:       corev1.SecretTypeOpaque,
				Data:       data,
			}
			p, writer, builder := newTLSFixture(t, enabledTLSConfig())
			p.Client = buildTLSClient(t, builder, invalid)
			original := cloneData(invalid.Data)
			p.Status["tls"] = map[string]any{
				"effectiveEnabled": true,
				"notAfterTime":     p.Now.Add(24 * time.Hour).Format(time.RFC3339),
			}
			result, err := Reconcile(t.Context(), p)
			if err != nil {
				t.Fatalf("Reconcile() error = %v", err)
			}
			if result.Done || result.Reason != invalidReason {
				t.Fatalf("Reconcile() = %+v, want %s", result, invalidReason)
			}
			if len(writer.calls) != 0 {
				t.Fatalf("writer calls = %v, want none", writer.calls)
			}
			live := getSecret(t, p.Client, p.Namespace)
			if !equalData(live.Data, original) {
				t.Fatal("invalid Secret was mutated")
			}
			assertNoSecretMaterial(t, p, result, live.Data)
		})
	}
}

func TestReconcileAdoptsValidSecretAndPreservesMaterial(t *testing.T) {
	p, writer, builder := newTLSFixture(t, enabledTLSConfig())
	data, hash, err := generateSecretData(p.Now.Add(-24 * time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	base := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: SecretName, Namespace: p.Namespace, UID: "source-secret-uid",
			Annotations: map[string]string{CertificateHashAnnotation: hash},
		},
		Type: corev1.SecretTypeTLS,
		Data: data,
	}
	p.Client = buildTLSClient(t, builder, base)
	p.Legacy = true
	p.State.Source[model.Key("Secret", p.Namespace, SecretName)] = base.UID

	result, err := Reconcile(t.Context(), p)
	if err != nil || !result.Done {
		t.Fatalf("Reconcile() = (%+v, %v), want done", result, err)
	}
	adopted := getSecret(t, p.Client, p.Namespace)
	if !equalData(adopted.Data, data) {
		t.Fatal("adoption altered Secret material")
	}
	if adopted.Type != corev1.SecretTypeTLS {
		t.Fatalf("adopted Secret type = %q, want preserved TLS", adopted.Type)
	}
	if adopted.Annotations[CertificateHashAnnotation] != hash {
		t.Fatalf("adoption altered hash annotation: %#v", adopted.Annotations)
	}
	if len(adopted.OwnerReferences) != 1 || adopted.OwnerReferences[0].UID != p.UID {
		t.Fatalf("adopted owner references = %#v", adopted.OwnerReferences)
	}
	if entries := writer.calls; len(entries) != 1 || entries[0] != SecretName {
		t.Fatalf("writer calls = %v", entries)
	}
}

func TestReconcileObservesNativeRecreationWithNewUID(t *testing.T) {
	p, writer, builder := newTLSFixture(t, enabledTLSConfig())
	p.Client = buildTLSClient(t, builder)
	if result, err := Reconcile(t.Context(), p); err != nil || !result.Done {
		t.Fatalf("initial Reconcile() = (%+v, %v)", result, err)
	}
	old := getSecret(t, p.Client, p.Namespace)
	if err := p.Client.Delete(t.Context(), &old); err != nil {
		t.Fatal(err)
	}
	nativeData, nativeHash, err := generateSecretData(p.Now.Add(24 * time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	native := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name: SecretName, Namespace: p.Namespace, UID: "native-recreated-uid",
			Annotations: map[string]string{CertificateHashAnnotation: nativeHash},
		},
		Type: corev1.SecretTypeOpaque,
		Data: nativeData,
	}
	if err := p.Client.Create(t.Context(), native); err != nil {
		t.Fatal(err)
	}
	p.Now = p.Now.Add(25 * time.Hour)
	writer.calls = nil

	result, err := Reconcile(t.Context(), p)
	if err != nil || !result.Done {
		t.Fatalf("recreated Reconcile() = (%+v, %v), want done", result, err)
	}
	if len(writer.calls) != 0 {
		t.Fatalf("writer calls after native recreation = %v, want none", writer.calls)
	}
	live := getSecret(t, p.Client, p.Namespace)
	if !equalData(live.Data, nativeData) || live.Annotations[CertificateHashAnnotation] != nativeHash {
		t.Fatal("native-recreated Secret was altered")
	}
	if _, tracked := p.State.Inventory[model.Key("Secret", p.Namespace, SecretName)]; tracked {
		t.Fatal("stale inventory entry retained after native Secret recreation")
	}
	assertTLSStatusMatchesSecret(t, p, &live)
}

func TestReconcileRejectsUntrackedExistingSecretOnFreshInstall(t *testing.T) {
	p, writer, builder := newTLSFixture(t, enabledTLSConfig())
	data, _, err := generateSecretData(p.Now)
	if err != nil {
		t.Fatal(err)
	}
	foreign := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: SecretName, Namespace: p.Namespace, UID: "foreign-secret"},
		Data:       data,
	}
	p.Client = buildTLSClient(t, builder, foreign)
	if _, err := Reconcile(t.Context(), p); err == nil {
		t.Fatal("Reconcile() succeeded for unrecorded existing Secret")
	}
	if len(writer.calls) != 0 {
		t.Fatalf("writer calls = %v, want none", writer.calls)
	}
}

func TestValidateSecretCompatibilityAndValidity(t *testing.T) {
	now := time.Date(2026, 12, 21, 8, 0, 0, 0, time.UTC)
	valid, _, err := generateSecretData(now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := validateSecret(&corev1.Secret{Data: valid}, now); err != nil {
		t.Fatalf("valid generated Secret rejected: %v", err)
	}
	legacy := customCertificateData(t, certificateOptions{now: now, omitSAN: true})
	if _, err := validateSecret(&corev1.Secret{Data: legacy}, now); err != nil {
		t.Fatalf("legacy CN-only certificate rejected: %v", err)
	}
	wrongSAN := customCertificateData(t, certificateOptions{now: now, dnsNames: []string{"other"}})
	if _, err := validateSecret(&corev1.Secret{Data: wrongSAN}, now); err == nil {
		t.Fatal("certificate with wrong SAN accepted")
	}
	serverOnly := customCertificateData(t, certificateOptions{now: now, usages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}})
	if _, err := validateSecret(&corev1.Secret{Data: serverOnly}, now); err == nil {
		t.Fatal("server-only certificate accepted without client auth")
	}
	expired := customCertificateData(t, certificateOptions{now: now, validFor: -time.Hour})
	if _, err := validateSecret(&corev1.Secret{Data: expired}, now); err == nil {
		t.Fatal("expired certificate accepted")
	}
}

type certificateOptions struct {
	now      time.Time
	validFor time.Duration
	omitSAN  bool
	dnsNames []string
	usages   []x509.ExtKeyUsage
	caNotCA  bool
}

func customCertificateData(t *testing.T, opts certificateOptions) map[string][]byte {
	t.Helper()
	if opts.usages == nil {
		opts.usages = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}
	}
	if opts.validFor == 0 {
		opts.validFor = leafValidity
	}
	caKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	caTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "ovn-ca"},
		NotBefore:             opts.now.Add(-time.Minute),
		NotAfter:              opts.now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  !opts.caNotCA,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	leafKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	names := opts.dnsNames
	if names == nil && !opts.omitSAN {
		names = []string{commonName}
	}
	leafTemplate := &x509.Certificate{
		SerialNumber:          big.NewInt(2),
		Subject:               pkix.Name{CommonName: commonName},
		NotBefore:             opts.now.Add(-time.Minute),
		NotAfter:              opts.now.Add(opts.validFor),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:           opts.usages,
		DNSNames:              names,
		BasicConstraintsValid: true,
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTemplate, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	return map[string][]byte{
		caKeyName:   pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}),
		certKeyName: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}),
		keyKeyName:  pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(leafKey)}),
	}
}

func getSecret(t *testing.T, c client.Client, namespace string) corev1.Secret {
	t.Helper()
	var secret corev1.Secret
	if err := c.Get(t.Context(), client.ObjectKey{Namespace: namespace, Name: SecretName}, &secret); err != nil {
		t.Fatalf("get TLS Secret: %v", err)
	}
	return secret
}

func assertGeneratedSecret(t *testing.T, secret *corev1.Secret) {
	t.Helper()
	if secret.Type != corev1.SecretTypeOpaque {
		t.Fatalf("Secret type = %q, want %q", secret.Type, corev1.SecretTypeOpaque)
	}
	if len(secret.Data) != 3 {
		t.Fatalf("Secret keys = %v, want exactly cacert/cert/key", mapKeys(secret.Data))
	}
	for _, key := range []string{caKeyName, certKeyName, keyKeyName} {
		if len(secret.Data[key]) == 0 {
			t.Fatalf("Secret key %q is empty", key)
		}
	}
	if secret.Annotations[CertificateHashAnnotation] != certificateHash(secret.Data) {
		t.Fatalf("hash annotation = %q, want %q", secret.Annotations[CertificateHashAnnotation], certificateHash(secret.Data))
	}
}

func assertTLSStatusMatchesSecret(t *testing.T, p *model.Pass, secret *corev1.Secret) {
	t.Helper()
	info, err := validateSecret(secret, p.Now)
	if err != nil {
		t.Fatalf("validate Secret: %v", err)
	}
	status, ok := p.Status["tls"].(map[string]any)
	if !ok {
		t.Fatalf("status.tls missing: %#v", p.Status)
	}
	if status["effectiveEnabled"] != true {
		t.Fatalf("status.tls.effectiveEnabled = %#v", status["effectiveEnabled"])
	}
	if status["notAfterTime"] != info.notAfter.Format(time.RFC3339) {
		t.Fatalf("notAfterTime = %q, want %q", status["notAfterTime"], info.notAfter.Format(time.RFC3339))
	}
	if status["lastRotationTime"] != info.notBefore.Format(time.RFC3339) {
		t.Fatalf("lastRotationTime = %q, want %q", status["lastRotationTime"], info.notBefore.Format(time.RFC3339))
	}
}

func assertNoSecretMaterial(t *testing.T, p *model.Pass, result model.Result, data map[string][]byte) {
	t.Helper()
	encodedStatus, err := json.Marshal(p.Status)
	if err != nil {
		t.Fatal(err)
	}
	combined := string(encodedStatus) + result.Message
	for name, value := range data {
		if strings.Contains(combined, base64.StdEncoding.EncodeToString(value)) || strings.Contains(combined, string(value)) {
			t.Fatalf("status or message contains %s material", name)
		}
	}
}

func cloneData(data map[string][]byte) map[string][]byte {
	out := make(map[string][]byte, len(data))
	for key, value := range data {
		out[key] = bytes.Clone(value)
	}
	return out
}

func equalData(left, right map[string][]byte) bool {
	if len(left) != len(right) {
		return false
	}
	for key, value := range left {
		if !bytes.Equal(value, right[key]) {
			return false
		}
	}
	return true
}

func mapKeys(data map[string][]byte) []string {
	keys := make([]string, 0, len(data))
	for key := range data {
		keys = append(keys, key)
	}
	return keys
}
