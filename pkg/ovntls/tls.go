// Package ovntls initializes the OVN trust bundle once and observes the
// certificate lifecycle maintained by kube-ovn-controller.
package ovntls

import (
	"bytes"
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/kubeovn/kube-ovn-operator/pkg/model"
)

const (
	// SecretName is the legacy Kube-OVN TLS Secret maintained natively after
	// initialization.
	SecretName = "kube-ovn-tls" // #nosec G101 -- Kubernetes resource name.
	// CertificateHashAnnotation matches kube-ovn-controller's renewal marker.
	CertificateHashAnnotation = "kube-ovn.io/kube-ovn-tls-cert-hash"

	caKeyName     = "cacert"
	certKeyName   = "cert"
	keyKeyName    = "key"
	commonName    = "ovn"
	organization  = "kube-ovn"
	caValidity    = 10 * 365 * 24 * time.Hour
	leafValidity  = 10 * 365 * 24 * time.Hour
	invalidReason = "InvalidTLSConfiguration"
)

type certificateInfo struct {
	notBefore time.Time
	notAfter  time.Time
}

// Reconcile initializes kube-ovn-tls on a fresh cluster with OVN TLS enabled,
// preserves later or adopted material maintained by kube-ovn-controller, and
// publishes the observed trust state without storing key material.
func Reconcile(ctx context.Context, p *model.Pass) (model.Result, error) {
	if err := validatePass(ctx, p); err != nil {
		return model.Result{}, err
	}
	if p.Managed {
		enabled, err := ovnTLSEnabled(p.Config)
		if err != nil {
			return invalidTLS(p, err.Error()), nil
		}
		if !enabled {
			setTLSStatus(p, false, nil)
			return model.Result{Done: true}, nil
		}
	} else if p.State == nil || !p.State.TLSInitialized {
		// While unmanaged, observe only the trust already in use. Ignore spec edits.
		return model.Result{Done: true}, nil
	}

	now := p.Now
	if now.IsZero() {
		now = time.Now()
	}
	now = now.UTC()
	secret, found, err := readSecret(ctx, p)
	if err != nil {
		return model.Result{}, err
	}
	if !found {
		return initializeSecret(ctx, p, now)
	}
	return observeSecret(ctx, p, secret, now)
}

func validatePass(ctx context.Context, p *model.Pass) error {
	if ctx == nil {
		return errors.New("TLS reconciliation: context is nil")
	}
	if p == nil {
		return errors.New("TLS reconciliation: pass is nil")
	}
	if p.Client == nil {
		return errors.New("TLS reconciliation: Kubernetes client is nil")
	}
	return nil
}

func ovnTLSEnabled(cfg map[string]any) (bool, error) {
	if cfg == nil {
		return false, nil
	}
	enabled, found, err := unstructured.NestedBool(cfg, "networking", "tls", "enabled")
	if err != nil {
		return false, errors.New("spec.config.networking.tls.enabled must be boolean")
	}
	return found && enabled, nil
}

func readSecret(ctx context.Context, p *model.Pass) (*corev1.Secret, bool, error) {
	secret := &corev1.Secret{}
	key := client.ObjectKey{Namespace: p.Namespace, Name: SecretName}
	if err := p.Client.Get(ctx, key, secret); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("get TLS Secret %s/%s: %w", p.Namespace, SecretName, err)
	}
	return secret, true, nil
}

func initializeSecret(ctx context.Context, p *model.Pass, now time.Time) (model.Result, error) {
	if !canInitializeTLS(p) {
		return invalidTLS(p, fmt.Sprintf("Secret %s/%s is missing; kube-ovn-controller owns recreation after initialization", p.Namespace, SecretName)), nil
	}
	data, hash, err := generateSecretData(now)
	if err != nil {
		return model.Result{}, err
	}
	if p.Writer == nil {
		return model.Result{}, errors.New("initialize TLS Secret: resource writer is nil")
	}
	desired := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      SecretName,
			Namespace: p.Namespace,
			Annotations: map[string]string{
				CertificateHashAnnotation: hash,
			},
		},
		Type: corev1.SecretTypeOpaque,
		Data: data,
	}
	changed, err := p.Writer.Ensure(ctx, desired)
	if err != nil {
		return model.Result{}, fmt.Errorf("initialize TLS Secret %s/%s: %w", p.Namespace, SecretName, err)
	}
	live, found, err := readSecret(ctx, p)
	if err != nil {
		return model.Result{}, err
	}
	if !found {
		return model.Result{}, fmt.Errorf("initialize TLS Secret %s/%s: object is absent after ensure", p.Namespace, SecretName)
	}
	info, err := validateSecret(live, now)
	if err != nil {
		return invalidTLS(p, fmt.Sprintf("Secret %s/%s is invalid: %v", p.Namespace, SecretName, err)), nil
	}
	if p.State != nil {
		p.State.TLSInitialized = true
	}
	setTLSStatus(p, true, &info)
	return model.Result{Done: true, Changed: changed}, nil
}

func canInitializeTLS(p *model.Pass) bool {
	if !p.Managed || p.Legacy {
		return false
	}
	if p.State == nil {
		return true
	}
	key := model.Key("Secret", p.Namespace, SecretName)
	if _, recorded := p.State.Inventory[key]; recorded || p.State.Source[key] != "" {
		return false
	}
	return !p.State.TLSInitialized &&
		!p.State.Adopted &&
		p.State.Applied == nil &&
		len(p.State.Adoption) == 0
}

func observeSecret(ctx context.Context, p *model.Pass, secret *corev1.Secret, now time.Time) (model.Result, error) {
	info, err := validateSecret(secret, now)
	if err != nil {
		return invalidTLS(p, fmt.Sprintf("Secret %s/%s is invalid: %v", p.Namespace, SecretName, err)), nil
	}
	if !p.Managed {
		setTLSStatus(p, true, &info)
		return model.Result{Done: true}, nil
	}
	changed, err := syncExistingMetadata(ctx, p, secret)
	if err != nil {
		return model.Result{}, err
	}
	if changed {
		secret, _, err = readSecret(ctx, p)
		if err != nil {
			return model.Result{}, err
		}
		if secret == nil {
			return invalidTLS(p, fmt.Sprintf("Secret %s/%s is missing after metadata update", p.Namespace, SecretName)), nil
		}
		info, err = validateSecret(secret, now)
		if err != nil {
			return invalidTLS(p, fmt.Sprintf("Secret %s/%s is invalid: %v", p.Namespace, SecretName, err)), nil
		}
	}
	if p.State != nil {
		p.State.TLSInitialized = true
	}
	setTLSStatus(p, true, &info)
	return model.Result{Done: true, Changed: changed}, nil
}

func syncExistingMetadata(ctx context.Context, p *model.Pass, secret *corev1.Secret) (bool, error) {
	key := model.Key("Secret", p.Namespace, SecretName)
	shouldEnsure := false
	if p.State != nil {
		if entry, ok := p.State.Inventory[key]; ok {
			if entry.UID != "" && secret.GetUID() != entry.UID {
				// kube-ovn-controller can recreate the Secret with a new UID.
				// Stop claiming ownership so later uninstall does not target it.
				delete(p.State.Inventory, key)
				return false, nil
			}
			shouldEnsure = !entry.Retain
		}
		if !shouldEnsure {
			if sourceUID := p.State.Source[key]; sourceUID != "" {
				shouldEnsure = sourceUID == secret.GetUID()
			}
		}
	}
	if !shouldEnsure && hasInstallationOwnership(p, secret) {
		shouldEnsure = true
	}
	if !shouldEnsure {
		if p.Legacy || (p.State != nil && (p.State.Adopted || p.State.TLSInitialized || p.State.Applied != nil)) {
			return false, nil
		}
		return false, fmt.Errorf("existing Secret %s/%s is not recorded in the Installation inventory", p.Namespace, SecretName)
	}
	if p.Writer == nil {
		return false, errors.New("reconcile TLS Secret metadata: resource writer is nil")
	}
	desired := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: SecretName, Namespace: p.Namespace}}
	return p.Writer.Ensure(ctx, desired)
}

func hasInstallationOwnership(p *model.Pass, secret *corev1.Secret) bool {
	if p.State != nil && secret.GetAnnotations()[model.Group+"/installation-uid"] == string(p.UID) {
		return true
	}
	if p.UID == "" {
		return false
	}
	for _, owner := range secret.GetOwnerReferences() {
		if owner.Controller != nil && *owner.Controller && owner.Kind == "KubeOVNInstallation" && owner.UID == p.UID {
			return true
		}
	}
	return false
}

func invalidTLS(p *model.Pass, message string) model.Result {
	setTLSStatus(p, false, nil)
	return model.Result{Reason: invalidReason, Message: message}
}

func setTLSStatus(p *model.Pass, enabled bool, info *certificateInfo) {
	if p.Status == nil {
		p.Status = map[string]any{}
	}
	status := map[string]any{"effectiveEnabled": enabled}
	if enabled && info != nil {
		status["notAfterTime"] = info.notAfter.UTC().Format(time.RFC3339)
		status["lastRotationTime"] = info.notBefore.UTC().Format(time.RFC3339)
	}
	p.Status["tls"] = status
}

func validateSecret(secret *corev1.Secret, now time.Time) (certificateInfo, error) {
	var info certificateInfo
	if secret == nil {
		return info, errors.New("missing TLS Secret")
	}
	caPEM, certPEM, keyPEM := secret.Data[caKeyName], secret.Data[certKeyName], secret.Data[keyKeyName]
	if len(caPEM) == 0 {
		return info, fmt.Errorf("missing %s", caKeyName)
	}
	if len(certPEM) == 0 {
		return info, fmt.Errorf("missing %s", certKeyName)
	}
	if len(keyPEM) == 0 {
		return info, fmt.Errorf("missing %s", keyKeyName)
	}
	caCerts, err := parseCertificates(caPEM)
	if err != nil {
		return info, fmt.Errorf("parse %s: %w", caKeyName, err)
	}
	leafCerts, err := parseCertificates(certPEM)
	if err != nil {
		return info, fmt.Errorf("parse %s: %w", certKeyName, err)
	}
	roots, err := trustRoots(caCerts)
	if err != nil {
		return info, err
	}
	leaf := leafCerts[0]
	if leaf.IsCA {
		return info, errors.New("cert must not be a CA certificate")
	}
	if err := verifyIdentity(leaf); err != nil {
		return info, err
	}
	if err := verifyPrivateKey(leaf, keyPEM); err != nil {
		return info, err
	}
	if err := verifyChain(leaf, leafCerts[1:], roots, now); err != nil {
		return info, err
	}
	info.notBefore = leaf.NotBefore.UTC()
	info.notAfter = leaf.NotAfter.UTC()
	return info, nil
}

func parseCertificates(data []byte) ([]*x509.Certificate, error) {
	var certs []*x509.Certificate
	rest := data
	for {
		block, remaining := pem.Decode(rest)
		if block == nil {
			if len(bytes.TrimSpace(rest)) != 0 {
				return nil, errors.New("trailing non-PEM data")
			}
			break
		}
		if block.Type != "CERTIFICATE" {
			return nil, errors.New("unexpected PEM block type")
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, errors.New("invalid X.509 certificate")
		}
		certs = append(certs, cert)
		rest = remaining
	}
	if len(certs) == 0 {
		return nil, errors.New("no certificate found")
	}
	return certs, nil
}

func trustRoots(caCerts []*x509.Certificate) (*x509.CertPool, error) {
	roots := x509.NewCertPool()
	hasCA := false
	for _, cert := range caCerts {
		if cert.IsCA && cert.BasicConstraintsValid {
			roots.AddCert(cert)
			hasCA = true
		}
	}
	if !hasCA {
		return nil, fmt.Errorf("%s does not contain a CA certificate", caKeyName)
	}
	return roots, nil
}

func verifyIdentity(leaf *x509.Certificate) error {
	hasSAN := len(leaf.DNSNames) > 0 || len(leaf.IPAddresses) > 0 || len(leaf.EmailAddresses) > 0 || len(leaf.URIs) > 0
	if hasSAN {
		if err := leaf.VerifyHostname(commonName); err != nil {
			return fmt.Errorf("cert is not valid for %q", commonName)
		}
		return nil
	}
	if leaf.Subject.CommonName != commonName {
		return fmt.Errorf("cert does not identify %q", commonName)
	}
	return nil
}

func verifyPrivateKey(leaf *x509.Certificate, keyPEM []byte) error {
	block, rest := pem.Decode(keyPEM)
	if block == nil || len(bytes.TrimSpace(rest)) != 0 {
		return errors.New("parse key: invalid PEM")
	}
	var parsed any
	var err error
	switch block.Type {
	case "RSA PRIVATE KEY":
		parsed, err = x509.ParsePKCS1PrivateKey(block.Bytes)
	case "EC PRIVATE KEY":
		parsed, err = x509.ParseECPrivateKey(block.Bytes)
	case "PRIVATE KEY":
		parsed, err = x509.ParsePKCS8PrivateKey(block.Bytes)
	default:
		return errors.New("parse key: unsupported PEM block type")
	}
	if err != nil {
		return errors.New("parse key: invalid private key")
	}
	signer, ok := parsed.(crypto.Signer)
	if !ok {
		return errors.New("parse key: private key does not implement crypto.Signer")
	}
	publicDER, err := x509.MarshalPKIXPublicKey(signer.Public())
	if err != nil {
		return errors.New("parse key: invalid public key")
	}
	leafDER, err := x509.MarshalPKIXPublicKey(leaf.PublicKey)
	if err != nil || !bytes.Equal(publicDER, leafDER) {
		return errors.New("key does not match cert")
	}
	return nil
}

func verifyChain(leaf *x509.Certificate, intermediates []*x509.Certificate, roots *x509.CertPool, now time.Time) error {
	pool := x509.NewCertPool()
	for _, cert := range intermediates {
		pool.AddCert(cert)
	}
	for _, usage := range []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth} {
		_, err := leaf.Verify(x509.VerifyOptions{
			Roots:         roots,
			Intermediates: pool,
			CurrentTime:   now,
			KeyUsages:     []x509.ExtKeyUsage{usage},
		})
		if err != nil {
			return fmt.Errorf("verify trust: %w", err)
		}
	}
	return nil
}

func generateSecretData(now time.Time) (map[string][]byte, string, error) {
	now = now.UTC()
	caKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return nil, "", fmt.Errorf("generate TLS CA key: %w", err)
	}
	caSerial, err := randomSerial()
	if err != nil {
		return nil, "", err
	}
	caTemplate := &x509.Certificate{
		SerialNumber: caSerial,
		Subject: pkix.Name{
			CommonName:   commonName + "-ca",
			Organization: []string{organization},
		},
		NotBefore:             now.Add(-time.Second),
		NotAfter:              now.Add(caValidity),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign | x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caCert, err := createCertificate(caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		return nil, "", fmt.Errorf("create TLS CA certificate: %w", err)
	}

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return nil, "", fmt.Errorf("generate TLS leaf key: %w", err)
	}
	serial, err := randomSerial()
	if err != nil {
		return nil, "", err
	}
	leafTemplate := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName:   commonName,
			Organization: []string{organization},
		},
		NotBefore:             now.Add(-time.Second),
		NotAfter:              now.Add(leafValidity),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		DNSNames:              []string{commonName},
		BasicConstraintsValid: true,
	}
	leafCert, err := createCertificate(leafTemplate, caCert, &key.PublicKey, caKey)
	if err != nil {
		return nil, "", fmt.Errorf("create TLS leaf certificate: %w", err)
	}
	data := map[string][]byte{
		caKeyName:   encodeCertificate(caCert),
		certKeyName: encodeCertificate(leafCert),
		keyKeyName:  pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)}),
	}
	return data, certificateHash(data), nil
}

func randomSerial() (*big.Int, error) {
	limit := new(big.Int).Lsh(big.NewInt(1), 128)
	for {
		serial, err := rand.Int(rand.Reader, limit)
		if err != nil {
			return nil, fmt.Errorf("generate certificate serial: %w", err)
		}
		if serial.Sign() > 0 {
			return serial, nil
		}
	}
}

func createCertificate(template, issuer *x509.Certificate, publicKey, issuerKey any) (*x509.Certificate, error) {
	der, err := x509.CreateCertificate(rand.Reader, template, issuer, publicKey, issuerKey)
	if err != nil {
		return nil, err
	}
	return x509.ParseCertificate(der)
}

func encodeCertificate(cert *x509.Certificate) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw})
}

func certificateHash(data map[string][]byte) string {
	hash := sha256.New()
	for _, key := range []string{caKeyName, certKeyName, keyKeyName} {
		hash.Write([]byte(key))
		hash.Write([]byte{0})
		hash.Write(data[key])
		hash.Write([]byte{0})
	}
	return hex.EncodeToString(hash.Sum(nil))
}
