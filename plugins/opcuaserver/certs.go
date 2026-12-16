package opcuaserver

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha1"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	nb "github.com/PaienNate/neuronb-go"
)

func (i *instance) nodePKIDir() string {
	return filepath.Join(i.pkiBaseDir, sanitizePathSegment(i.nodeName))
}

func (i *instance) ensurePKISubdirs() (string, error) {
	dir := i.nodePKIDir()
	for _, sub := range []string{
		filepath.Join("own", "certs"),
		filepath.Join("own", "private"),
		filepath.Join("trusted", "certs"),
		filepath.Join("issuer", "certs"),
		filepath.Join("rejected", "certs"),
	} {
		if err := os.MkdirAll(filepath.Join(dir, sub), 0o700); err != nil {
			return "", err
		}
	}
	return dir, nil
}

func certFingerprintSHA1(der []byte) string {
	sum := sha1.Sum(der)
	return strings.ToUpper(hex.EncodeToString(sum[:]))
}

func certSubjectDisplay(c *x509.Certificate) string {
	if c.Subject.CommonName != "" {
		return c.Subject.CommonName
	}
	return c.Subject.String()
}

func certIssuerDisplay(c *x509.Certificate) string {
	if c.Issuer.CommonName != "" {
		return c.Issuer.CommonName
	}
	return c.Issuer.String()
}

func formatSerialHex(n *big.Int) string {
	if n == nil {
		return ""
	}
	return strings.ToUpper(n.Text(16))
}

func findFirstCertFile(dir string) (string, []byte, *x509.Certificate, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return "", nil, nil, err
	}
	// Prefer server.der if present.
	sort.Slice(entries, func(a, b int) bool {
		if entries[a].Name() == "server.der" {
			return true
		}
		if entries[b].Name() == "server.der" {
			return false
		}
		return entries[a].Name() < entries[b].Name()
	})
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		p := filepath.Join(dir, e.Name())
		raw, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		der := raw
		if block, _ := pem.Decode(raw); block != nil {
			der = block.Bytes
		}
		cert, err := x509.ParseCertificate(der)
		if err != nil {
			continue
		}
		return p, der, cert, nil
	}
	return "", nil, nil, os.ErrNotExist
}

// SelfSignServerCert generates a fresh 2048-bit RSA X.509v3 OPC UA server certificate and private key.
func (i *instance) SelfSignServerCert(daysValid int) (nb.ServerCertInfo, error) {
	if daysValid <= 0 {
		daysValid = 365
	}
	if daysValid > 3650 {
		daysValid = 3650
	}
	pkiDir, err := i.ensurePKISubdirs()
	if err != nil {
		return nb.ServerCertInfo{}, err
	}

	privKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return nb.ServerCertInfo{}, fmt.Errorf("generate RSA key: %w", err)
	}
	serialLimit := new(big.Int).Lsh(big.NewInt(1), 128)
	serial, err := rand.Int(rand.Reader, serialLimit)
	if err != nil {
		return nb.ServerCertInfo{}, fmt.Errorf("generate serial: %w", err)
	}

	i.mu.RLock()
	cfgHost := i.cfg.Host
	i.mu.RUnlock()
	_, hostList := resolveEndpointHostAndSANs(cfgHost)

	var dnsNames []string
	var ips []net.IP
	for _, h := range hostList {
		if ip := net.ParseIP(h); ip != nil {
			ips = append(ips, ip)
		} else if h != "" {
			dnsNames = append(dnsNames, h)
		}
	}

	appURI := fmt.Sprintf("urn:neuron:northbound:%s", sanitizePathSegment(i.nodeName))
	parsedURI, _ := url.Parse(appURI)

	now := time.Now().UTC()
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject: pkix.Name{
			CommonName:   fmt.Sprintf("OPC UA Server (%s)", i.nodeName),
			Organization: []string{"Northbound Gateway"},
		},
		NotBefore:             now.Add(-5 * time.Minute),
		NotAfter:              now.Add(time.Duration(daysValid) * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment | x509.KeyUsageDataEncipherment | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
		DNSNames:              dnsNames,
		IPAddresses:           ips,
	}
	if parsedURI != nil {
		tmpl.URIs = []*url.URL{parsedURI}
	}

	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &privKey.PublicKey, privKey)
	if err != nil {
		return nb.ServerCertInfo{}, fmt.Errorf("create x509 cert: %w", err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{
		Type:  "RSA PRIVATE KEY",
		Bytes: x509.MarshalPKCS1PrivateKey(privKey),
	})

	certPath := filepath.Join(pkiDir, "own", "certs", "server.der")
	keyPath := filepath.Join(pkiDir, "own", "private", "server.pem")
	if err := os.WriteFile(certPath, der, 0o600); err != nil {
		return nb.ServerCertInfo{}, err
	}
	if err := os.WriteFile(keyPath, keyPEM, 0o600); err != nil {
		return nb.ServerCertInfo{}, err
	}

	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nb.ServerCertInfo{}, err
	}
	return buildServerCertInfo(i.nodeName, der, cert), nil
}

// UploadServerCert validates and stores a custom server certificate (PEM/DER/base64) and private key (PEM/base64).
func (i *instance) UploadServerCert(certRaw, keyRaw string) (nb.ServerCertInfo, error) {
	if strings.TrimSpace(certRaw) == "" || strings.TrimSpace(keyRaw) == "" {
		return nb.ServerCertInfo{}, fmt.Errorf("%w: certificate and private_key are required", nb.ErrInvalidArgument)
	}
	der, err := parseCertDER(certRaw)
	if err != nil {
		return nb.ServerCertInfo{}, fmt.Errorf("%w: %v", nb.ErrInvalidArgument, err)
	}
	keyBytes, err := decodePEM(keyRaw)
	if err != nil || len(keyBytes) == 0 {
		return nb.ServerCertInfo{}, fmt.Errorf("%w: invalid private key encoding", nb.ErrInvalidArgument)
	}
	if block, _ := pem.Decode(keyBytes); block == nil {
		return nb.ServerCertInfo{}, fmt.Errorf("%w: private key must be PEM encoded", nb.ErrInvalidArgument)
	}

	pkiDir, err := i.ensurePKISubdirs()
	if err != nil {
		return nb.ServerCertInfo{}, err
	}
	if err := os.WriteFile(filepath.Join(pkiDir, "own", "certs", "server.der"), der, 0o600); err != nil {
		return nb.ServerCertInfo{}, err
	}
	if err := os.WriteFile(filepath.Join(pkiDir, "own", "private", "server.pem"), keyBytes, 0o600); err != nil {
		return nb.ServerCertInfo{}, err
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nb.ServerCertInfo{}, err
	}
	return buildServerCertInfo(i.nodeName, der, cert), nil
}

// GetServerCert returns metadata for the current OPC UA server certificate.
func (i *instance) GetServerCert() (nb.ServerCertInfo, bool, error) {
	ownDir := filepath.Join(i.nodePKIDir(), "own", "certs")
	_, der, cert, err := findFirstCertFile(ownDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nb.ServerCertInfo{}, false, nil
		}
		return nb.ServerCertInfo{}, false, err
	}
	return buildServerCertInfo(i.nodeName, der, cert), true, nil
}

// ExportServerCertDER returns the raw DER bytes of the current OPC UA server certificate.
func (i *instance) ExportServerCertDER() ([]byte, string, error) {
	ownDir := filepath.Join(i.nodePKIDir(), "own", "certs")
	_, der, _, err := findFirstCertFile(ownDir)
	if err != nil {
		return nil, "", err
	}
	filename := fmt.Sprintf("%s-server.der", sanitizePathSegment(i.nodeName))
	return der, filename, nil
}

// ListClientCerts enumerates all client certificates in trusted/certs (TrustStatus=1) and rejected/certs (TrustStatus=0).
func (i *instance) ListClientCerts() ([]nb.ClientCertInfo, error) {
	pkiDir := i.nodePKIDir()
	out := make([]nb.ClientCertInfo, 0)
	seen := make(map[string]struct{})

	scanDir := func(sub string, trustStatus int) {
		dir := filepath.Join(pkiDir, sub)
		entries, err := os.ReadDir(dir)
		if err != nil {
			return
		}
		for _, e := range entries {
			if e.IsDir() {
				continue
			}
			raw, err := os.ReadFile(filepath.Join(dir, e.Name()))
			if err != nil {
				continue
			}
			der := raw
			if block, _ := pem.Decode(raw); block != nil {
				der = block.Bytes
			}
			cert, err := x509.ParseCertificate(der)
			if err != nil {
				continue
			}
			fp := certFingerprintSHA1(der)
			if _, dup := seen[fp]; dup {
				continue
			}
			seen[fp] = struct{}{}
			out = append(out, buildClientCertInfo(i.nodeName, der, cert, trustStatus))
		}
	}

	scanDir(filepath.Join("trusted", "certs"), 1)
	scanDir(filepath.Join("rejected", "certs"), 0)

	sort.Slice(out, func(a, b int) bool {
		if out[a].TrustStatus != out[b].TrustStatus {
			return out[a].TrustStatus < out[b].TrustStatus // show rejected (pending trust) first
		}
		return out[a].Fingerprint < out[b].Fingerprint
	})
	return out, nil
}

// UploadClientCert validates and saves a client certificate directly into trusted/certs.
func (i *instance) UploadClientCert(certRaw string) (nb.ClientCertInfo, error) {
	der, err := parseCertDER(certRaw)
	if err != nil {
		return nb.ClientCertInfo{}, fmt.Errorf("%w: %v", nb.ErrInvalidArgument, err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nb.ClientCertInfo{}, fmt.Errorf("%w: %v", nb.ErrInvalidArgument, err)
	}
	pkiDir, err := i.ensurePKISubdirs()
	if err != nil {
		return nb.ClientCertInfo{}, err
	}
	fp := certFingerprintSHA1(der)
	dst := filepath.Join(pkiDir, "trusted", "certs", fp+".der")
	if err := os.WriteFile(dst, der, 0o644); err != nil {
		return nb.ClientCertInfo{}, err
	}
	// Clean any matching rejected copy.
	i.removeCertByFingerprint(filepath.Join(pkiDir, "rejected", "certs"), fp)
	return buildClientCertInfo(i.nodeName, der, cert, 1), nil
}

// TrustClientCert promotes a rejected client certificate (by SHA-1 fingerprint) to trusted/certs.
func (i *instance) TrustClientCert(fingerprint string) (nb.ClientCertInfo, error) {
	wantFP := normalizeFingerprint(fingerprint)
	if wantFP == "" {
		return nb.ClientCertInfo{}, fmt.Errorf("%w: fingerprint is required", nb.ErrInvalidArgument)
	}
	pkiDir, err := i.ensurePKISubdirs()
	if err != nil {
		return nb.ClientCertInfo{}, err
	}
	rejDir := filepath.Join(pkiDir, "rejected", "certs")
	entries, err := os.ReadDir(rejDir)
	if err == nil {
		for _, e := range entries {
			if e.IsDir() {
				continue
			}
			srcPath := filepath.Join(rejDir, e.Name())
			raw, err := os.ReadFile(srcPath)
			if err != nil {
				continue
			}
			der := raw
			if block, _ := pem.Decode(raw); block != nil {
				der = block.Bytes
			}
			cert, err := x509.ParseCertificate(der)
			if err != nil {
				continue
			}
			if certFingerprintSHA1(der) == wantFP {
				dst := filepath.Join(pkiDir, "trusted", "certs", wantFP+".der")
				if err := os.WriteFile(dst, der, 0o644); err != nil {
					return nb.ClientCertInfo{}, err
				}
				_ = os.Remove(srcPath)
				return buildClientCertInfo(i.nodeName, der, cert, 1), nil
			}
		}
	}
	return nb.ClientCertInfo{}, os.ErrNotExist
}

// DeleteClientCert removes a client certificate matching the SHA-1 fingerprint from trusted/ or rejected/.
func (i *instance) DeleteClientCert(fingerprint string) error {
	wantFP := normalizeFingerprint(fingerprint)
	if wantFP == "" {
		return fmt.Errorf("%w: fingerprint is required", nb.ErrInvalidArgument)
	}
	pkiDir := i.nodePKIDir()
	n1 := i.removeCertByFingerprint(filepath.Join(pkiDir, "trusted", "certs"), wantFP)
	n2 := i.removeCertByFingerprint(filepath.Join(pkiDir, "rejected", "certs"), wantFP)
	if n1+n2 == 0 {
		return os.ErrNotExist
	}
	return nil
}

func (i *instance) removeCertByFingerprint(dir, wantFP string) int {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0
	}
	removed := 0
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		p := filepath.Join(dir, e.Name())
		raw, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		der := raw
		if block, _ := pem.Decode(raw); block != nil {
			der = block.Bytes
		}
		if certFingerprintSHA1(der) == wantFP {
			if os.Remove(p) == nil {
				removed++
			}
		}
	}
	return removed
}

func normalizeFingerprint(fp string) string {
	s := strings.ToUpper(strings.TrimSpace(fp))
	s = strings.ReplaceAll(s, ":", "")
	s = strings.ReplaceAll(s, " ", "")
	return s
}

func buildServerCertInfo(appName string, der []byte, cert *x509.Certificate) nb.ServerCertInfo {
	sans := make([]string, 0, len(cert.DNSNames)+len(cert.IPAddresses)+len(cert.URIs))
	sans = append(sans, cert.DNSNames...)
	for _, ip := range cert.IPAddresses {
		sans = append(sans, ip.String())
	}
	for _, u := range cert.URIs {
		sans = append(sans, u.String())
	}
	return nb.ServerCertInfo{
		AppName:      appName,
		CommonName:   certSubjectDisplay(cert),
		Subject:      cert.Subject.String(),
		Issuer:       certIssuerDisplay(cert),
		SerialNumber: formatSerialHex(cert.SerialNumber),
		Fingerprint:  certFingerprintSHA1(der),
		NotBefore:    cert.NotBefore.UTC().Format(time.RFC3339),
		NotAfter:     cert.NotAfter.UTC().Format(time.RFC3339),
		Valid:        time.Now().After(cert.NotBefore) && time.Now().Before(cert.NotAfter),
		SANs:         sans,
	}
}

func buildClientCertInfo(appName string, der []byte, cert *x509.Certificate, trustStatus int) nb.ClientCertInfo {
	return nb.ClientCertInfo{
		AppName:      appName,
		CommonName:   certSubjectDisplay(cert),
		Subject:      cert.Subject.String(),
		Issuer:       certIssuerDisplay(cert),
		SerialNumber: formatSerialHex(cert.SerialNumber),
		Fingerprint:  certFingerprintSHA1(der),
		NotBefore:    cert.NotBefore.UTC().Format(time.RFC3339),
		NotAfter:     cert.NotAfter.UTC().Format(time.RFC3339),
		Valid:        time.Now().After(cert.NotBefore) && time.Now().Before(cert.NotAfter),
		TrustStatus:  trustStatus,
	}
}
