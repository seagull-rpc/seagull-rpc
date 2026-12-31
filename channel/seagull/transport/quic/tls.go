package quic

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"errors"
	"fmt"
	"math/big"
	"time"
)

const directQUICALPN = "seagull-direct-v1"

func generateDirectTLSCertificate(now time.Time, lifetime time.Duration) (tls.Certificate, string, error) {
	if lifetime <= 0 {
		lifetime = time.Hour
	}
	publicKey, privateKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return tls.Certificate{}, "", fmt.Errorf("generate direct TLS key: %w", err)
	}
	serialLimit := new(big.Int).Lsh(big.NewInt(1), 128)
	serial, err := rand.Int(rand.Reader, serialLimit)
	if err != nil {
		return tls.Certificate{}, "", fmt.Errorf("generate direct TLS serial: %w", err)
	}
	template := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: "seagull-direct"},
		NotBefore:    now.Add(-time.Minute),
		NotAfter:     now.Add(lifetime),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	certificateDER, err := x509.CreateCertificate(rand.Reader, template, template, publicKey, privateKey)
	if err != nil {
		return tls.Certificate{}, "", fmt.Errorf("create direct TLS certificate: %w", err)
	}
	certificate := tls.Certificate{
		Certificate: [][]byte{certificateDER},
		PrivateKey:  privateKey,
		Leaf:        template,
	}
	return certificate, directCertificateFingerprint(certificateDER), nil
}

func directDialTLSConfig(certificate tls.Certificate, expectedPeerFingerprint string) *tls.Config {
	return &tls.Config{
		MinVersion:            tls.VersionTLS13,
		NextProtos:            []string{directQUICALPN},
		Certificates:          []tls.Certificate{certificate},
		InsecureSkipVerify:    true, // Verify the peer against the fingerprint from authenticated WebSocket signaling below.
		VerifyPeerCertificate: VerifyCertificateFingerprint(expectedPeerFingerprint),
	}
}

func directListenTLSConfig(certificate tls.Certificate, expectedPeerFingerprint string) *tls.Config {
	return &tls.Config{
		MinVersion:            tls.VersionTLS13,
		NextProtos:            []string{directQUICALPN},
		Certificates:          []tls.Certificate{certificate},
		ClientAuth:            tls.RequireAnyClientCert,
		VerifyPeerCertificate: VerifyCertificateFingerprint(expectedPeerFingerprint),
	}
}

// VerifyCertificateFingerprint checks the SHA-256 digest of the first DER certificate
// in unpadded URL-safe base64.
func VerifyCertificateFingerprint(expected string) func([][]byte, [][]*x509.Certificate) error {
	return func(rawCertificates [][]byte, _ [][]*x509.Certificate) error {
		if expected == "" {
			return errors.New("direct peer certificate fingerprint is empty")
		}
		if len(rawCertificates) == 0 {
			return errors.New("direct peer certificate is missing")
		}
		actual := directCertificateFingerprint(rawCertificates[0])
		if actual != expected {
			return errors.New("direct peer certificate fingerprint mismatch")
		}
		return nil
	}
}

func directCertificateFingerprint(certificateDER []byte) string {
	digest := sha256.Sum256(certificateDER)
	return base64.RawURLEncoding.EncodeToString(digest[:])
}
