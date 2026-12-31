package quic

import (
	"crypto/tls"
	"fmt"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/protocol"
)

func TestQUICALPNMatchesWireVersion(t *testing.T) {
	config := providerTLS(nil)
	if len(config.NextProtos) != 1 || config.NextProtos[0] != fmt.Sprintf("seagull-v%d", protocol.Version) {
		t.Fatal("QUIC ALPN does not match the current wire version")
	}
}

func TestDirectCertificateFingerprintPinning(t *testing.T) {
	certificate, fingerprint, err := generateDirectTLSCertificate(time.Now(), time.Minute)
	if err != nil {
		t.Fatalf("generateDirectTLSCertificate: %v", err)
	}
	verify := VerifyCertificateFingerprint(fingerprint)
	if err := verify(certificate.Certificate, nil); err != nil {
		t.Fatalf("valid fingerprint rejected: %v", err)
	}
	if err := VerifyCertificateFingerprint("wrong")(certificate.Certificate, nil); err == nil {
		t.Fatal("wrong fingerprint accepted")
	}
	if err := verify(nil, nil); err == nil {
		t.Fatal("missing certificate accepted")
	}
	if err := VerifyCertificateFingerprint("")(certificate.Certificate, nil); err == nil {
		t.Fatal("empty expected fingerprint accepted")
	}
	if directDialTLSConfig(certificate, fingerprint).MinVersion != tls.VersionTLS13 ||
		directListenTLSConfig(certificate, fingerprint).ClientAuth != tls.RequireAnyClientCert {
		t.Fatal("direct TLS configuration did not require TLS 1.3 and client certificate authentication")
	}
}
