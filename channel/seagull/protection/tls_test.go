package protection_test

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"math/big"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/protection"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
)

// tlsFrame is a test transport whose underlying byte stream is protected by
// TLS. The alternative driver refuses a non-TLS or unverified connection.
type tlsFrame struct {
	transport.FrameConn
	conn   *tls.Conn
	writes *atomic.Int64
}

func (f *tlsFrame) WriteMessage(kind int, data []byte) error {
	if f.writes != nil {
		f.writes.Add(1)
	}
	return f.FrameConn.WriteMessage(kind, data)
}

type tlsDriver struct {
	client         bool
	name           string
	opened, closed *atomic.Int64
}

func (d tlsDriver) ID() string {
	if d.name != "" {
		return d.name
	}
	return "test-tls"
}
func (d tlsDriver) Handshake(ctx context.Context, conn transport.FrameConn) (protection.Channel, error) {
	frame, ok := conn.(*tlsFrame)
	if !ok {
		return nil, errors.New("TLS transport required")
	}
	if err := frame.conn.HandshakeContext(ctx); err != nil {
		return nil, err
	}
	state := frame.conn.ConnectionState()
	if !state.HandshakeComplete || d.client && len(state.VerifiedChains) == 0 {
		return nil, errors.New("TLS verification required")
	}
	if d.opened != nil {
		d.opened.Add(1)
	}
	return tlsPayload{closed: d.closed}, nil
}

// TLS already protects the underlying byte stream, so the frame payload needs
// no second transformation. This channel is only used with tlsFrame above.
type tlsPayload struct{ closed *atomic.Int64 }

func (tlsPayload) Seal(b []byte) ([]byte, error) { return bytes.Clone(b), nil }
func (tlsPayload) Open(b []byte) ([]byte, error) { return bytes.Clone(b), nil }
func (p tlsPayload) Close() error {
	if p.closed != nil {
		p.closed.Add(1)
	}
	return nil
}

var _ protection.Driver = tlsDriver{}

func testTLSConfig(t *testing.T) (*tls.Config, *tls.Config) {
	t.Helper()
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "fixture"}, DNSNames: []string{"fixture.test"}, NotBefore: now.Add(-time.Minute), NotAfter: now.Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(cert)
	return &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}, MinVersion: tls.VersionTLS13}, &tls.Config{RootCAs: roots, ServerName: "fixture.test", MinVersion: tls.VersionTLS13}
}

func TestAlternativeDriverUsesVerifiedTLS(t *testing.T) {
	serverConfig, clientConfig := testTLSConfig(t)
	serverRaw, clientRaw := net.Pipe()
	defer serverRaw.Close()
	defer clientRaw.Close()
	serverTLS, clientTLS := tls.Server(serverRaw, serverConfig), tls.Client(clientRaw, clientConfig)
	a := &tlsFrame{FrameConn: transport.NewStream(serverTLS, nil), conn: serverTLS}
	b := &tlsFrame{FrameConn: transport.NewStream(clientTLS, nil), conn: clientTLS}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	type result struct {
		ch  protection.Channel
		err error
	}
	resultServer := make(chan result, 1)
	go func() { c, err := (tlsDriver{}).Handshake(ctx, a); resultServer <- result{c, err} }()
	clientChannel, err := (tlsDriver{client: true}).Handshake(ctx, b)
	if err != nil {
		t.Fatal(err)
	}
	serverResult := <-resultServer
	if serverResult.err != nil {
		t.Fatal(serverResult.err)
	}
	data, err := clientChannel.Seal([]byte("hello"))
	if err != nil {
		t.Fatal(err)
	}
	sent := make(chan error, 1)
	go func() { sent <- b.WriteMessage(transport.BinaryMessage, data) }()
	kind, received, err := a.ReadMessage()
	if err != nil {
		t.Fatal(err)
	}
	if err := <-sent; err != nil {
		t.Fatal(err)
	}
	plain, err := serverResult.ch.Open(received)
	if err != nil || kind != transport.BinaryMessage || string(plain) != "hello" {
		t.Fatalf("frame %d %q %v", kind, plain, err)
	}
	if _, err := (tlsDriver{client: true}).Handshake(ctx, transport.NewStream(clientRaw, nil)); err == nil {
		t.Fatal("accepted non-TLS connection")
	}
}
func TestAlternativeDriverRejectsUntrustedTLS(t *testing.T) {
	serverConfig, clientConfig := testTLSConfig(t)
	clientConfig.ServerName = "wrong.test"
	serverRaw, clientRaw := net.Pipe()
	defer serverRaw.Close()
	defer clientRaw.Close()
	serverTLS, clientTLS := tls.Server(serverRaw, serverConfig), tls.Client(clientRaw, clientConfig)
	a := &tlsFrame{FrameConn: transport.NewStream(serverTLS, nil), conn: serverTLS}
	b := &tlsFrame{FrameConn: transport.NewStream(clientTLS, nil), conn: clientTLS}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	finished := make(chan struct{})
	go func() { defer close(finished); _, _ = (tlsDriver{}).Handshake(ctx, a) }()
	if _, err := (tlsDriver{client: true}).Handshake(ctx, b); err == nil {
		t.Fatal("accepted untrusted hostname")
	}
	_ = clientRaw.Close()
	<-finished
}

func TestAlternativeDriverHonorsCancelledHandshake(t *testing.T) {
	_, config := testTLSConfig(t)
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	conn := tls.Client(a, config)
	frame := &tlsFrame{FrameConn: transport.NewStream(conn, nil), conn: conn}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := (tlsDriver{client: true}).Handshake(ctx, frame); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled handshake: %v", err)
	}
}
