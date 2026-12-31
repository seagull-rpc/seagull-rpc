// Package seagull composes the managed node host with the standard Seagull channel.
package seagull

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"github.com/v-grabko1999/seagull-rpc/channel"
	link "github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/rotation"
	"github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/cluster"
	"github.com/v-grabko1999/seagull-rpc/cluster/nodehost"
	"github.com/v-grabko1999/seagull-rpc/internal/privatefile"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

const keyID = "seagull-nodes"

func publicKey(signer rotation.Signer) (ed25519.PublicKey, error) {
	if len(signer.Key) != ed25519.PrivateKeySize {
		return nil, errors.New("nodehost: invalid RPC signing key")
	}
	pin := signer.Key.Public().(ed25519.PublicKey)
	if !signer.History.Current(pin) {
		return nil, errors.New("nodehost: invalid RPC signing key")
	}
	return pin, nil
}

// Pin returns the lazy public-key loader used to issue standard credentials.
// The loader transfers ownership of the signer key to Pin, which clears it.
func Pin(loadSigner func() (rotation.Signer, error)) func() ([]byte, error) {
	return func() ([]byte, error) {
		signer, err := loadSigner()
		if err != nil {
			return nil, err
		}
		defer clear(signer.Key)
		return publicKey(signer)
	}
}

func identity(dir string, signer *rotation.Signer) (rotation.Signer, error) {
	if signer != nil {
		if _, err := publicKey(*signer); err != nil {
			return rotation.Signer{}, err
		}
		return *signer, nil
	}
	keyPath := filepath.Join(dir, "server.key")
	key, err := privatefile.Read(keyPath, ed25519.PrivateKeySize)
	if errors.Is(err, os.ErrNotExist) {
		_, generated, e := ed25519.GenerateKey(rand.Reader)
		if e != nil {
			return rotation.Signer{}, e
		}
		e = privatefile.WriteExclusive(keyPath, generated)
		if e != nil && !errors.Is(e, os.ErrExist) {
			return rotation.Signer{}, e
		}
		key, err = privatefile.Read(keyPath, ed25519.PrivateKeySize)
	}
	if err != nil {
		return rotation.Signer{}, err
	}
	return rotation.Signer{Key: ed25519.PrivateKey(key)}, nil
}

// Server returns the standard node listener factory. A nil signer uses an
// independent identity in dir. Embedded applications pass their shared signer.
func Server(dir string, signer *rotation.Signer) nodehost.ServerFactory {
	return func(mux *http.ServeMux) (nodehost.ServerOptions, error) {
		if mux == nil {
			return nodehost.ServerOptions{}, errors.New("nodehost: missing HTTP mux for the standard channel")
		}
		signing, err := identity(dir, signer)
		if err != nil {
			return nodehost.ServerOptions{}, err
		}
		return serverOptions(mux, signing), nil
	}
}

func serverOptions(mux *http.ServeMux, signer rotation.Signer) nodehost.ServerOptions {
	listener := link.NewServer(link.ServerConfig{SignPriv: signer.Key, KeyHistory: signer.History, KeyID: keyID, Nodes: true})
	return nodehost.ServerOptions{
		Channel: listener,
		Mount:   func() { mux.Handle("GET /nodes", listener.Handle()) },
	}
}

// Client adds the standard dialer to codec options for a NodeClient hook.
func Client(base, profile string, pin ed25519.PublicKey, options nodehost.ClientOptions) (nodehost.ClientOptions, error) {
	factory, err := dialer(base, profile, pin, rotation.FileStore{})
	if err != nil {
		return nodehost.ClientOptions{}, err
	}
	options.Channel = factory
	return options, nil
}

// ManagedClient is the default generated worker connection. A compiled-in
// pin takes precedence over the credential's public key.
func ManagedClient(serverKey func() ([]byte, error)) nodehost.ClientFactory {
	return func(base, profile string, credentialPin []byte) (nodehost.ClientOptions, error) {
		if len(credentialPin) != ed25519.PublicKeySize {
			return nodehost.ClientOptions{}, errors.New("nodehost: invalid server key")
		}
		if serverKey == nil {
			factory, err := dialer(base, profile, credentialPin, nil)
			return nodehost.ClientOptions{Channel: factory}, err
		}
		pin, err := serverKey()
		if err != nil {
			return nodehost.ClientOptions{}, err
		}
		return Client(base, profile, pin, nodehost.ClientOptions{})
	}
}

// Authority couples credential issuance to the standard channel's public pin.
type Authority struct {
	*nodehost.Authority
	signer rotation.Signer
}

// Open prepares a node authority with an independent Seagull identity in dir.
func Open(dir string, profiles nodehost.Profiles) (*Authority, error) {
	return OpenWithSigner(dir, profiles, nil)
}

// OpenWithSigner prepares a node authority that shares the supplied server
// identity. Keep the signer's key unchanged while the authority is in use.
// If signer is nil, OpenWithSigner uses an independent identity in dir.
func OpenWithSigner(dir string, profiles nodehost.Profiles, signer *rotation.Signer) (*Authority, error) {
	authority, err := nodehost.OpenCredentials(dir, profiles)
	if err != nil {
		return nil, err
	}
	signing, err := identity(dir, signer)
	if err != nil {
		return nil, err
	}
	return &Authority{Authority: authority, signer: signing}, nil
}

// Issue creates a worker credential pinned to this authority's public key.
func (a *Authority) Issue(profile, id, path string) error {
	return a.Authority.Issue(profile, id, path, a.signer.Key.Public().(ed25519.PublicKey))
}

// Serve starts the node listener and mounts its bootstrap handler on mux.
// The caller calls the returned function to stop the listener.
func (a *Authority) Serve(ctx context.Context, mux *http.ServeMux, g *cluster.Gateway, bind func(*rpc.Registry), compression ...rpc.Compression) (func() error, error) {
	if mux == nil {
		return nil, errors.New("nodehost: missing HTTP mux for the standard channel")
	}
	return a.Authority.ServeWithOptions(ctx, g, bind, serverOptions(mux, a.signer), compression...)
}

// Settings starts on WebSocket and advertises QUIC to the server.
func Settings(base string, c nodehost.Credential) (client.Config, func() channel.Dialer, error) {
	return SettingsFor(base, c, "quic")
}

// SettingsFor validates the credential and returns a fresh dialer factory for
// the selected transport profile. It bootstraps over WebSocket and uses the
// server pin in c. The base URL uses HTTP or HTTPS.
func SettingsFor(base string, c nodehost.Credential, profile string) (client.Config, func() channel.Dialer, error) {
	cfg, err := c.ClientConfig()
	if err != nil {
		return client.Config{}, nil, err
	}
	factory, err := dialer(base, profile, c.PublicKey, nil)
	if err != nil {
		return client.Config{}, nil, err
	}
	return cfg, factory, nil
}
func dialer(base, profile string, pin ed25519.PublicKey, store rotation.Store) (func() channel.Dialer, error) {
	address, err := nodeURL(base)
	if err != nil {
		return nil, err
	}
	if len(pin) != ed25519.PublicKeySize {
		return nil, errors.New("nodehost: invalid server key")
	}
	if profile != "" && profile != "ws" && profile != "webrtc" && profile != "quic" {
		return nil, errors.New("nodehost: unsupported transport")
	}
	return func() channel.Dialer {
		return link.NewClient(link.ClientConfig{URL: address, Upgrade: profile, SignPub: pin, KeyID: keyID, KeyStore: store, DisableResumption: true})
	}, nil
}

func nodeURL(base string) (string, error) {
	u, err := url.Parse(strings.TrimRight(base, "/") + "/nodes")
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return "", errors.New("nodehost: invalid server address")
	}
	switch u.Scheme {
	case "http":
		u.Scheme = "ws"
	case "https":
		u.Scheme = "wss"
	default:
		return "", errors.New("nodehost: expected HTTP or HTTPS")
	}
	return u.String(), nil
}
