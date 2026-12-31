// Package nodehost composes node credentials, services and application-selected channels.
package nodehost

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/client"
	"github.com/v-grabko1999/seagull-rpc/cluster"
	"github.com/v-grabko1999/seagull-rpc/compression"
	"github.com/v-grabko1999/seagull-rpc/internal/drivercheck"
	"github.com/v-grabko1999/seagull-rpc/internal/inspect"
	"github.com/v-grabko1999/seagull-rpc/internal/observe"
	"github.com/v-grabko1999/seagull-rpc/internal/privatefile"
	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/serialization"
	"github.com/v-grabko1999/seagull-rpc/server"
	"github.com/v-grabko1999/seagull-rpc/telemetry"
)

var validName = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)

// Profiles maps each node profile to the exact set of services it may mount.
type Profiles map[string][]string

// ClientOptions configures a node's connection. A nil Serializer or Compressor
// leaves that format choice to the channel.
type ClientOptions struct {
	// Channel returns a fresh dialer for each connection attempt.
	Channel    func() channel.Dialer
	Serializer serialization.Serializer
	Compressor compression.Driver
}

// ServerOptions configures the node listener and its application codecs.
type ServerOptions struct {
	// Mount registers any application HTTP handler after the listener starts.
	// A listener that needs no HTTP handler may leave it nil.
	Mount func()
	// Channel is owned by the host once passed to [Authority.ServeWithOptions].
	Channel    channel.Listener
	Serializer serialization.Serializer
	Compressor compression.Driver
}

// ServerFactory constructs the listener that Serve owns after creation.
type ServerFactory func(*http.ServeMux) (ServerOptions, error)

// ClientFactory selects a dialer for the gateway address and the requested
// transport profile. publicKey is the optional server pin from the credential.
type ClientFactory func(base, profile string, publicKey []byte) (ClientOptions, error)

// ClientDefaults binds the standard worker dialer to an optional application pin.
type ClientDefaults func(func() ([]byte, error)) ClientFactory

// Plan supplies the application hooks for running a managed worker.
type Plan struct {
	// Build returns the worker services and a function that releases them.
	// On error, Build releases any resources it acquired.
	Build func(context.Context) ([]rpc.Service, func() error, error)
	// Close releases resources initialized before Build takes ownership.
	Close func() error
	// Flags adds application flags before the worker parses its arguments.
	Flags func(*flag.FlagSet)
	// Client selects the worker channel.
	Client ClientFactory
}

// Credential contains the secret for one node and an optional server pin.
type Credential struct {
	ID        string `json:"id"`
	Profile   string `json:"profile"`
	Token     string `json:"token"`
	PublicKey []byte `json:"publicKey,omitempty"`
}
type record struct {
	ID      string `json:"id"`
	Profile string `json:"profile"`
	Digest  string `json:"digest"`
}

// Authority issues worker credentials and authorizes their service profiles.
// Use [OpenCredentials] to open the directory and copy the configured profiles.
type Authority struct {
	dir      string
	profiles Profiles
}

// OpenCredentials opens the node credential authority. The channel authenticates the server.
func OpenCredentials(dir string, profiles Profiles) (*Authority, error) {
	p := make(Profiles, len(profiles))
	for name, services := range profiles {
		if !validName.MatchString(name) || len(services) == 0 {
			return nil, errors.New("nodehost: invalid profile")
		}
		seen := map[string]bool{}
		for _, s := range services {
			if s == "" || seen[s] {
				return nil, errors.New("nodehost: invalid profile services")
			}
			seen[s] = true
		}
		p[name] = append([]string(nil), services...)
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	if err := privatefile.CheckDir(dir); err != nil {
		return nil, fmt.Errorf("nodehost: %s: %w", dir, err)
	}
	return &Authority{dir: dir, profiles: p}, nil
}

func (a *Authority) recordPath(id string) string { return filepath.Join(a.dir, "node-"+id+".json") }

// Issue creates a worker credential at path, with an optional server pin.
// The worker ID must be unused and path must not exist.
func (a *Authority) Issue(profile, id, path string, publicKey []byte) error {
	if !validName.MatchString(id) || len(a.profiles[profile]) == 0 {
		return errors.New("nodehost: invalid node ID or profile")
	}
	secret := make([]byte, 32)
	if _, err := rand.Read(secret); err != nil {
		return err
	}
	token := hex.EncodeToString(secret)
	sum := sha256.Sum256([]byte(token))
	rec, _ := json.Marshal(record{ID: id, Profile: profile, Digest: hex.EncodeToString(sum[:])})
	credential := Credential{ID: id, Profile: profile, Token: token, PublicKey: publicKey}
	cred, _ := json.MarshalIndent(credential, "", "  ")
	recordPath := a.recordPath(id)
	if err := privatefile.WriteExclusive(recordPath, rec); err != nil {
		return err
	}
	if err := privatefile.WriteExclusive(path, cred); err != nil {
		_ = os.Remove(recordPath)
		return err
	}
	return nil
}

// Read loads and validates a worker credential file. The selected channel
// is responsible for handling the optional server pin.
func Read(path string) (Credential, error) {
	var c Credential
	b, err := os.ReadFile(path)
	if err != nil {
		return c, err
	}
	if err = json.Unmarshal(b, &c); err != nil {
		return c, err
	}
	if _, err = c.ClientConfig(); err != nil {
		return Credential{}, errors.New("nodehost: invalid credential")
	}
	return c, nil
}
func (a *Authority) readRecord(id string) (record, error) {
	var r record
	if !validName.MatchString(id) {
		return r, errors.New("nodehost: invalid identity")
	}
	b, err := os.ReadFile(a.recordPath(id))
	if err != nil {
		return r, err
	}
	if err = json.Unmarshal(b, &r); err != nil {
		return r, err
	}
	if r.ID != id || len(a.profiles[r.Profile]) == 0 {
		return r, errors.New("nodehost: invalid record")
	}
	return r, nil
}
func (a *Authority) authorize(_ context.Context, raw []byte) (server.Authorization, error) {
	id, rest, ok := strings.Cut(string(raw), ":")
	profile, token, hasToken := strings.Cut(rest, ":")
	if !ok || !hasToken || !validName.MatchString(profile) || len(token) != 64 {
		return server.Authorization{}, errors.New("nodehost: forbidden")
	}
	r, err := a.readRecord(id)
	if err != nil || r.Profile != profile {
		return server.Authorization{}, errors.New("nodehost: forbidden")
	}
	expected, err := hex.DecodeString(r.Digest)
	sum := sha256.Sum256([]byte(token))
	if err != nil || subtle.ConstantTimeCompare(expected, sum[:]) != 1 {
		return server.Authorization{}, errors.New("nodehost: forbidden")
	}
	return server.Authorization{Principal: channel.Principal{ID: id}}, nil
}
func (a *Authority) validate(id string, services map[string]string) error {
	r, err := a.readRecord(id)
	if err != nil {
		return err
	}
	expected := a.profiles[r.Profile]
	if len(expected) != len(services) {
		return errors.New("nodehost: services do not match profile")
	}
	for _, name := range expected {
		if _, ok := services[name]; !ok {
			return errors.New("nodehost: services do not match profile")
		}
	}
	return nil
}

// Serve opens the authority before creating the application-selected listener.
func Serve(ctx context.Context, mux *http.ServeMux, dir string, profiles Profiles, g *cluster.Gateway, bind func(*rpc.Registry), configure ServerFactory, compression ...rpc.Compression) (func() error, error) {
	if configure == nil {
		return nil, errors.New("nodehost: missing server channel")
	}
	authority, err := OpenCredentials(dir, profiles)
	if err != nil {
		return nil, err
	}
	options, err := configure(mux)
	if err != nil {
		return nil, err
	}
	return authority.ServeWithOptions(ctx, g, bind, options, compression...)
}

// ServeWithOptions starts a node listener and takes ownership of it even if startup fails.
func (a *Authority) ServeWithOptions(ctx context.Context, g *cluster.Gateway, bind func(*rpc.Registry), options ServerOptions, compression ...rpc.Compression) (_ func() error, err error) {
	pending := options.Channel
	defer func() {
		if !drivercheck.Nil(pending) {
			err = errors.Join(err, pending.Close())
		}
	}()
	if len(compression) > 1 {
		return nil, errors.New("only one compression configuration is allowed")
	}
	if options.Compressor != nil {
		compression = []rpc.Compression{{}}
	}
	bus, err := server.New(nil, options.Channel, compression...)
	if err != nil {
		return nil, err
	}
	pending = nil // The RPC server now owns the listener.
	control := g.ControlExact(bus, a.validate)
	if bind != nil {
		bind(control)
	}
	if err = g.CheckBindings(control); err != nil {
		_ = bus.Close()
		return nil, err
	}
	config := server.Config{
		Registry: control, Authorize: a.authorize,
		Serializer: options.Serializer, Compressor: options.Compressor,
		OnSession: func(s *server.Session) {
			id := s.Endpoint().Meta().PrincipalID
			logger := telemetry.FromContext(ctx).Logger("nodehost")
			source := observe.Identify(s.Context(), observe.Identity{Node: id, Session: s.ID()})
			logger.InfoContext(source, "Node connected")
			context.AfterFunc(s.Context(), func() { logger.InfoContext(source, "Node disconnected") })
		},
	}
	if err = bus.Start(observe.Side(ctx, observe.Gateway), config); err != nil {
		_ = bus.Close()
		return nil, err
	}
	if options.Mount != nil {
		options.Mount()
	}
	var removeSource func()
	if inventory := inspect.From(ctx); inventory != nil {
		removeSource = inventory.NodeSource(func() []inspect.Node {
			current := g.Nodes()
			out := make([]inspect.Node, 0, len(current))
			for _, id := range slices.Sorted(maps.Keys(current)) {
				status := current[id]
				out = append(out, inspect.Node{
					ID: id, SessionID: status.SessionID, Version: status.Version,
					Transport: status.Transport, TransportEpoch: status.TransportEpoch,
					Capacity: status.Capacity, Busy: status.Busy, Calls: status.Calls,
					Services: slices.Sorted(maps.Keys(status.Services)),
				})
			}
			return out
		})
	}
	return func() error {
		if removeSource != nil {
			removeSource()
		}
		return bus.Close()
	}, nil
}

// ClientConfig validates the bearer credential and encodes it for the channel.
func (c Credential) ClientConfig() (client.Config, error) {
	if !validName.MatchString(c.ID) || !validName.MatchString(c.Profile) || len(c.Token) != 64 {
		return client.Config{}, errors.New("nodehost: invalid credential")
	}
	if _, err := hex.DecodeString(c.Token); err != nil {
		return client.Config{}, errors.New("nodehost: invalid credential")
	}
	return client.Config{Credentials: []byte(c.ID + ":" + c.Profile + ":" + c.Token)}, nil
}

// IssueCLI loads the standard channel public pin lazily. Custom channel credentials carry no pin.
func IssueCLI(profiles Profiles, defaultDir string, args []string, loadPin func() ([]byte, error)) error {
	f := flag.NewFlagSet("issue-node", flag.ContinueOnError)
	profile := f.String("profile", "", "node profile")
	id := f.String("id", "", "node ID")
	out := f.String("out", "", "credential path")
	dir := f.String("dir", defaultDir, "authority directory")
	custom := f.Bool("custom-channel", false, "issue a credential for an application-defined channel")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 || *out == "" || !validName.MatchString(*id) || len(profiles[*profile]) == 0 {
		return errors.New("nodehost: profile, id and out are required")
	}
	var pin []byte
	if !*custom {
		if loadPin == nil {
			return errors.New("nodehost: missing server pin loader")
		}
		var err error
		pin, err = loadPin()
		if err != nil {
			return err
		}
		if len(pin) == 0 {
			return errors.New("nodehost: missing server pin")
		}
	}
	a, err := OpenCredentials(*dir, profiles)
	if err != nil {
		return err
	}
	if err = a.Issue(*profile, *id, *out, pin); err != nil {
		return fmt.Errorf("issue node: %w", err)
	}
	return nil
}
