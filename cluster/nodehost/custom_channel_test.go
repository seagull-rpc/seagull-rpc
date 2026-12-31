package nodehost

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/cluster"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

func TestNodeCustomChannel(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "authority")
	path := filepath.Join(dir, "node.json")
	profiles := Profiles{"chat": {"Chat"}}
	if err := IssueCLI(profiles, dir, []string{"-custom-channel", "-profile", "chat", "-id", "worker", "-out", path}, func() ([]byte, error) {
		t.Fatal("custom credential issuance requested a Seagull signing key")
		return nil, nil
	}); err != nil {
		t.Fatal(err)
	}
	cred, err := Read(path)
	if err != nil || len(cred.PublicKey) != 0 {
		t.Fatalf("custom credential must have no Seagull pin: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "server.key")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("custom issuance changed server.key: %v", err)
	}
	authority, err := OpenCredentials(dir, profiles)
	if err != nil {
		t.Fatal(err)
	}
	raw := "worker:chat:" + cred.Token
	if grant, err := authority.authorize(t.Context(), []byte(raw)); err != nil || grant.Principal.ID != "worker" {
		t.Fatalf("valid custom credential was rejected: %v", err)
	}
	if _, err := authority.authorize(t.Context(), []byte("worker:other:"+cred.Token)); err == nil {
		t.Fatal("custom credential bypassed the profile")
	}
}

type testListener struct {
	closes  int
	listens int
	err     error
}

func (*testListener) ValidateCompression(compression rpc.Compression) error {
	if compression.Mode == "invalid" {
		return errors.New("invalid compression mode")
	}
	return nil
}

func (l *testListener) Listen(context.Context, channel.ServerOptions) error {
	l.listens++
	return l.err
}

func (l *testListener) Close() error {
	l.closes++
	return nil
}

func TestCustomListenerClosedOnStartupFailure(t *testing.T) {
	for _, tc := range []struct {
		name        string
		compression []rpc.Compression
		listenError error
		wantListens int
	}{
		{name: "duplicate compression options", compression: []rpc.Compression{{}, {}}},
		{name: "invalid compression", compression: []rpc.Compression{{Mode: "invalid"}}},
		{name: "listen failure", listenError: errors.New("listen failed"), wantListens: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			listener := &testListener{err: tc.listenError}
			authority := &Authority{}
			gateway := cluster.New("test", rpc.NewRegistry())
			stop, err := authority.ServeWithOptions(t.Context(), gateway, nil, ServerOptions{Channel: listener}, tc.compression...)
			if err == nil || stop != nil || (tc.listenError != nil && !errors.Is(err, tc.listenError)) {
				t.Fatalf("unexpected startup result: %v", err)
			}
			if listener.closes != 1 || listener.listens != tc.wantListens {
				t.Fatalf("listener closed %d times and started %d times", listener.closes, listener.listens)
			}
		})
	}
}
