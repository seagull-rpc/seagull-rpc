package managed

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/cluster/nodehost"
	nodeseagull "github.com/v-grabko1999/seagull-rpc/cluster/nodehost/seagull"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

type recordingDialer struct {
	credentials string
	closed      bool
}

func (d *recordingDialer) Start(_ context.Context, opts channel.ClientOptions) error {
	d.credentials = string(opts.Credentials)
	return channel.ErrServerKey
}

func (*recordingDialer) Reconnect(context.Context) error { return nil }
func (d *recordingDialer) Close() error                  { d.closed = true; return nil }

func TestNodeCustomChannel(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "authority")
	path := filepath.Join(dir, "node.json")
	authority, err := nodehost.OpenCredentials(dir, nodehost.Profiles{"chat": {"Chat"}})
	if err != nil {
		t.Fatal(err)
	}
	if err = authority.Issue("chat", "worker", path, nil); err != nil {
		t.Fatal(err)
	}
	cred, err := nodehost.Read(path)
	if err != nil {
		t.Fatal(err)
	}
	dialer := &recordingDialer{}
	plan := &nodehost.Plan{
		Client: func(base, profile string, pin []byte) (nodehost.ClientOptions, error) {
			if base != "custom://host:1234" || profile != "custom" || len(pin) != 0 {
				t.Fatalf("base=%q profile=%q pin length=%d", base, profile, len(pin))
			}
			return nodehost.ClientOptions{Channel: func() channel.Dialer { return dialer }}, nil
		},
		Build: func(context.Context) ([]rpc.Service, func() error, error) {
			return []rpc.Service{service("Chat")}, nil, nil
		},
	}
	err = run(t.Context(), "v1", "chat", []string{"-config", path, "-server", "custom://host:1234", "-transport", "custom"}, plan)
	if !errors.Is(err, channel.ErrServerKey) || dialer.credentials != "worker:chat:"+cred.Token || !dialer.closed {
		t.Fatalf("err=%v credentials received=%t closed=%t", err, dialer.credentials != "", dialer.closed)
	}
	var requested bool
	plan.Client = nodeseagull.ManagedClient(func() ([]byte, error) {
		requested = true
		return make([]byte, 32), nil
	})
	err = run(t.Context(), "v1", "chat", []string{"-config", path}, plan)
	if err == nil || requested {
		t.Fatalf("standard worker accepted unpinned credential: err=%v load pin=%t", err, requested)
	}
}
