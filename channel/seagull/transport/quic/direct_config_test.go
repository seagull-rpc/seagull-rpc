package quic

import (
	"slices"
	"testing"
)

func TestDirectConfigDefaultSTUNServers(t *testing.T) {
	want := []string{"stun:stun.cloudflare.com:3478", "stun:stun.l.google.com:19302"}
	for _, servers := range [][]string{nil, {}} {
		config := (directConfig{STUNServers: servers}).normalized()
		if !slices.Equal(config.STUNServers, want) {
			t.Fatalf("default STUN servers: got %v, want %v", config.STUNServers, want)
		}
		config.STUNServers[0] = "stun:changed.example:3478"
		if next := (directConfig{}).normalized(); !slices.Equal(next.STUNServers, want) {
			t.Fatalf("changing configuration affected default addresses: %v", next.STUNServers)
		}
	}
}

func TestDirectConfigCustomSTUNServers(t *testing.T) {
	want := []string{"stun:custom.example:3478"}
	config := (directConfig{STUNServers: want}).normalized()
	if !slices.Equal(config.STUNServers, want) {
		t.Fatalf("custom STUN servers overwritten: %v", config.STUNServers)
	}
}

func TestHostOnlySkipsSTUN(t *testing.T) {
	for _, list := range [][]string{nil, {"stun:unreachable.invalid:3478"}} {
		config := (directConfig{HostOnly: true, STUNServers: list}).normalized()
		if len(config.STUNServers) != 0 {
			t.Fatal(config.STUNServers)
		}
		if _, err := directICEAgentOptions(config); err != nil {
			t.Fatal(err)
		}
	}
}

func TestNewDirectICEAgentWithOptions(t *testing.T) {
	agent, err := newDirectICEAgent(directConfig{
		BindIP:          "127.0.0.1",
		IncludeLoopback: true,
	})
	if err != nil {
		t.Fatalf("newDirectICEAgent: %v", err)
	}
	if err := agent.Close(); err != nil {
		t.Fatalf("agent.Close: %v", err)
	}

	parseAgent, err := newDirectICEAgent(directConfig{IncludeLoopback: true})
	if err != nil {
		t.Fatalf("new parse candidate agent: %v", err)
	}
	defer parseAgent.Close()
	if err := addRemoteICECandidates(parseAgent, nil); err == nil {
		t.Fatal("empty remote candidate list accepted")
	}
	if err := addRemoteICECandidates(parseAgent, []string{"not-an-ice-candidate"}); err == nil {
		t.Fatal("malformed remote ICE candidate accepted")
	}
}
