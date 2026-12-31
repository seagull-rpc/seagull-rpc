package quic

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"github.com/pion/ice/v4"
	"github.com/pion/stun/v4"
)

const (
	// For unstable UDP or NAT paths, reduce check frequency and allow more time to
	// validate each candidate pair.
	directICECheckInterval      = 300 * time.Millisecond
	directICEMaxBindingRequests = uint16(15)
)

// directConfig preserves the ICE provider's environment policy.
type directConfig struct {
	BindIP          string
	Interface       string
	STUNServers     []string
	IncludeLoopback bool
	HostOnly        bool

	NegotiationTimeout time.Duration

	QUICMaxIdleTimeout time.Duration
	QUICKeepAlive      time.Duration
}

func (config directConfig) normalized() directConfig {
	if config.HostOnly {
		config.STUNServers = nil
	} else if len(config.STUNServers) == 0 {
		config.STUNServers = []string{
			"stun:stun.cloudflare.com:3478",
			"stun:stun.l.google.com:19302",
		}
	}
	if config.NegotiationTimeout <= 0 {
		config.NegotiationTimeout = 20 * time.Second
	}
	if config.QUICMaxIdleTimeout <= 0 {
		config.QUICMaxIdleTimeout = 45 * time.Second
	}
	if config.QUICKeepAlive <= 0 {
		config.QUICKeepAlive = 10 * time.Second
	}
	return config
}

func newDirectICEAgent(config directConfig) (*ice.Agent, error) {
	options, err := directICEAgentOptions(config)
	if err != nil {
		return nil, err
	}
	return ice.NewAgentWithOptions(options...)
}

func directICEAgentOptions(config directConfig) ([]ice.AgentOption, error) {
	urls := make([]*stun.URI, 0, len(config.STUNServers))
	for _, rawURL := range config.STUNServers {
		uri, err := stun.ParseURI(rawURL)
		if err != nil {
			return nil, fmt.Errorf("parse STUN server %q: %w", rawURL, err)
		}
		if uri.Scheme != stun.SchemeTypeSTUN && uri.Scheme != stun.SchemeTypeSTUNS {
			return nil, fmt.Errorf("direct transport does not support relay URL %q", rawURL)
		}
		urls = append(urls, uri)
	}

	var bindIP net.IP
	if config.BindIP != "" {
		bindIP = net.ParseIP(config.BindIP)
		if bindIP == nil {
			return nil, fmt.Errorf("invalid direct BindIP %q", config.BindIP)
		}
	}
	types := []ice.CandidateType{ice.CandidateTypeHost}
	if !config.HostOnly {
		types = append(types, ice.CandidateTypeServerReflexive)
	}
	options := []ice.AgentOption{
		ice.WithUrls(urls),
		ice.WithNetworkTypes([]ice.NetworkType{ice.NetworkTypeUDP4, ice.NetworkTypeUDP6}),
		ice.WithCandidateTypes(types),
		ice.WithCheckInterval(directICECheckInterval),
		ice.WithMaxBindingRequests(directICEMaxBindingRequests),
		ice.WithMulticastDNSMode(ice.MulticastDNSModeDisabled),
		ice.WithDisableActiveTCP(),
	}
	if config.IncludeLoopback {
		options = append(options, ice.WithIncludeLoopback())
	}
	if config.Interface != "" {
		interfaceName := config.Interface
		options = append(options, ice.WithInterfaceFilter(func(candidate string) bool {
			return candidate == interfaceName
		}))
	}
	if bindIP != nil {
		options = append(options, ice.WithIPFilter(func(candidate net.IP) bool {
			return candidate.Equal(bindIP)
		}))
	}
	return options, nil
}

type localICEInfo struct {
	Ufrag      string
	Password   string
	Candidates []string
}

func gatherLocalICE(ctx context.Context, agent *ice.Agent) (localICEInfo, error) {
	var info localICEInfo
	if err := ctx.Err(); err != nil {
		return info, context.Cause(ctx)
	}
	ufrag, password, err := agent.GetLocalUserCredentials()
	if err != nil {
		return info, fmt.Errorf("get local ICE credentials: %w", err)
	}
	info.Ufrag = ufrag
	info.Password = password

	var candidatesMu sync.Mutex
	var candidates []string
	gathered := make(chan struct{})
	var gatheredOnce sync.Once
	if err := agent.OnCandidate(func(candidate ice.Candidate) {
		if candidate == nil {
			gatheredOnce.Do(func() { close(gathered) })
			return
		}
		candidatesMu.Lock()
		candidates = append(candidates, candidate.Marshal())
		candidatesMu.Unlock()
	}); err != nil {
		return localICEInfo{}, fmt.Errorf("register ICE candidate handler: %w", err)
	}
	if err := agent.GatherCandidates(); err != nil {
		return localICEInfo{}, fmt.Errorf("gather ICE candidates: %w", err)
	}
	select {
	case <-ctx.Done():
		return localICEInfo{}, context.Cause(ctx)
	case <-gathered:
	}
	candidatesMu.Lock()
	defer candidatesMu.Unlock()
	if len(candidates) == 0 {
		return info, errors.New("ICE gathering produced no candidates")
	}
	info.Candidates = append([]string(nil), candidates...)
	return info, nil
}

func addRemoteICECandidates(agent *ice.Agent, candidates []string) error {
	if len(candidates) == 0 {
		return errors.New("remote ICE candidate list is empty")
	}
	for _, rawCandidate := range candidates {
		candidate, err := ice.UnmarshalCandidate(rawCandidate)
		if err != nil {
			return fmt.Errorf("parse remote ICE candidate: %w", err)
		}
		if err := agent.AddRemoteCandidate(candidate); err != nil {
			return fmt.Errorf("add remote ICE candidate: %w", err)
		}
	}
	return nil
}

func negotiationTimeout(d time.Duration) time.Duration {
	if d <= 0 {
		return 8 * time.Second
	}
	return d
}
