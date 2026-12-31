package session

import (
	"errors"
	"time"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/internal/drivercheck"
)

func ValidateProviders(providers []transport.Provider) error {
	if len(providers) == 0 || len(providers) > 32 {
		return errors.New("empty transport set")
	}
	ids := make(map[string]bool)
	for _, provider := range providers {
		if drivercheck.Nil(provider) || provider.ID() == "" || len(provider.ID()) > 128 || ids[provider.ID()] {
			return errors.New("invalid or duplicate transport ID")
		}
		ids[provider.ID()] = true
	}
	return nil
}

func NegotiationTimeout(d time.Duration) time.Duration {
	if d <= 0 {
		return 8 * time.Second
	}
	return d
}

var ErrChannelClosed = errChannelClosed
