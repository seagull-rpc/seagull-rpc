package dial

import (
	"errors"
	"time"

	"github.com/v-grabko1999/seagull-rpc/protocol"
)

// resumptionTicket belongs to one Client. The raw secret stays in memory.
type resumptionTicket struct {
	id        string
	secret    [32]byte
	expiresAt int64
}

func (b *Client) readResumptionTicket(profile string) *resumptionTicket {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.config.DisableResumption || profile != "ws" {
		return nil
	}
	if b.ticket != nil && b.ticket.expiresAt <= time.Now().Unix() {
		clear(b.ticket.secret[:])
		b.ticket = nil
	}
	if b.ticket == nil {
		return nil
	}
	ticket := *b.ticket
	return &ticket
}

// ClearResumption erases the in-memory ticket and keeps the authenticated session open.
func (b *Client) ClearResumption() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.ticket != nil {
		clear(b.ticket.secret[:])
		b.ticket = nil
	}
}

func (b *Client) discardResumptionTicket(id string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.ticket != nil && b.ticket.id == id {
		clear(b.ticket.secret[:])
		b.ticket = nil
	}
}

func (b *Client) rememberResumptionTicket(profile string, ready protocol.BootstrapReady, previousID string) error {
	if b.config.DisableResumption || profile != "ws" {
		return nil
	}
	if ready.ResumeID == "" && len(ready.ResumeSecret) == 0 && ready.ResumeExpiresAt == 0 {
		return nil
	}
	if ready.ResumeID == "" || len(ready.ResumeID) > 128 || len(ready.ResumeSecret) != 32 || ready.ResumeExpiresAt <= time.Now().Unix() || ready.ResumeExpiresAt > 1<<53-1 {
		return errors.New("invalid Seagull resumption ticket")
	}
	ticket := resumptionTicket{id: ready.ResumeID, expiresAt: ready.ResumeExpiresAt}
	copy(ticket.secret[:], ready.ResumeSecret)
	defer clear(ticket.secret[:])
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed {
		return errors.New("client closed while saving the ticket")
	}
	// Ignore stale completions after a ticket has been cleared or replaced.
	if (previousID == "" && b.ticket == nil) || (b.ticket != nil && b.ticket.id == previousID) {
		if b.ticket != nil {
			clear(b.ticket.secret[:])
		}
		stored := ticket
		b.ticket = &stored
	}
	return nil
}
