package listen

import (
	"crypto/rand"
	"crypto/subtle"
	"errors"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/v-grabko1999/seagull-rpc/internal/seagull/standard"
)

const (
	defaultTicketTTL      = 30 * time.Minute
	maxOutstandingTickets = 4096
)

type resumeTicket struct {
	secret   [32]byte
	identity string
	expires  time.Time
}

// resumptionStore is deliberately process-local. Restart/expiry falls back to
// the ordinary signed X25519 handshake. No transport counters are persisted.
type resumptionStore struct {
	mu      sync.Mutex
	tickets map[string]resumeTicket
	ttl     time.Duration
	closed  bool
}

func newResumptionStore(ttl time.Duration) *resumptionStore {
	if ttl <= 0 {
		ttl = defaultTicketTTL
	}
	return &resumptionStore{tickets: make(map[string]resumeTicket), ttl: ttl}
}

func (s *resumptionStore) issue(identity string) (string, []byte, int64, error) {
	if identity == "" {
		return "", nil, 0, errors.New("empty resumption identity")
	}
	var secret [32]byte
	if _, err := rand.Read(secret[:]); err != nil {
		return "", nil, 0, err
	}
	id := uuid.NewString()
	expires := time.Now().Add(s.ttl)
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		clear(secret[:])
		return "", nil, 0, errors.New("resumption store closed")
	}
	for key, ticket := range s.tickets {
		if !time.Now().Before(ticket.expires) {
			clear(ticket.secret[:])
			delete(s.tickets, key)
		}
	}
	if len(s.tickets) >= maxOutstandingTickets {
		s.mu.Unlock()
		clear(secret[:])
		return "", nil, 0, errors.New("resumption ticket capacity exceeded")
	}
	s.tickets[id] = resumeTicket{secret: secret, identity: identity, expires: expires}
	s.mu.Unlock()
	reply := append([]byte(nil), secret[:]...)
	clear(secret[:])
	return id, reply, expires.Unix(), nil
}

func (s *resumptionStore) revoke(id string) {
	s.mu.Lock()
	ticket, exists := s.tickets[id]
	if exists {
		clear(ticket.secret[:])
		delete(s.tickets, id)
	}
	s.mu.Unlock()
}

func (s *resumptionStore) revokeIdentity(identity string) {
	s.mu.Lock()
	for id, ticket := range s.tickets {
		if ticket.identity == identity {
			clear(ticket.secret[:])
			delete(s.tickets, id)
		}
	}
	s.mu.Unlock()
}

// consume is atomic and rejects replay even if the original handshake aborts.
// An aborted refresh may need one ordinary fresh handshake to recover.
func (s *resumptionStore) consume(id string, proof, message []byte) (resumeTicket, error) {
	if len(id) != 36 || len(proof) != 32 {
		return resumeTicket{}, errors.New("invalid resumption ticket")
	}
	s.mu.Lock()
	ticket, exists := s.tickets[id]
	if s.closed || !exists || !time.Now().Before(ticket.expires) {
		s.mu.Unlock()
		return resumeTicket{}, errors.New("expired or unknown resumption ticket")
	}
	expected := standard.ResumptionMAC(ticket.secret[:], message)
	valid := subtle.ConstantTimeCompare(expected, proof) == 1
	clear(expected)
	if valid {
		delete(s.tickets, id)
	}
	s.mu.Unlock()
	if !valid {
		return resumeTicket{}, errors.New("invalid resumption proof")
	}
	return ticket, nil
}

func (s *resumptionStore) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed = true
	for id, ticket := range s.tickets {
		clear(ticket.secret[:])
		delete(s.tickets, id)
	}
}

// RevokeResumptionIdentity invalidates outstanding browser tickets. It does
// not affect any Go client or active Seagull transport.
func (b *Server) RevokeResumptionIdentity(identity string) {
	if b.resumption != nil && identity != "" {
		b.resumption.revokeIdentity(identity)
	}
}
