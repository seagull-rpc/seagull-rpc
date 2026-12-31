package listen

import (
	"bytes"
	"crypto/rand"
	"testing"
	"time"

	"github.com/v-grabko1999/seagull-rpc/internal/seagull/standard"
)

func TestResumptionTicketOneUse(t *testing.T) {
	store := newResumptionStore(time.Minute)
	id, secret, expiry, err := store.issue("user:7")
	if err != nil {
		t.Fatal(err)
	}
	defer clear(secret)
	if len(id) != 36 || len(secret) != 32 || expiry <= time.Now().Unix() {
		t.Fatal("invalid generated ticket")
	}
	var pub [32]byte
	if _, err := rand.Read(pub[:]); err != nil {
		t.Fatal(err)
	}
	nonce := bytes.Repeat([]byte{6}, 12)
	data := standard.ResumptionProofMessage(id, pub, nonce, time.Now().Unix(), "")
	validProof := standard.ResumptionMAC(secret, data)
	invalidProof := bytes.Repeat([]byte{9}, len(validProof))
	if _, err := store.consume(id, invalidProof, data); err == nil {
		t.Fatal("invalid proof accepted")
	}
	ticket, err := store.consume(id, validProof, data)
	if err != nil {
		t.Fatal(err)
	}
	if ticket.identity != "user:7" {
		t.Fatalf("identity = %q", ticket.identity)
	}
	if !bytes.Equal(ticket.secret[:], secret) {
		t.Fatal("ticket was corrupted")
	}
	if _, err := store.consume(id, validProof, data); err == nil {
		t.Fatal("replayed ticket accepted")
	}
	clear(ticket.secret[:])
	nextID, nextSecret, _, err := store.issue("user:7")
	if err != nil {
		t.Fatal(err)
	}
	defer clear(nextSecret)
	if nextID == id || bytes.Equal(nextSecret, secret) {
		t.Fatal("resumption did not rotate the ticket")
	}
}

func TestResumptionTicketExpiryAndRevocation(t *testing.T) {
	store := newResumptionStore(time.Minute)
	id, secret, _, err := store.issue("user:9")
	if err != nil {
		t.Fatal(err)
	}
	defer clear(secret)
	store.revokeIdentity("user:9")
	if _, err := store.consume(id, make([]byte, 32), []byte("test")); err == nil {
		t.Fatal("revoked ticket accepted")
	}
	id, secret2, _, err := store.issue("user:11")
	if err != nil {
		t.Fatal(err)
	}
	defer clear(secret2)
	store.mu.Lock()
	ticket := store.tickets[id]
	ticket.expires = time.Now().Add(-time.Second)
	store.tickets[id] = ticket
	store.mu.Unlock()
	if _, err := store.consume(id, make([]byte, 32), []byte("test")); err == nil {
		t.Fatal("expired ticket accepted")
	}
}

func TestIssuedTicketsAreDistinct(t *testing.T) {
	store := newResumptionStore(time.Minute)
	first, secret, _, err := store.issue("user:7")
	if err != nil {
		t.Fatal(err)
	}
	defer clear(secret)
	second, next, _, err := store.issue("user:7")
	if err != nil {
		t.Fatal(err)
	}
	defer clear(next)
	if first == second || bytes.Equal(secret, next) {
		t.Fatal("issued ticket was reused")
	}
}
