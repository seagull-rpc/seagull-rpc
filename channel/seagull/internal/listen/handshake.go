package listen

import (
	"context"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/standard"
	"github.com/v-grabko1999/seagull-rpc/internal/seagull/wire"
)

func (b *Server) handshake(ctx context.Context, conn transport.FrameConn, tickets *resumptionStore) (*wire.Connection, error) {
	if b.config.Protection != nil {
		return wire.Handshake(ctx, b.config.Protection, conn)
	}
	d := &standard.Server{MLDSAPrivateKey: b.config.MLDSAPrivateKey, SignPriv: b.config.SignPriv, KeyID: b.config.KeyID, KeyHistory: b.config.KeyHistory}
	if b.dictionary != nil {
		d.Dictionary, d.DictionaryHash = b.dictionary.data, b.dictionary.hash
	}
	if tickets != nil {
		d.Consume = func(id string, proof, message []byte) (standard.ResumeTicket, error) {
			ticket, err := tickets.consume(id, proof, message)
			defer clear(ticket.secret[:])
			return standard.ResumeTicket{Secret: ticket.secret, Identity: ticket.identity}, err
		}
	}
	h, err := wire.Handshake(ctx, d, conn)
	if err != nil {
		return nil, err
	}
	h.Dictionary, h.ResumeUsed, h.ResumeIdentity = d.Metadata.Dictionary, d.Metadata.ResumeUsed, d.Metadata.ResumeIdentity
	return h, nil
}
