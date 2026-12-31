package standard

import (
	"context"
	"crypto/ed25519"

	"github.com/v-grabko1999/seagull-rpc/channel/seagull/protection"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/rotation"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull/transport"
)

// Metadata contains values authenticated by a completed standard handshake.
type Metadata struct {
	Dictionary     []byte
	ResumeUsed     bool
	ResumeIdentity string
}

// ResumeTicket is the ticket material required by one handshake.
type ResumeTicket struct {
	ID       string
	Secret   [32]byte
	Identity string
}

// Client is a one-use standard client handshake.
type Client struct {
	Trust          *rotation.Trust
	KeyID          string
	MLDSAPublicKey []byte
	Dictionary     []byte
	Resume         *ResumeTicket
	Metadata       Metadata
}

func (*Client) ID() string { return ID }
func (d *Client) Handshake(ctx context.Context, conn transport.FrameConn) (protection.Channel, error) {
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	h, err := performClientHandshake(conn, d.Trust, d.KeyID, d.MLDSAPublicKey, d.Dictionary, d.Resume)
	if err != nil {
		return nil, err
	}
	defer clear(h.Key)
	frames, err := New(h.Key, false)
	if err != nil {
		return nil, err
	}
	d.Metadata = Metadata{Dictionary: h.Dictionary, ResumeUsed: h.ResumeUsed, ResumeIdentity: h.ResumeIdentity}
	return frames, nil
}

// Server is a one-use standard server handshake.
type Server struct {
	KeyHistory      *rotation.History
	MLDSAPrivateKey []byte
	SignPriv        ed25519.PrivateKey
	KeyID           string
	Dictionary      []byte
	DictionaryHash  string
	Consume         func(id string, proof, message []byte) (ResumeTicket, error)
	Metadata        Metadata
}

func (*Server) ID() string { return ID }
func (d *Server) Handshake(ctx context.Context, conn transport.FrameConn) (protection.Channel, error) {
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	h, err := performServerHandshake(conn, d)
	if err != nil {
		return nil, err
	}
	defer clear(h.Key)
	frames, err := New(h.Key, true)
	if err != nil {
		return nil, err
	}
	d.Metadata = Metadata{Dictionary: h.Dictionary, ResumeUsed: h.ResumeUsed, ResumeIdentity: h.ResumeIdentity}
	return frames, nil
}
