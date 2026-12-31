package protocol

import "github.com/v-grabko1999/seagull-rpc/internal/drivercontrol"

// BootstrapHello offers the client's formats, channel profiles, and credentials.
type BootstrapHello struct {
	Serializer  string `msgpack:"Serializer,omitempty"`
	Protection  string `msgpack:"Protection,omitempty"`
	Compression string `msgpack:"Compression,omitempty"`
	// CancelRPC reports that the client accepts remote call cancellation.
	CancelRPC   bool `msgpack:"CancelRPC,omitempty"`
	Credentials []byte
	Profiles    []string
	// ResumeRequested asks for a new ticket after successful authorization.
	ResumeRequested bool `msgpack:"ResumeRequested,omitempty"`
}

// BootstrapReady confirms authorization and reports the negotiated session settings.
type BootstrapReady struct {
	Serializer  string `msgpack:"Serializer,omitempty"`
	Protection  string `msgpack:"Protection,omitempty"`
	Compression string `msgpack:"Compression,omitempty"`
	Role        string `msgpack:"Role,omitempty"`
	// CancelRPC reports that the server accepts remote call cancellation.
	CancelRPC     bool            `msgpack:"CancelRPC,omitempty"`
	BufferProfile string          `msgpack:"BufferProfile,omitempty"`
	Dictionary    *DictionaryInfo `msgpack:"Dictionary,omitempty"`
	SessionID     string
	ChannelID     string
	// WSServerIP is the local TCP address of the actual WebSocket connection.
	// This may be an internal IP when a reverse proxy terminates public traffic.
	WSServerIP      string `msgpack:"WSServerIP,omitempty"`
	ResumeID        string `msgpack:"ResumeID,omitempty"`
	ResumeSecret    []byte `msgpack:"ResumeSecret,omitempty"`
	ResumeExpiresAt int64  `msgpack:"ResumeExpiresAt,omitempty"`
}

// DictionaryLimit bounds one dictionary in storage and in the built-in RPC.
const DictionaryLimit = 1 << 20

// ControlDictionaryGet requests the advertised dictionary.
const ControlDictionaryGet = drivercontrol.Root + "dictionary.get"

// ControlDictionaryUse confirms the dictionary is ready to use on the channel.
const ControlDictionaryUse = drivercontrol.Root + "dictionary.use"

// DictionaryInfo advertises a dictionary. Bootstrap can finish before delivery.
type DictionaryInfo struct {
	Hash string
	Size int
}

// DictionaryRequest identifies a dictionary by hash and by the channel that uses it.
type DictionaryRequest struct {
	Hash      string
	ChannelID string
}

// DictionaryResult carries the dictionary bytes for the requested hash.
type DictionaryResult struct{ Data []byte }
