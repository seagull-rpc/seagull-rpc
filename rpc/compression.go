package rpc

// CompressionMode is the maximum compression allowed by a peer.
// An empty client preference accepts the server's choice.
type CompressionMode string

const (
	// CompressionOff disables compression.
	CompressionOff CompressionMode = "off"
	// CompressionZstd permits Zstandard compression without a dictionary.
	CompressionZstd CompressionMode = "zstd"
	// CompressionDictionary permits Zstandard compression with a dictionary.
	CompressionDictionary CompressionMode = "zstd-dict"
)

// Compression configures a server, including a generated node listener.
// A zero value leaves the choice of defaults to the channel.
type Compression struct {
	Mode CompressionMode
	// Dictionary contains Zstandard dictionary bytes. The standard Seagull
	// channel requires a dictionary in [CompressionDictionary] mode and an
	// empty slice in other modes. Authenticated peers can obtain the dictionary.
	Dictionary []byte
}

// CompressionStat describes the negotiated codec. Known is false for a codec
// that does not expose its compression configuration.
type CompressionStat struct {
	Known          bool
	Enabled        bool
	Algorithm      string
	DictionaryHash string // Hex-encoded SHA-256 digest, or empty if no dictionary is active.
}

// CompressionStatsProvider reports the active compression settings of a codec.
type CompressionStatsProvider interface {
	// CompressionStats returns a snapshot that can be requested during I/O.
	// Return a zero [CompressionStat] if the settings are unavailable.
	CompressionStats() CompressionStat
}

// CompressionStats reports the active codec, including a dictionary cutover.
func (e *Endpoint) CompressionStats() CompressionStat {
	if provider, ok := e.codec.(CompressionStatsProvider); ok {
		return provider.CompressionStats()
	}
	return CompressionStat{}
}
