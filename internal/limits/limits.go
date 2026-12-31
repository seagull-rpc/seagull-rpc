// Package limits defines shared bounds on Seagull payload allocations.
package limits

const (
	// Message limits the size of a serialized message before compression.
	Message = 64 << 20
	// Stream bounds encoded stream messages, including a 1 MiB file chunk,
	// framing metadata and expansion introduced by the serializer.
	Stream = 2 << 20
	// Compressed includes one flags byte for an uncompressed frame.
	Compressed = Message + 1
	// Encrypted includes the maximum overhead of a protection driver.
	Encrypted          = Compressed + ProtectionOverhead
	ProtectionOverhead = 256
	// Handshake limits the JSON size before base64 decoding.
	Handshake = 16 << 10
)
