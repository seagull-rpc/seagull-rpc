// Package wire composes authenticated frames and RPC packets for one channel.
// It coordinates limits, deadlines, measurements and lifecycle. Drivers own
// the transport, channel protection, message representation and compression.
package wire
