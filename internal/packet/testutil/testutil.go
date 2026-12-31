// Package testutil adapts packet composition for integration fixtures.
package testutil

import (
	"github.com/v-grabko1999/seagull-rpc/internal/compress"
	"github.com/v-grabko1999/seagull-rpc/internal/limits"
	"github.com/v-grabko1999/seagull-rpc/internal/packet"
	"github.com/v-grabko1999/seagull-rpc/rpc"
	"github.com/v-grabko1999/seagull-rpc/serialization/messagepack"
)

func Marshal(m *rpc.Message) ([]byte, error) {
	c, _ := compress.New(nil)
	defer c.Close()
	return MarshalWithCompression(m, c)
}
func MarshalWithCompression(m *rpc.Message, c *compress.Codec) ([]byte, error) {
	p, b, e := packet.MarshalParts(m, messagepack.Serializer{}, c)
	return append(p, b...), e
}
func Unmarshal(b []byte, m *rpc.Message) error { return UnmarshalLimit(b, m, limits.Message) }
func UnmarshalLimit(b []byte, m *rpc.Message, n int) error {
	c, _ := compress.New(nil)
	defer c.Close()
	return UnmarshalLimitWithCompression(b, m, n, c)
}
func UnmarshalLimitWithCompression(b []byte, m *rpc.Message, n int, c *compress.Codec) error {
	return packet.Unmarshal(b, m, n, messagepack.Serializer{}, c)
}
func UnmarshalArgs(m *rpc.Message, v any) error {
	return (messagepack.Serializer{}).UnmarshalArgs(m, v)
}
func UnmarshalResult(m *rpc.Message, v any) error {
	return (messagepack.Serializer{}).UnmarshalResult(m, v)
}
func MarshalParts(m *rpc.Message, c *compress.Codec) ([]byte, []byte, error) {
	return packet.MarshalParts(m, messagepack.Serializer{}, c)
}
