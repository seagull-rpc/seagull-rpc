package server

import (
	"bytes"
	"crypto/ed25519"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/v-grabko1999/seagull-rpc/channel"
	"github.com/v-grabko1999/seagull-rpc/channel/seagull"
	"github.com/v-grabko1999/seagull-rpc/protocol"
	"github.com/v-grabko1999/seagull-rpc/rpc"
)

func TestEmbeddedCompressionSettings(t *testing.T) {
	dictionary := compressionDictionary(t, 0)
	cases := []struct {
		filename, content string
		want              rpc.CompressionMode
	}{
		{"app.json", `{"database":{"path":"chat.db"}}`, rpc.CompressionZstd},
		{"app.ini", "[compression]\nmode=off\n", rpc.CompressionOff},
		{"app.json", `{"compression":{"mode":"zstd-dict","dictionary":"assets/chat.dict"}}`, rpc.CompressionDictionary},
		{"app.ini", "[compression]\nmode=zstd-dict\ndictionary=assets/chat.dict\n", rpc.CompressionDictionary},
		{"app.json", `{"compression":{"mode":"gzip"}}`, ""},
		{"app.json", `{"node_compression":{"mode":"gzip"}}`, ""},
		{"app.ini", "[node_compression]\nmode=zstd-dict\n", ""},
		{"app.json", `{"node_compression":{"dictionary":"assets/chat.dict"}}`, ""},
		{"app.json", `{"node_compression":{"mode":"zstd-dict","dictionary":"../chat.dict"}}`, ""},
		{"app.json", `{"compression":{"mode":"zstd-dict"}}`, ""},
		{"app.json", `{"compression":{"mode":"zstd","dictionary":"assets/chat.dict"}}`, ""},
		{"app.json", `{"compression":{"mode":"zstd-dict","dictionary":"../chat.dict"}}`, ""},
		{"app.json", `{"compression":{"mode":"zstd-dict","dictionary":"empty"}}`, ""},
		{"app.json", `{"compression":{"mode":"zstd-dict","dictionary":"big"}}`, ""},
		{"app.json", `{"compression":{"mode":"zstd-dict","dictionary":"invalid"}}`, ""},
		{"app.json", `{"compression":{"mode":"zstd-dict","dictionary":"missing"}}`, ""},
	}
	for _, tc := range cases {
		files := fstest.MapFS{
			"app/" + tc.filename:   {Data: []byte(tc.content)},
			"app/assets/chat.dict": {Data: dictionary},
			"chat.dict":            {Data: dictionary},
			"app/empty":            {},
			"app/big":              {Data: make([]byte, protocol.DictionaryLimit+1)},
			"app/invalid":          {Data: []byte("plain text")},
		}
		got, err := seagull.LoadCompression(files, "app/"+tc.filename)
		if tc.want == "" {
			if err == nil {
				t.Errorf("accepted invalid config %s", tc.content)
			}
			continue
		}
		if err != nil || got.Clients.Mode != tc.want || (tc.want == rpc.CompressionDictionary) != bytes.Equal(got.Clients.Dictionary, dictionary) ||
			got.Nodes.Mode != rpc.CompressionOff || len(got.Nodes.Dictionary) != 0 {
			t.Errorf("%q: clients=%q nodes=%q, %v", tc.content, got.Clients.Mode, got.Nodes.Mode, err)
		}
	}
}

func TestIndependentCompressionSettings(t *testing.T) {
	clients, nodes := compressionDictionary(t, 0), compressionDictionary(t, 8530)
	for _, tc := range []struct {
		name, content string
		client, node  rpc.Compression
	}{
		{"app.json", `{"node_compression":{"mode":"zstd"}}`, rpc.Compression{Mode: rpc.CompressionZstd}, rpc.Compression{Mode: rpc.CompressionZstd}},
		{"app.ini", "[compression]\nmode=off\n[node_compression]\nmode=zstd-dict\ndictionary=node.dict\n", rpc.Compression{Mode: rpc.CompressionOff}, testCompression(nodes)},
		{"app.json", `{"compression":{"mode":"zstd-dict","dictionary":"client.dict"},"node_compression":{"mode":"zstd-dict","dictionary":"node.dict"}}`, testCompression(clients), testCompression(nodes)},
	} {
		files := fstest.MapFS{
			"app/" + tc.name:  {Data: []byte(tc.content)},
			"app/client.dict": {Data: clients},
			"app/node.dict":   {Data: nodes},
		}
		got, err := seagull.LoadCompression(files, "app/"+tc.name)
		if err != nil || got.Clients.Mode != tc.client.Mode || !bytes.Equal(got.Clients.Dictionary, tc.client.Dictionary) ||
			got.Nodes.Mode != tc.node.Mode || !bytes.Equal(got.Nodes.Dictionary, tc.node.Dictionary) {
			t.Errorf("%q: clients=%q nodes=%q, %v", tc.content, got.Clients.Mode, got.Nodes.Mode, err)
		}
	}
}

func TestSeagullListenerRejectsMalformedCompressionDictionary(t *testing.T) {
	_, key, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	listener := seagull.NewServer(seagull.ServerConfig{SignPriv: key, KeyID: "fixture"})
	defer listener.Close()
	if err := listener.Listen(t.Context(), channel.ServerOptions{
		Formats:    channel.Formats{Compression: rpc.CompressionDictionary},
		Dictionary: []byte("plain text"),
	}); err == nil || !strings.Contains(err.Error(), "Zstandard") {
		t.Fatalf("Listen error = %v, want invalid Zstandard dictionary", err)
	}
}

func TestServerRejectsAmbiguousCompression(t *testing.T) {
	dict := compressionDictionary(t, 0)
	for _, cfg := range []rpc.Compression{
		{Mode: "unknown"}, {Mode: rpc.CompressionDictionary}, {Dictionary: dict},
		{Mode: rpc.CompressionZstd, Dictionary: dict}, {Mode: rpc.CompressionOff, Dictionary: dict},
	} {
		if s, err := New(unavailableStorage{}, seagull.NewServer(seagull.ServerConfig{}), cfg); err == nil {
			s.Close()
			t.Errorf("accepted mode %q with %d dictionary bytes", cfg.Mode, len(cfg.Dictionary))
		}
	}
}
