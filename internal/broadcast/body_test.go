package broadcast

import (
	"sync"
	"testing"
)

func TestVariantIsolation(t *testing.T) {
	keys := []encoding{
		{"json", "off", ""},
		{"msgpack", "off", ""},
		{"msgpack", "zstd", ""},
		{"msgpack", "zstd", "dictionary-1"},
		{"msgpack", "zstd", "dictionary-2"},
		{"json", "zstd", "dictionary-1"},
	}
	var body Body
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range 128 {
		want := byte(i % len(keys))
		key := keys[want]
		wg.Go(func() {
			<-start
			v := body.EncodedVariant(key.format, key.codec, key.hash)
			data, _, err := v.Get(func() ([]byte, error) { return []byte{want}, nil })
			if err != nil || len(data) != 1 || data[0] != want {
				t.Errorf("variant %v = %v, %v, want [%d]", key, data, err, want)
			}
		})
	}
	close(start)
	wg.Wait()
	for i, key := range keys {
		v := body.EncodedVariant(key.format, key.codec, key.hash)
		data, hit, err := v.Get(func() ([]byte, error) {
			t.Error("rebuilt a published variant")
			return nil, nil
		})
		if err != nil || !hit || len(data) != 1 || int(data[0]) != i {
			t.Errorf("variant %v after fan-out = %v, reused %t, %v", key, data, hit, err)
		}
	}
}
