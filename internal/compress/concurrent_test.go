package compress

import (
	"bytes"
	"strings"
	"sync"
	"testing"
)

func TestDictionaryCodecsRemainIndependentConcurrently(t *testing.T) {
	first := testDictionary(t)
	second := append([]byte(nil), first...)
	second[len(second)-1] ^= 1
	var workers sync.WaitGroup
	for _, dictionary := range [][]byte{nil, first, second} {
		codec, err := New(dictionary)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = codec.Close() })
		for i := 0; i < 4; i++ {
			workers.Add(1)
			go func() {
				defer workers.Done()
				input := bytes.Repeat([]byte("parallel RPC compression "), 256)
				for j := 0; j < 20; j++ {
					frame, err := codec.Compress(input)
					if err != nil {
						t.Error(err)
						return
					}
					output, err := codec.DecompressLimit(frame, len(input))
					if err != nil || !bytes.Equal(output, input) {
						t.Errorf("concurrent dictionary codec: %v", err)
						return
					}
				}
			}()
		}
	}
	workers.Wait()
}

func TestCodecCloseSynchronizesWithConcurrentOperations(t *testing.T) {
	codec, err := New(testDictionary(t))
	if err != nil {
		t.Fatal(err)
	}
	input := bytes.Repeat([]byte("concurrent Close "), 256)
	frame, err := codec.Compress(input)
	if err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	var workers sync.WaitGroup
	for i := 0; i < 8; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			<-start
			for j := 0; j < 20; j++ {
				_, err := codec.Compress(input)
				if err != nil && !strings.Contains(err.Error(), "closed") {
					t.Error(err)
				}
				output, err := codec.DecompressLimit(frame, len(input))
				if err != nil && !strings.Contains(err.Error(), "closed") || err == nil && !bytes.Equal(output, input) {
					t.Errorf("Close/decode synchronization: %v", err)
				}
			}
		}()
	}
	close(start)
	codec.Close()
	workers.Wait()
}
