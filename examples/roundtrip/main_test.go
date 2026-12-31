package main

import "testing"

func TestRoundTrip(t *testing.T) {
	reply, err := run(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if want := "HELLO, SEAGULL!"; reply != want {
		t.Fatalf("reply = %q, want %q", reply, want)
	}
}
