package client

import (
	"net/http"
	"net/url"
	"testing"
)

func TestCredentialURLPolicy(t *testing.T) {
	for _, raw := range []string{"https://remote.example", "http://localhost:9090", "http://127.0.0.1:9090", "http://[::1]:9090"} {
		if _, err := ValidateCredentialURL(raw); err != nil {
			t.Fatalf("valid URL %s: %v", raw, err)
		}
	}
	for _, raw := range []string{"http://remote.example", "http://localhost.", "http://127.0.0.2", "http://127.1", "http://[::ffff:127.0.0.1]", "https://user:fixture@server", "https:opaque", "//server", "https://server:", "http://::1:9090", "https://server:0", "https://server:65536", "https://server/#fragment"} {
		if _, err := ValidateCredentialURL(raw); err == nil {
			t.Fatalf("accepted unsafe URL: %s", raw)
		}
	}
}

func TestCredentialTransportRejectsDowngradeAndCrossOriginRedirect(t *testing.T) {
	original, _ := http.NewRequest("GET", "https://server.example:443/login", nil)
	for _, raw := range []string{"http://127.0.0.1/login", "http://server.example/login", "https://other.example/login", "https://server.example:444/login"} {
		u, _ := url.Parse(raw)
		if err := CheckCredentialRedirect(&http.Request{URL: u}, []*http.Request{original}); err == nil {
			t.Fatalf("unsafe redirect: %s", raw)
		}
	}
	req, _ := http.NewRequest("GET", "https://SERVER.example/next", nil)
	if err := CheckCredentialRedirect(req, []*http.Request{original}); err != nil {
		t.Fatalf("same-origin redirect: %v", err)
	}
	if err := CheckCredentialRedirect(req, make([]*http.Request, 10)); err == nil {
		t.Fatal("unbounded redirect chain")
	}
}
