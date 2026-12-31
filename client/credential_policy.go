package client

import (
	"errors"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// ValidateCredentialURL requires HTTPS for remote credentials. For local development it
// allows HTTP on an explicit loopback address, excluding DNS aliases.
func ValidateCredentialURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Opaque != "" || u.User != nil || u.Fragment != "" || u.Hostname() == "" {
		return nil, errors.New("invalid authorization server address")
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, errors.New("authorization URL must use HTTP or HTTPS")
	}
	if strings.HasSuffix(u.Host, ":") || (strings.Count(u.Host, ":") > 1 && !strings.HasPrefix(u.Host, "[")) {
		return nil, errors.New("invalid authorization server address")
	}
	if port := u.Port(); port != "" {
		n, err := strconv.Atoi(port)
		if err != nil || n < 1 || n > 65535 {
			return nil, errors.New("invalid authorization server port")
		}
	}
	if u.Scheme == "http" {
		switch strings.ToLower(u.Hostname()) {
		case "localhost", "127.0.0.1", "::1":
		default:
			return nil, errors.New("remote authorization requires HTTPS")
		}
	}
	return u, nil
}

// ValidateCredentialOrigin restricts credentials to the original sign-in origin.
func ValidateCredentialOrigin(target, original string) error {
	a, err := ValidateCredentialURL(target)
	if err != nil {
		return err
	}
	b, err := ValidateCredentialURL(original)
	if err != nil {
		return err
	}
	if a.Scheme != b.Scheme || !strings.EqualFold(a.Hostname(), b.Hostname()) || credentialPort(a) != credentialPort(b) {
		return errors.New("cannot send credentials to a different origin")
	}
	return nil
}

func credentialPort(u *url.URL) string {
	if port := u.Port(); port != "" {
		return port
	}
	if u.Scheme == "https" {
		return "443"
	}
	return "80"
}

// CheckCredentialRedirect rejects downgrades and cross-origin redirects before sending
// another request.
func CheckCredentialRedirect(req *http.Request, via []*http.Request) error {
	if len(via) == 0 || len(via) >= 10 {
		return errors.New("invalid authorization redirect")
	}
	return ValidateCredentialOrigin(req.URL.String(), via[0].URL.String())
}
