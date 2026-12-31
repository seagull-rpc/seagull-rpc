package appdata

import (
	"crypto/ed25519"
	"encoding/base64"
	"strings"
	"testing"
)

func TestParseServerPublicKey(t *testing.T) {
	pub, _, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	pin := base64.StdEncoding.EncodeToString(pub)
	key, err := ParseServerPublicKey(pin + "\r\n")
	if err != nil || !key.Equal(pub) {
		t.Fatal("valid key", err)
	}
	for _, value := range []string{"", "not base64!", pin + pin, pin[:16] + "\n" + pin[16:], strings.TrimRight(pin, "="), base64.StdEncoding.EncodeToString(pub[:31])} {
		if _, err := ParseServerPublicKey(value); err == nil {
			t.Fatal("accepted invalid public key")
		}
	}
}
