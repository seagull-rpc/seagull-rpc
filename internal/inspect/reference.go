package inspect

import (
	"crypto/sha256"
	"encoding/hex"
)

// SessionRef joins the projections of one logical session across processes
// without exporting its actual endpoint ID. Session IDs have random entropy.
func SessionRef(id string) string {
	if id == "" {
		return ""
	}
	sum := sha256.Sum256([]byte("seagull.session\x00" + id))
	return hex.EncodeToString(sum[:16])
}
