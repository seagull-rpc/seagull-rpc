package compress

import (
	"encoding/hex"
	"errors"
	"strings"
)

// ValidateDictionaryHash accepts an empty string or a canonical hexadecimal SHA-256
// digest.
func ValidateDictionaryHash(hash string) error {
	if hash == "" {
		return nil
	}
	if len(hash) != 64 || strings.ToLower(hash) != hash {
		return errors.New("compression_dictionary_hash must be a 64-digit hexadecimal SHA-256 digest")
	}
	if _, err := hex.DecodeString(hash); err != nil {
		return errors.New("compression_dictionary_hash must be a 64-digit hexadecimal SHA-256 digest")
	}
	return nil
}
