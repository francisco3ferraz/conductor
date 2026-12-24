package worker

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/francisco3ferraz/conductor/internal/config"
)

// Signatures follow https://github.com/standard-webhooks/standard-webhooks, so
// receivers can check them with an existing library.

// SigningKeys reads the key of each receiver, by host, from the environment
// variable the receiver names.
func SigningKeys(receivers []config.Receiver) (map[string][]byte, error) {
	keys := make(map[string][]byte, len(receivers))
	for _, r := range receivers {
		encoded, ok := strings.CutPrefix(os.Getenv(r.SecretEnv), "whsec_")
		key, err := base64.StdEncoding.DecodeString(encoded)
		if !ok || err != nil || len(key) < 24 || len(key) > 64 {
			return nil, fmt.Errorf("the signing secret of receiver %s, %s, must be whsec_ followed by 24 to 64 bytes in base64", r.Host, r.SecretEnv)
		}
		keys[r.Host] = key
	}
	return keys, nil
}

// sign returns the webhook-signature header.
func sign(key []byte, id string, at time.Time, body []byte) string {
	mac := hmac.New(sha256.New, key)
	fmt.Fprintf(mac, "%s.%d.%s", id, at.Unix(), body)
	return "v1," + base64.StdEncoding.EncodeToString(mac.Sum(nil))
}
