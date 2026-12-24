package worker

import (
	"encoding/base64"
	"strings"
	"testing"
	"time"

	"github.com/francisco3ferraz/conductor/internal/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The values come from the Standard Webhooks reference library's own test.
func TestSignatureFollowsStandardWebhooks(t *testing.T) {
	t.Setenv("SECRET", "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw")
	keys, err := SigningKeys([]config.Receiver{{Host: "receiver.test", SecretEnv: "SECRET"}})
	require.NoError(t, err)

	got := sign(keys["receiver.test"], "msg_p5jXN8AQM9LWM0D4loKWxJek", time.Unix(1614265330, 0), []byte(`{"test": 2432232314}`))

	assert.Equal(t, "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE=", got)
}

func TestSigningKeysAreReadPerReceiver(t *testing.T) {
	a, b := strings.Repeat("a", 24), strings.Repeat("b", 64)
	t.Setenv("SECRET_A", "whsec_"+base64.StdEncoding.EncodeToString([]byte(a)))
	t.Setenv("SECRET_B", "whsec_"+base64.StdEncoding.EncodeToString([]byte(b)))

	keys, err := SigningKeys([]config.Receiver{{Host: "a.test", SecretEnv: "SECRET_A"}, {Host: "b.test:8443", SecretEnv: "SECRET_B"}})

	require.NoError(t, err)
	assert.Equal(t, map[string][]byte{"a.test": []byte(a), "b.test:8443": []byte(b)}, keys)
}

func TestSigningKeysRefuseABadSecret(t *testing.T) {
	encode := func(n int) string { return base64.StdEncoding.EncodeToString(make([]byte, n)) }
	for name, secret := range map[string]string{
		"unset":      "",
		"no prefix":  encode(32),
		"not base64": "whsec_" + strings.Repeat("!", 32),
		"too short":  "whsec_" + encode(23),
		"too long":   "whsec_" + encode(65),
	} {
		t.Run(name, func(t *testing.T) {
			t.Setenv("SECRET", secret)
			_, err := SigningKeys([]config.Receiver{{Host: "receiver.test", SecretEnv: "SECRET"}})
			assert.EqualError(t, err, "the signing secret of receiver receiver.test, SECRET, must be whsec_ followed by 24 to 64 bytes in base64")
		})
	}
}
