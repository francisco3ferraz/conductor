package security

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zaptest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func newTestAuth(t *testing.T, devMode bool) *AuthManager {
	return NewAuthManager(&JWTConfig{
		SecretKey:       "test-secret",
		Issuer:          "conductor-test",
		Audience:        "conductor",
		DevelopmentMode: devMode,
	}, zaptest.NewLogger(t))
}

func TestValidateToken(t *testing.T) {
	auth := newTestAuth(t, false)
	token, err := auth.GenerateToken("worker-1", time.Hour)
	require.NoError(t, err)

	claims, err := auth.ValidateToken(token)
	require.NoError(t, err)
	assert.Equal(t, "worker-1", claims.Subject)

	_, err = auth.ValidateToken("Bearer " + token)
	assert.NoError(t, err, "the Bearer prefix is accepted")
}

func TestValidateTokenRejects(t *testing.T) {
	auth := newTestAuth(t, false)

	expired, err := auth.GenerateToken("worker-1", -time.Minute)
	require.NoError(t, err)
	_, err = auth.ValidateToken(expired)
	assert.ErrorContains(t, err, "token is expired")

	otherIssuer := NewAuthManager(&JWTConfig{SecretKey: "test-secret", Issuer: "someone-else", Audience: "conductor"}, zaptest.NewLogger(t))
	wrongIssuer, err := otherIssuer.GenerateToken("worker-1", time.Hour)
	require.NoError(t, err)
	_, err = auth.ValidateToken(wrongIssuer)
	assert.ErrorContains(t, err, "invalid issuer")

	otherSecret := NewAuthManager(&JWTConfig{SecretKey: "other-secret", Issuer: "conductor-test", Audience: "conductor"}, zaptest.NewLogger(t))
	wrongSecret, err := otherSecret.GenerateToken("worker-1", time.Hour)
	require.NoError(t, err)
	_, err = auth.ValidateToken(wrongSecret)
	assert.ErrorContains(t, err, "signature is invalid")
}

func callIntercepted(t *testing.T, auth *AuthManager, token string) (handled bool, err error) {
	t.Helper()
	ctx := context.Background()
	if token != "" {
		ctx = metadata.NewIncomingContext(ctx, metadata.Pairs("authorization", "Bearer "+token))
	}
	handler := func(context.Context, interface{}) (interface{}, error) {
		handled = true
		return nil, nil
	}
	_, err = auth.AuthInterceptor()(ctx, nil, &grpc.UnaryServerInfo{FullMethod: "/proto.MasterService/SubmitJob"}, handler)
	return handled, err
}

func TestAuthInterceptor(t *testing.T) {
	auth := newTestAuth(t, false)
	valid, err := auth.GenerateToken("client", time.Hour)
	require.NoError(t, err)

	handled, err := callIntercepted(t, auth, valid)
	assert.NoError(t, err)
	assert.True(t, handled)

	handled, err = callIntercepted(t, auth, "")
	assert.Equal(t, codes.Unauthenticated, status.Code(err))
	assert.False(t, handled)

	handled, err = callIntercepted(t, auth, "not-a-jwt")
	assert.Equal(t, codes.Unauthenticated, status.Code(err))
	assert.False(t, handled)
}

func TestAuthInterceptor_DevelopmentMode(t *testing.T) {
	auth := newTestAuth(t, true)

	handled, err := callIntercepted(t, auth, "")
	assert.NoError(t, err)
	assert.True(t, handled, "development mode lets a call without a token through")

	handled, err = callIntercepted(t, auth, "not-a-jwt")
	assert.NoError(t, err)
	assert.True(t, handled, "development mode lets a call with a bad token through")
}
