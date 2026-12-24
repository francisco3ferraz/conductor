package security

import (
	"context"
	"testing"
	"time"

	"github.com/francisco3ferraz/conductor/api/proto"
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
	token, err := auth.GenerateToken("worker-1", RoleNode, time.Hour)
	require.NoError(t, err)

	claims, err := auth.ValidateToken(token)
	require.NoError(t, err)
	assert.Equal(t, "worker-1", claims.Subject)
	assert.Equal(t, RoleNode, claims.Role)

	_, err = auth.ValidateToken("Bearer " + token)
	assert.NoError(t, err, "the Bearer prefix is accepted")
}

func TestValidateTokenRejects(t *testing.T) {
	auth := newTestAuth(t, false)

	expired, err := auth.GenerateToken("worker-1", RoleNode, -time.Minute)
	require.NoError(t, err)
	_, err = auth.ValidateToken(expired)
	assert.ErrorContains(t, err, "token is expired")

	otherIssuer := NewAuthManager(&JWTConfig{SecretKey: "test-secret", Issuer: "someone-else", Audience: "conductor"}, zaptest.NewLogger(t))
	wrongIssuer, err := otherIssuer.GenerateToken("worker-1", RoleNode, time.Hour)
	require.NoError(t, err)
	_, err = auth.ValidateToken(wrongIssuer)
	assert.ErrorContains(t, err, "invalid issuer")

	otherSecret := NewAuthManager(&JWTConfig{SecretKey: "other-secret", Issuer: "conductor-test", Audience: "conductor"}, zaptest.NewLogger(t))
	wrongSecret, err := otherSecret.GenerateToken("worker-1", RoleNode, time.Hour)
	require.NoError(t, err)
	_, err = auth.ValidateToken(wrongSecret)
	assert.ErrorContains(t, err, "signature is invalid")
}

func callIntercepted(t *testing.T, auth *AuthManager, token string) (handled bool, err error) {
	t.Helper()
	return callMethod(t, auth, token, proto.MasterService_SubmitJob_FullMethodName)
}

func callMethod(t *testing.T, auth *AuthManager, token, method string) (handled bool, err error) {
	t.Helper()
	ctx := context.Background()
	if token != "" {
		ctx = metadata.NewIncomingContext(ctx, metadata.Pairs("authorization", "Bearer "+token))
	}
	handler := func(context.Context, any) (any, error) {
		handled = true
		return nil, nil
	}
	_, err = auth.AuthInterceptor()(ctx, nil, &grpc.UnaryServerInfo{FullMethod: method}, handler)
	return handled, err
}

func TestEachRoleReachesOnlyItsOwnMethods(t *testing.T) {
	const master, worker = "/proto.MasterService/", "/proto.WorkerService/"
	methods := map[Role][]string{
		RoleClient: {master + "SubmitJob", master + "GetJobStatus", master + "ListJobs", master + "CancelJob", master + "ListDLQ", master + "RetryFromDLQ", master + "GetClusterHealth", master + "ListWorkers"},
		RoleNode:   {master + "JoinCluster", master + "RegisterWorker", master + "Heartbeat", master + "ReportResult", worker + "AssignJob", worker + "CancelJob"},
	}
	require.Equal(t, len(proto.MasterService_ServiceDesc.Methods)+len(proto.WorkerService_ServiceDesc.Methods), len(methods[RoleClient])+len(methods[RoleNode]), "a new method must be listed here")

	auth := newTestAuth(t, false)
	for _, role := range []Role{RoleClient, RoleNode, ""} {
		token, err := auth.GenerateToken("someone", role, time.Hour)
		require.NoError(t, err)
		for owner, names := range methods {
			for _, method := range names {
				handled, err := callMethod(t, auth, token, method)
				if role == owner {
					assert.NoError(t, err, "%q calls %s", role, method)
					assert.True(t, handled, "%q calls %s", role, method)
				} else {
					assert.Equal(t, codes.PermissionDenied, status.Code(err), "%q calls %s", role, method)
					assert.False(t, handled, "%q calls %s", role, method)
				}
			}
		}
	}
}

func TestAuthInterceptor(t *testing.T) {
	auth := newTestAuth(t, false)
	valid, err := auth.GenerateToken("client", RoleClient, time.Hour)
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

	client, err := auth.GenerateToken("client", RoleClient, time.Hour)
	require.NoError(t, err)
	handled, err = callMethod(t, auth, client, proto.MasterService_JoinCluster_FullMethodName)
	assert.NoError(t, err)
	assert.True(t, handled, "development mode lets a call with the wrong role through")
}
