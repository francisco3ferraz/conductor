package rpc

import (
	"context"

	"google.golang.org/grpc/credentials"
)

// JWTCredentials implements credentials.PerRPCCredentials.
type JWTCredentials struct {
	newToken func() (string, error)
	insecure bool // send the token over a plaintext connection too
}

// NewJWTCredentials calls newToken for every RPC.
func NewJWTCredentials(newToken func() (string, error), allowInsecure bool) credentials.PerRPCCredentials {
	return &JWTCredentials{
		newToken: newToken,
		insecure: allowInsecure,
	}
}

func (j *JWTCredentials) GetRequestMetadata(ctx context.Context, uri ...string) (map[string]string, error) {
	token, err := j.newToken()
	if err != nil {
		return nil, err
	}
	return map[string]string{
		"authorization": "Bearer " + token,
	}, nil
}

func (j *JWTCredentials) RequireTransportSecurity() bool {
	return !j.insecure
}
