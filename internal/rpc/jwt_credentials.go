package rpc

import (
	"context"

	"google.golang.org/grpc/credentials"
)

// JWTCredentials implements credentials.PerRPCCredentials.
type JWTCredentials struct {
	token    string
	insecure bool // send the token over a plaintext connection too
}

func NewJWTCredentials(token string, allowInsecure bool) credentials.PerRPCCredentials {
	return &JWTCredentials{
		token:    token,
		insecure: allowInsecure,
	}
}

func (j *JWTCredentials) GetRequestMetadata(ctx context.Context, uri ...string) (map[string]string, error) {
	return map[string]string{
		"authorization": "Bearer " + j.token,
	}, nil
}

func (j *JWTCredentials) RequireTransportSecurity() bool {
	return !j.insecure
}
