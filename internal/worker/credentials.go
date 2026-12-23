package worker

import "context"

// jwtCredentials implements credentials.PerRPCCredentials with a new token for
// every call.
type jwtCredentials struct {
	newToken func() (string, error)
	insecure bool // send the token over a plaintext connection too
}

func (j *jwtCredentials) GetRequestMetadata(ctx context.Context, uri ...string) (map[string]string, error) {
	token, err := j.newToken()
	if err != nil {
		return nil, err
	}
	return map[string]string{
		"authorization": "Bearer " + token,
	}, nil
}

func (j *jwtCredentials) RequireTransportSecurity() bool {
	return !j.insecure
}
