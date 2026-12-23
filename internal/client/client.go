// Package client submits jobs to a Conductor cluster and follows them.
package client

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/francisco3ferraz/conductor/api/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// Client calls one master, which forwards to the leader if it is a follower.
type Client struct {
	conn   *grpc.ClientConn
	client proto.MasterServiceClient
}

type Option func(*clientOptions)

type clientOptions struct {
	tlsConfig           *tlsConfig
	token               string
	allowPlaintextToken bool
}

type tlsConfig struct {
	caFile     string
	certFile   string
	keyFile    string
	skipVerify bool
}

func WithToken(token string) Option {
	return func(o *clientOptions) {
		o.token = token
	}
}

// AllowPlaintextToken lets New combine WithToken with a connection without TLS,
// where anyone on the network path can read the token and reuse it.
func AllowPlaintextToken() Option {
	return func(o *clientOptions) {
		o.allowPlaintextToken = true
	}
}

// WithTLS uses mTLS if all three files are given, server-only TLS against caFile
// if just that one is, and otherwise server-only TLS against the system's CAs.
func WithTLS(caFile, certFile, keyFile string, skipVerify bool) Option {
	return func(o *clientOptions) {
		o.tlsConfig = &tlsConfig{
			caFile:     caFile,
			certFile:   certFile,
			keyFile:    keyFile,
			skipVerify: skipVerify,
		}
	}
}

// New uses plaintext without WithTLS, and then refuses a token unless
// AllowPlaintextToken is given. It does not connect yet: an unreachable master
// shows up in the first call.
func New(masterAddr string, opts ...Option) (*Client, error) {
	options := &clientOptions{}

	for _, opt := range opts {
		opt(options)
	}

	if options.token != "" && options.tlsConfig == nil && !options.allowPlaintextToken {
		return nil, errors.New("refusing to send the token over a plaintext connection: use WithTLS, or AllowPlaintextToken to accept the risk")
	}

	dialOptions := []grpc.DialOption{grpc.WithDisableServiceConfig()}

	if options.tlsConfig != nil {
		var creds credentials.TransportCredentials

		if options.tlsConfig.caFile != "" && options.tlsConfig.certFile != "" && options.tlsConfig.keyFile != "" {
			cert, err := tls.LoadX509KeyPair(options.tlsConfig.certFile, options.tlsConfig.keyFile)
			if err != nil {
				return nil, fmt.Errorf("failed to load client cert/key: %w", err)
			}

			caCert, err := os.ReadFile(options.tlsConfig.caFile)
			if err != nil {
				return nil, fmt.Errorf("failed to read CA cert: %w", err)
			}

			caCertPool := x509.NewCertPool()
			if !caCertPool.AppendCertsFromPEM(caCert) {
				return nil, fmt.Errorf("failed to append CA cert to pool")
			}

			tlsConfig := &tls.Config{
				Certificates:       []tls.Certificate{cert},
				RootCAs:            caCertPool,
				InsecureSkipVerify: options.tlsConfig.skipVerify,
			}
			creds = credentials.NewTLS(tlsConfig)
		} else if options.tlsConfig.caFile != "" {
			var err error
			creds, err = credentials.NewClientTLSFromFile(options.tlsConfig.caFile, "")
			if err != nil {
				return nil, fmt.Errorf("failed to load CA cert: %w", err)
			}
		} else {
			creds = credentials.NewTLS(&tls.Config{
				InsecureSkipVerify: options.tlsConfig.skipVerify,
			})
		}

		dialOptions = append(dialOptions, grpc.WithTransportCredentials(creds))
	} else {
		dialOptions = append(dialOptions, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}

	if options.token != "" {
		dialOptions = append(dialOptions, grpc.WithPerRPCCredentials(tokenAuth{token: options.token, insecure: options.allowPlaintextToken}))
	}

	conn, err := grpc.NewClient(masterAddr, dialOptions...)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to master: %w", err)
	}

	return &Client{
		conn:   conn,
		client: proto.NewMasterServiceClient(conn),
	}, nil
}

type tokenAuth struct {
	token    string
	insecure bool // send the token over a plaintext connection too
}

func (t tokenAuth) GetRequestMetadata(ctx context.Context, uri ...string) (map[string]string, error) {
	return map[string]string{
		"authorization": "Bearer " + t.token,
	}, nil
}

func (t tokenAuth) RequireTransportSecurity() bool {
	return !t.insecure
}

func (c *Client) Close() error {
	return c.conn.Close()
}

func (c *Client) SubmitJob(ctx context.Context, jobType string, payload []byte, priority, maxRetries int32) (string, error) {
	return c.SubmitJobWithTimeout(ctx, jobType, payload, priority, maxRetries, 0)
}

func (c *Client) SubmitJobWithTimeout(ctx context.Context, jobType string, payload []byte, priority, maxRetries int32, timeoutSeconds int64) (string, error) {
	resp, err := c.client.SubmitJob(ctx, &proto.SubmitJobRequest{
		Type:           jobType,
		Payload:        payload,
		Priority:       priority,
		MaxRetries:     maxRetries,
		TimeoutSeconds: timeoutSeconds,
	})
	if err != nil {
		return "", fmt.Errorf("failed to submit job: %w", err)
	}

	if resp.Status != "success" {
		return "", fmt.Errorf("job submission failed: %s", resp.Message)
	}

	return resp.JobId, nil
}

func (c *Client) GetJobStatus(ctx context.Context, jobID string) (*proto.Job, error) {
	resp, err := c.client.GetJobStatus(ctx, &proto.GetJobStatusRequest{
		JobId: jobID,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to get job status: %w", err)
	}

	return resp.Job, nil
}

// ListJobs returns one page of jobs, oldest first, and how many there are in all.
func (c *Client) ListJobs(ctx context.Context, limit, offset int32) ([]*proto.Job, int32, error) {
	resp, err := c.client.ListJobs(ctx, &proto.ListJobsRequest{
		Limit:  limit,
		Offset: offset,
	})
	if err != nil {
		return nil, 0, fmt.Errorf("failed to list jobs: %w", err)
	}

	return resp.Jobs, resp.Total, nil
}

func (c *Client) CancelJob(ctx context.Context, jobID string) error {
	resp, err := c.client.CancelJob(ctx, &proto.CancelJobRequest{
		JobId: jobID,
	})
	if err != nil {
		return fmt.Errorf("failed to cancel job: %w", err)
	}

	if !resp.Success {
		return fmt.Errorf("cancel failed: %s", resp.Message)
	}

	return nil
}

func (c *Client) WaitForJobCompletion(ctx context.Context, jobID string, pollInterval time.Duration) (*proto.Job, error) {
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ticker.C:
			job, err := c.GetJobStatus(ctx, jobID)
			if status.Code(err) == codes.Unavailable {
				continue // the masters may be electing a leader
			}
			if err != nil {
				return nil, err
			}

			switch job.Status {
			case "completed", "failed", "cancelled":
				return job, nil
			}
		}
	}
}
