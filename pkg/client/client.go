package client

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"time"

	proto "github.com/francisco3ferraz/conductor/api/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

// Client provides a high-level interface to interact with the Conductor master node
type Client struct {
	conn   *grpc.ClientConn
	client proto.MasterServiceClient
}

// ClientOption defines a functional option for configuring the client
type ClientOption func(*clientOptions)

type clientOptions struct {
	dialOptions []grpc.DialOption
	tlsConfig   *tlsConfig
	token       string
}

type tlsConfig struct {
	enabled    bool
	caFile     string
	certFile   string
	keyFile    string
	skipVerify bool
}

// WithToken adds a Bearer token to requests
func WithToken(token string) ClientOption {
	return func(o *clientOptions) {
		o.token = token
	}
}

// WithTLS enables TLS with the provided configuration
func WithTLS(caFile, certFile, keyFile string, skipVerify bool) ClientOption {
	return func(o *clientOptions) {
		o.tlsConfig = &tlsConfig{
			enabled:    true,
			caFile:     caFile,
			certFile:   certFile,
			keyFile:    keyFile,
			skipVerify: skipVerify,
		}
	}
}

// WithDialOptions adds custom gRPC dial options
func WithDialOptions(opts ...grpc.DialOption) ClientOption {
	return func(o *clientOptions) {
		o.dialOptions = append(o.dialOptions, opts...)
	}
}

// NewClient creates a new Conductor client
func NewClient(masterAddr string, opts ...ClientOption) (*Client, error) {
	options := &clientOptions{}

	// Apply options
	for _, opt := range opts {
		opt(options)
	}

	// Configure TLS if enabled
	if options.tlsConfig != nil && options.tlsConfig.enabled {
		var creds credentials.TransportCredentials
		var err error

		if options.tlsConfig.caFile != "" && options.tlsConfig.certFile != "" && options.tlsConfig.keyFile != "" {
			// mTLS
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
			// TLS with custom CA (no client auth)
			creds, err = credentials.NewClientTLSFromFile(options.tlsConfig.caFile, "")
			if err != nil {
				return nil, fmt.Errorf("failed to load CA cert: %w", err)
			}
		} else {
			// System TLS
			creds = credentials.NewTLS(&tls.Config{
				InsecureSkipVerify: options.tlsConfig.skipVerify,
			})
		}

		if err != nil {
			return nil, fmt.Errorf("failed to create TLS credentials: %w", err)
		}

		options.dialOptions = append(options.dialOptions, grpc.WithTransportCredentials(creds))
	} else {
		// Default to insecure if no TLS config provided
		options.dialOptions = append(options.dialOptions, grpc.WithTransportCredentials(insecure.NewCredentials()))
	}

	// Add token auth if provided
	if options.token != "" {
		options.dialOptions = append(options.dialOptions, grpc.WithPerRPCCredentials(tokenAuth{token: options.token}))
	}

	conn, err := grpc.NewClient(masterAddr, options.dialOptions...)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to master: %w", err)
	}

	return &Client{
		conn:   conn,
		client: proto.NewMasterServiceClient(conn),
	}, nil
}

type tokenAuth struct {
	token string
}

func (t tokenAuth) GetRequestMetadata(ctx context.Context, uri ...string) (map[string]string, error) {
	return map[string]string{
		"authorization": "Bearer " + t.token,
	}, nil
}

func (t tokenAuth) RequireTransportSecurity() bool {
	return false // Allow insecure (handled by transport credentials)
}

// Close closes the connection to the master
func (c *Client) Close() error {
	return c.conn.Close()
}

// SubmitJob submits a new job to the scheduler
func (c *Client) SubmitJob(ctx context.Context, jobType string, payload []byte, priority, maxRetries int32) (string, error) {
	return c.SubmitJobWithTimeout(ctx, jobType, payload, priority, maxRetries, 0)
}

// SubmitJobWithTimeout submits a new job to the scheduler with a timeout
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

// GetJobStatus retrieves the status of a specific job
func (c *Client) GetJobStatus(ctx context.Context, jobID string) (*proto.Job, error) {
	resp, err := c.client.GetJobStatus(ctx, &proto.GetJobStatusRequest{
		JobId: jobID,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to get job status: %w", err)
	}

	return resp.Job, nil
}

// ListJobs retrieves a list of jobs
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

// CancelJob cancels a job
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

// SubmitJobWithDefaults submits a job with default priority and retry settings
func (c *Client) SubmitJobWithDefaults(ctx context.Context, jobType string, payload []byte) (string, error) {
	return c.SubmitJob(ctx, jobType, payload, 5, 3)
}

// WaitForJobCompletion polls job status until it completes or context is cancelled
func (c *Client) WaitForJobCompletion(ctx context.Context, jobID string, pollInterval time.Duration) (*proto.Job, error) {
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-ticker.C:
			job, err := c.GetJobStatus(ctx, jobID)
			if err != nil {
				return nil, err
			}

			// Check if job is in terminal state
			switch job.Status {
			case "completed", "failed", "cancelled":
				return job, nil
			}
		}
	}
}
