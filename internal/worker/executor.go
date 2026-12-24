package worker

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/francisco3ferraz/conductor/internal/job"
	"go.uber.org/zap"
)

const requestTimeout = 10 * time.Second

// Executor runs a job by posting its body to its URL.
type Executor struct {
	keys   map[string][]byte // by receiver host
	client *http.Client
	logger *zap.Logger
}

// NewExecutor signs each request with the key of the receiver it goes to.
func NewExecutor(keys map[string][]byte, logger *zap.Logger) *Executor {
	return &Executor{
		keys: keys,
		client: &http.Client{
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		logger: logger,
	}
}

// Execute makes one attempt, which fails if ctx is cancelled.
func (e *Executor) Execute(ctx context.Context, j *job.Job) *job.Result {
	e.logger.Info("Executing job",
		zap.String("job_id", j.ID),
		zap.Int64("attempt", j.Attempt),
	)

	start := time.Now()
	statusCode, err := e.post(ctx, j)
	duration := time.Since(start)

	result := &job.Result{Success: err == nil, StatusCode: statusCode, DurationMs: duration.Milliseconds()}
	if err != nil {
		result.Error = err.Error()
	}

	e.logger.Info("Job execution complete",
		zap.String("job_id", j.ID),
		zap.Int64("attempt", j.Attempt),
		zap.Bool("success", result.Success),
		zap.Int("status_code", statusCode),
		zap.Duration("duration", duration),
	)

	return result
}

// post returns an error for any response but a 2xx.
func (e *Executor) post(ctx context.Context, j *job.Job) (statusCode int, err error) {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, j.URL, bytes.NewReader(j.Body))
	if err != nil {
		return 0, err
	}
	key, ok := e.keys[req.URL.Host]
	if !ok {
		return 0, fmt.Errorf("host %q is not in this worker's webhook.receivers", req.URL.Host)
	}
	now := time.Now()
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("webhook-id", j.ID)
	req.Header.Set("webhook-timestamp", strconv.FormatInt(now.Unix(), 10))
	req.Header.Set("webhook-signature", sign(key, j.ID, now, j.Body))

	resp, err := e.client.Do(req)
	if err != nil {
		return 0, err.(*url.Error).Err // without the URL, which the job shows already
	}
	resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return resp.StatusCode, fmt.Errorf("receiver answered with status %d", resp.StatusCode)
	}
	return resp.StatusCode, nil
}
