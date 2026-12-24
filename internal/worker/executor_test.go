package worker

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/francisco3ferraz/conductor/internal/job"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

const testURL = "http://receiver.test/hook"

// never is a delay past the 10s limit on a request.
const never = time.Hour

// newTestExecutor sends to a receiver that answers 200 after delay, without a
// network, which a synctest bubble's clock would not wait for.
func newTestExecutor(delay time.Duration, logger *zap.Logger) *Executor {
	e := NewExecutor(map[string][]byte{"receiver.test": []byte("key")}, logger)
	e.client.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		select {
		case <-time.After(delay):
			return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
		case <-r.Context().Done():
			return nil, r.Context().Err()
		}
	})
	return e
}

func TestExecutor_PostsTheSignedBody(t *testing.T) {
	const body = `{"n": 1,  "s": "é"}`
	key := []byte("0123456789abcdef01234567")
	var got *http.Request
	var gotBody []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r
		gotBody, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	exec := NewExecutor(map[string][]byte{srv.Listener.Addr().String(): key}, zap.NewNop())

	before := time.Now().Unix()
	result := exec.Execute(t.Context(), &job.Job{ID: "job-1", URL: srv.URL + "/hook?a=b", Body: []byte(body)})
	after := time.Now().Unix()

	assert.True(t, result.Success)
	assert.Equal(t, http.StatusNoContent, result.StatusCode)
	assert.Empty(t, result.Error)
	require.NotNil(t, got)
	assert.Equal(t, http.MethodPost, got.Method)
	assert.Equal(t, "/hook?a=b", got.RequestURI)
	assert.Equal(t, body, string(gotBody))
	assert.Equal(t, "application/json", got.Header.Get("Content-Type"))
	assert.Equal(t, "job-1", got.Header.Get("webhook-id"))
	sentAt, err := strconv.ParseInt(got.Header.Get("webhook-timestamp"), 10, 64)
	require.NoError(t, err)
	assert.True(t, before <= sentAt && sentAt <= after, "sent at %d, not in [%d, %d]", sentAt, before, after)
	assert.Equal(t, sign(key, "job-1", time.Unix(sentAt, 0), []byte(body)), got.Header.Get("webhook-signature"))
}

func TestExecutor_FailsOnAnyResponseButA2xx(t *testing.T) {
	requests := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		code, err := strconv.Atoi(r.URL.Query().Get("code"))
		if err != nil {
			t.Error(err)
		}
		w.Header().Set("Location", "/?code=200")
		w.WriteHeader(code)
	}))
	defer srv.Close()
	exec := NewExecutor(map[string][]byte{srv.Listener.Addr().String(): []byte("key")}, zap.NewNop())

	for _, tc := range []struct {
		code int
		err  string
	}{
		{200, ""},
		{299, ""},
		{302, "receiver answered with status 302"},
		{307, "receiver answered with status 307"},
		{404, "receiver answered with status 404"},
		{503, "receiver answered with status 503"},
	} {
		requests = 0
		result := exec.Execute(t.Context(), &job.Job{ID: "job-1", URL: srv.URL + "/?code=" + strconv.Itoa(tc.code), Body: []byte("{}")})

		assert.Equal(t, tc.err == "", result.Success, tc.code)
		assert.Equal(t, tc.code, result.StatusCode)
		assert.Equal(t, tc.err, result.Error)
		assert.Equal(t, 1, requests, "%d: one attempt is one request", tc.code)
	}
}

func TestExecutor_StopsWaitingAfter10s(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()

		result := newTestExecutor(never, zap.NewNop()).Execute(t.Context(), &job.Job{ID: "job-1", URL: testURL})

		assert.Equal(t, 10*time.Second, time.Since(start))
		assert.False(t, result.Success)
		assert.Equal(t, 0, result.StatusCode)
		assert.Equal(t, "context deadline exceeded", result.Error)
		assert.Equal(t, int64(10000), result.DurationMs)
	})
}

func TestExecutor_CancelStopsTheRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		ctx, cancel := context.WithCancel(t.Context())
		time.AfterFunc(500*time.Millisecond, cancel)

		result := newTestExecutor(never, zap.NewNop()).Execute(ctx, &job.Job{ID: "job-1", URL: testURL})

		assert.Equal(t, 500*time.Millisecond, time.Since(start))
		assert.False(t, result.Success)
		assert.Equal(t, "context canceled", result.Error)
	})
}

// The masters' webhook.receivers can differ from this worker's.
func TestExecutor_SendsNothingItCannotSign(t *testing.T) {
	exec := NewExecutor(nil, zap.NewNop())
	exec.client.Transport = roundTripFunc(func(*http.Request) (*http.Response, error) {
		t.Error("sent a request")
		return nil, http.ErrHandlerTimeout
	})

	result := exec.Execute(t.Context(), &job.Job{ID: "job-1", URL: testURL})

	assert.False(t, result.Success)
	assert.Equal(t, `host "receiver.test" is not in this worker's webhook.receivers`, result.Error)
}
