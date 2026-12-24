package test

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

const (
	webhookBody = `{"event": "failover"}`
	signingKey  = "0123456789abcdef01234567"
)

// webhookSecret is the receiver's secret, as startWorker sets it.
var webhookSecret = "whsec_" + base64.StdEncoding.EncodeToString([]byte(signingKey))

// receiver checks each webhook it gets and records its ID, then answers 200, or
// holds the request if hold is set.
type receiver struct {
	*httptest.Server

	mu   sync.Mutex
	ids  []string
	hold chan *heldRequest
}

// heldRequest waits for an answer until its sender goes away.
type heldRequest struct {
	id     string
	answer chan int
}

func newReceiver(t *testing.T) *receiver {
	t.Helper()
	r := &receiver{}
	r.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, err := io.ReadAll(req.Body)
		if err != nil {
			return // the sender was killed
		}
		id := req.Header.Get("webhook-id")
		mac := hmac.New(sha256.New, []byte(signingKey))
		mac.Write([]byte(id + "." + req.Header.Get("webhook-timestamp") + "." + webhookBody))
		signature := "v1," + base64.StdEncoding.EncodeToString(mac.Sum(nil))
		if got := req.Header.Get("webhook-signature"); string(body) != webhookBody || got != signature {
			t.Errorf("webhook %s has body %q and signature %q, want %q and %q", id, body, got, webhookBody, signature)
		}

		r.mu.Lock()
		r.ids = append(r.ids, id)
		hold := r.hold
		r.mu.Unlock()
		if hold == nil {
			return
		}
		held := &heldRequest{id: id, answer: make(chan int, 1)}
		hold <- held
		select {
		case code := <-held.answer:
			w.WriteHeader(code)
		case <-req.Context().Done():
		}
	}))
	t.Cleanup(r.Close)
	return r
}

// holdRequests makes the receiver hold the requests it gets until
// answerRequests, and returns where they arrive.
func (r *receiver) holdRequests() <-chan *heldRequest {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.hold = make(chan *heldRequest, 10)
	return r.hold
}

// answerRequests leaves the requests already held alone.
func (r *receiver) answerRequests() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.hold = nil
}

// timesReceived returns how many times the webhook of a job arrived.
func (r *receiver) timesReceived(jobID string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, id := range r.ids {
		if id == jobID {
			n++
		}
	}
	return n
}

func waitForRequest(t *testing.T, held <-chan *heldRequest, jobID string, timeout time.Duration) *heldRequest {
	t.Helper()
	select {
	case req := <-held:
		if req.id != jobID {
			t.Fatalf("the receiver got webhook %s, want %s", req.id, jobID)
		}
		return req
	case <-time.After(timeout):
		t.Fatalf("the receiver did not get webhook %s after %v", jobID, timeout)
		return nil
	}
}
