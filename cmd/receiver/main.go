// Command receiver answers webhooks on localhost:8000, to try Conductor out
// with. It checks each signature against WEBHOOK_SECRET and prints one line per
// request: how it ended, the webhook's ID, the path and the body.
//
// The path decides how a webhook fails:
//
//	/fail  the first two requests get a 503
//	/drop  the first request gets no answer
//	/slow  every request is answered after 2 seconds
//
// Any other path gets a 200 at once.
package main

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

type receiver struct {
	key []byte

	mu       sync.Mutex
	requests map[string]int // by webhook ID
}

func main() {
	encoded, ok := strings.CutPrefix(os.Getenv("WEBHOOK_SECRET"), "whsec_")
	key, err := base64.StdEncoding.DecodeString(encoded)
	if !ok || err != nil {
		log.Fatal("WEBHOOK_SECRET must be whsec_ followed by base64")
	}

	r := &receiver{key: key, requests: make(map[string]int)}
	http.HandleFunc("GET /ready", func(http.ResponseWriter, *http.Request) {})
	http.HandleFunc("POST /", r.receive)
	log.SetFlags(log.LstdFlags | log.Lmicroseconds) // scripts/load-test.sh reads the times
	log.Fatal(http.ListenAndServe("localhost:8000", nil))
}

func (r *receiver) receive(w http.ResponseWriter, req *http.Request) {
	id := req.Header.Get("webhook-id")
	body, err := io.ReadAll(req.Body)
	if err != nil {
		log.Printf("cut-off %s %s", id, req.URL.Path)
		return
	}
	answer := func(status int) {
		w.WriteHeader(status)
		log.Printf("%d %s %s %s", status, id, req.URL.Path, body)
	}

	if !r.signed(req.Header, body) {
		answer(http.StatusUnauthorized)
		return
	}

	r.mu.Lock()
	r.requests[id]++
	n := r.requests[id]
	r.mu.Unlock()

	switch {
	case req.URL.Path == "/fail" && n <= 2:
		answer(http.StatusServiceUnavailable)
		return
	case req.URL.Path == "/drop" && n == 1:
		log.Printf("dropped %s %s %s", id, req.URL.Path, body)
		panic(http.ErrAbortHandler) // closes the connection without an answer
	case req.URL.Path == "/slow":
		select {
		case <-time.After(2 * time.Second):
		case <-req.Context().Done(): // the sender died
			log.Printf("cut-off %s %s %s", id, req.URL.Path, body)
			return
		}
	}
	answer(http.StatusOK)
}

// signed reports whether the request has the signature Standard Webhooks
// specifies for it.
func (r *receiver) signed(h http.Header, body []byte) bool {
	mac := hmac.New(sha256.New, r.key)
	fmt.Fprintf(mac, "%s.%s.%s", h.Get("webhook-id"), h.Get("webhook-timestamp"), body)
	want := "v1," + base64.StdEncoding.EncodeToString(mac.Sum(nil))
	return hmac.Equal([]byte(h.Get("webhook-signature")), []byte(want))
}
