// Command receiver prints the webhooks it receives on localhost:8000, to try
// Conductor out with. It does not check their signatures.
package main

import (
	"io"
	"log"
	"net/http"
)

func main() {
	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			log.Printf("Failed to read the body: %v", err)
			return
		}
		log.Printf("%s %s %s %s", r.Method, r.URL, r.Header.Get("webhook-id"), body)
	})
	log.Fatal(http.ListenAndServe("localhost:8000", nil))
}
