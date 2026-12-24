// Command client submits, inspects and cancels jobs from the command line.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"time"

	"github.com/francisco3ferraz/conductor/internal/client"
)

// maxPayloadSize is gRPC's default limit on a received message.
const maxPayloadSize = 4 * 1024 * 1024

func main() {
	addr := flag.String("addr", "localhost:9000", "Master server address")
	action := flag.String("action", "submit", "Action: submit, status, list, cancel")
	jobID := flag.String("job", "", "Job ID for status/cancel")
	jobType := flag.String("type", "image_processing", "Job type")
	payload := flag.String("payload", "test data", "Job payload")
	timeoutSeconds := flag.Int64("timeout", 0, "Job timeout in seconds (0 = no timeout)")

	caCert := flag.String("ca-cert", "", "Path to CA certificate")
	certFile := flag.String("cert", "", "Path to client certificate")
	keyFile := flag.String("key", "", "Path to client key")
	insecureSkipVerify := flag.Bool("insecure-skip-verify", false, "Skip TLS verification")

	token := flag.String("token", "", "JWT Bearer token (needs TLS, or -allow-plaintext-token)")
	allowPlaintextToken := flag.Bool("allow-plaintext-token", false, "Send the token without TLS: anyone on the network path can read it and act as you until it expires")

	flag.Parse()

	var opts []client.Option
	if *caCert != "" || *certFile != "" || *keyFile != "" || *insecureSkipVerify {
		opts = append(opts, client.WithTLS(*caCert, *certFile, *keyFile, *insecureSkipVerify))
	}
	if *token != "" {
		opts = append(opts, client.WithToken(*token))
	}
	if *allowPlaintextToken {
		opts = append(opts, client.AllowPlaintextToken())
	}

	c, err := client.New(*addr, opts...)
	if errors.Is(err, client.ErrPlaintextToken) {
		log.Fatal("Refusing to send the token over a plaintext connection: set -ca-cert to use TLS, or -allow-plaintext-token to accept the risk")
	}
	if err != nil {
		log.Fatalf("Failed to connect: %v", err)
	}
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	switch *action {
	case "submit":
		payloadBytes := []byte(*payload)
		if len(payloadBytes) > maxPayloadSize {
			log.Fatalf("Payload exceeds maximum size of %d bytes (4MB). Got %d bytes", maxPayloadSize, len(payloadBytes))
		}

		var jobID string
		var err error

		if *timeoutSeconds > 0 {
			jobID, err = c.SubmitJobWithTimeout(ctx, *jobType, payloadBytes, 5, 3, *timeoutSeconds)
		} else {
			jobID, err = c.SubmitJob(ctx, *jobType, payloadBytes, 5, 3)
		}

		if err != nil {
			log.Fatalf("SubmitJob failed: %v", err)
		}
		fmt.Printf("Job submitted: %s\n", jobID)
		fmt.Printf("Status: success\n")
		fmt.Printf("Message: Job submitted successfully\n")
		fmt.Printf("Job ID: %s\n", jobID)
		if *timeoutSeconds > 0 {
			fmt.Printf("Timeout: %d seconds\n", *timeoutSeconds)
		}

	case "status":
		if *jobID == "" {
			log.Fatal("Job ID required for status")
		}
		job, err := c.GetJobStatus(ctx, *jobID)
		if err != nil {
			log.Fatalf("GetJobStatus failed: %v", err)
		}
		fmt.Printf("Job: %s\n", job.Id)
		fmt.Printf("Type: %s\n", job.Type)
		fmt.Printf("Status: %s\n", job.Status)
		fmt.Printf("Priority: %d\n", job.Priority)
		fmt.Printf("Created: %v\n", job.CreatedAt.AsTime())
		if job.AssignedTo != "" {
			fmt.Printf("Assigned to: %s\n", job.AssignedTo)
		}
		if job.ErrorMessage != "" {
			fmt.Printf("Error: %s\n", job.ErrorMessage)
		}

	case "list":
		jobs, total, err := c.ListJobs(ctx, 10, 0)
		if err != nil {
			log.Fatalf("ListJobs failed: %v", err)
		}
		fmt.Printf("Total jobs: %d\n", total)
		for i, job := range jobs {
			fmt.Printf("%d. ID=%s Type=%s Status=%s Priority=%d\n",
				i+1, job.Id, job.Type, job.Status, job.Priority)
		}

	case "cancel":
		if *jobID == "" {
			log.Fatal("Job ID required for cancel")
		}
		err := c.CancelJob(ctx, *jobID)
		if err != nil {
			log.Fatalf("CancelJob failed: %v", err)
		}
		fmt.Printf("Success: true\n")
		fmt.Printf("Message: Job cancelled successfully\n")

	default:
		log.Fatalf("Unknown action: %s", *action)
	}
}
