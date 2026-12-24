// Command client submits, inspects, cancels and retries webhooks from the
// command line.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"text/tabwriter"
	"time"

	"github.com/francisco3ferraz/conductor/internal/client"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func main() {
	addr := flag.String("addr", "localhost:9000", "Master server address")
	action := flag.String("action", "submit", "Action: submit, status, list, cancel, list-dlq, retry-dlq")
	jobID := flag.String("job", "", "Job ID for status, cancel and retry-dlq")
	limit := flag.Int("limit", 10, "How many jobs list and list-dlq show at most, oldest first")
	url := flag.String("url", "", "Where submit sends the webhook; its host must be in the masters' webhook.receivers")
	body := flag.String("body", "", "JSON body of the webhook")
	priority := flag.Int("priority", 0, "Priority of the webhook; higher is sent first")

	caCert := flag.String("ca-cert", "", "Path to CA certificate")
	certFile := flag.String("cert", "", "Path to client certificate")
	keyFile := flag.String("key", "", "Path to client key")
	insecureSkipVerify := flag.Bool("insecure-skip-verify", false, "Skip TLS verification")

	token := flag.String("token", "", "JWT Bearer token (needs TLS, or -allow-plaintext-token)")
	allowPlaintextToken := flag.Bool("allow-plaintext-token", false, "Send the token without TLS: anyone on the network path can read it and act as you until it expires")

	flag.Parse()
	log.SetFlags(0)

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
		log.Fatal(err)
	}
	defer c.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	switch *action {
	case "status", "cancel", "retry-dlq":
		if *jobID == "" {
			log.Fatalf("-action %s needs -job", *action)
		}
	}

	switch *action {
	case "submit":
		id, err := c.SubmitJob(ctx, *url, []byte(*body), int32(*priority), 0)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("Job submitted: %s\n", id)

	case "status":
		job, err := c.GetJobStatus(ctx, *jobID)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("Job: %s\n", job.Id)
		fmt.Printf("URL: %s\n", job.Url)
		fmt.Printf("Status: %s\n", job.Status)
		fmt.Printf("Priority: %d\n", job.Priority)
		fmt.Printf("Created: %s\n", formatTime(job.CreatedAt))
		if job.DueAt != nil {
			fmt.Printf("Next attempt due: %s\n", formatTime(job.DueAt))
		}
		if job.AssignedTo != "" {
			fmt.Printf("Assigned to: %s\n", job.AssignedTo)
		}
		if job.Result != nil {
			fmt.Printf("Response status: %d\n", job.Result.StatusCode)
		}
		if job.ErrorMessage != "" {
			fmt.Printf("Error: %s\n", job.ErrorMessage)
		}

	case "list":
		jobs, total, err := c.ListJobs(ctx, int32(*limit))
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("Showing %d of %d jobs, oldest first\n", len(jobs), total)
		w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
		fmt.Fprintln(w, "ID\tSTATUS\tPRIORITY\tURL")
		for _, job := range jobs {
			fmt.Fprintf(w, "%s\t%s\t%d\t%s\n", job.Id, job.Status, job.Priority, job.Url)
		}
		w.Flush()

	case "cancel":
		if err := c.CancelJob(ctx, *jobID); err != nil {
			log.Fatal(err)
		}
		fmt.Printf("Job cancelled: %s\n", *jobID)

	case "list-dlq":
		jobs, total, err := c.ListDLQ(ctx, int32(*limit))
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("Showing %d of %d dead-lettered jobs, oldest first\n", len(jobs), total)
		w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
		fmt.Fprintln(w, "ID\tFAILED AT\tFAILED ATTEMPTS\tURL\tLAST ERROR")
		for _, job := range jobs {
			fmt.Fprintf(w, "%s\t%s\t%d\t%s\t%s\n", job.Id, formatTime(job.CompletedAt), job.FailedAttempts, job.Url, job.ErrorMessage)
		}
		w.Flush()

	case "retry-dlq":
		if err := c.RetryFromDLQ(ctx, *jobID); err != nil {
			log.Fatal(err)
		}
		fmt.Printf("Job due again: %s\n", *jobID)

	default:
		log.Fatalf("Unknown action: %s", *action)
	}
}

func formatTime(t *timestamppb.Timestamp) string {
	return t.AsTime().Format(time.RFC3339)
}
