package test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/francisco3ferraz/conductor/internal/client"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

// TestClusterWithMutualTLS runs 3 masters and a worker with mTLS on every
// gRPC and Raft link. A job submitted to a follower is forwarded to the
// leader, replicated, pushed to the worker and reported back, all over mTLS;
// a caller without a certificate from the cluster CA is refused by masters,
// workers and the Raft port alike.
func TestClusterWithMutualTLS(t *testing.T) {
	if testing.Short() {
		t.Skip("starts a 3-master cluster")
	}

	certs := newTestCerts(t)
	bin := buildBinaries(t)
	receiver := newReceiver(t)
	runDir := newRunDir(t, receiver)

	masters := make([]*master, 3)
	for i := range masters {
		joinAddr := ""
		if i > 0 {
			joinAddr = masters[0].grpcAddr
		}
		masters[i] = startMaster(t, bin, runDir, i+1, joinAddr, certs)
		if i == 0 {
			waitForLeader(t, masters[:1], 15*time.Second)
		}
	}
	leader := waitForLeader(t, masters, 15*time.Second)
	waitForJoined(t, masters, 15*time.Second)

	workerPort := freePort(t)
	startWorker(t, bin, runDir, "worker-1", masters[0].grpcAddr+","+masters[1].grpcAddr+","+masters[2].grpcAddr, workerPort, certs)
	waitForWorkers(t, leader, 1, 15*time.Second)

	var follower *master
	for _, m := range masters {
		if m != leader {
			follower = m
			break
		}
	}
	h, err := health(follower)
	if err != nil {
		t.Fatal(err)
	}
	if h.LeaderId != leader.nodeID || h.LeaderAddress != leader.grpcAddr || h.IsLeader {
		t.Errorf("follower %s reports leader %q at %q (is_leader=%v), want %q at %q",
			follower.nodeID, h.LeaderId, h.LeaderAddress, h.IsLeader, leader.nodeID, leader.grpcAddr)
	}

	id := submit(t, follower, receiver)
	if got := waitForTerminal(t, leader, id, 45*time.Second); got.Status != "completed" {
		t.Errorf("job %s ended %q, want \"completed\"", id, got.Status)
	}

	if _, err := healthWith(leader, insecure.NewCredentials()); err == nil {
		t.Error("master answered a plaintext call")
	}
	for name, addr := range map[string]string{
		"worker":             fmt.Sprintf("localhost:%d", workerPort),
		"leader's Raft port": leader.raftAddr,
	} {
		if err := dialWithoutCert(certs, addr); err == nil || err.Error() != "remote error: tls: certificate required" {
			t.Errorf("%s accepted a caller without a client certificate: got %v, want remote error: tls: certificate required", name, err)
		}
	}
}

// dialWithoutCert opens a TLS connection to addr that trusts the cluster CA
// but presents no certificate, and returns how the server answered. It works
// at the TLS layer because through gRPC the same refusal surfaces as
// Unavailable or DeadlineExceeded depending on reconnect timing. In TLS 1.3
// the server's refusal arrives on the first read.
func dialWithoutCert(certs *testCerts, addr string) error {
	conn, err := tls.Dial("tcp", addr, certs.tlsConfig(false))
	if err != nil {
		return err
	}
	defer conn.Close()
	_, err = conn.Read(make([]byte, 1))
	return err
}

// testCerts is a CA and one node certificate it signed, valid for localhost
// as both server and client. Every node in a test cluster uses it.
type testCerts struct {
	ca, cert, key string // file paths
}

func newTestCerts(t *testing.T) *testCerts {
	t.Helper()
	dir := t.TempDir()
	c := &testCerts{
		ca:   filepath.Join(dir, "ca.crt"),
		cert: filepath.Join(dir, "node.crt"),
		key:  filepath.Join(dir, "node.key"),
	}

	caKey := newKey(t)
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "conductor test CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	ca, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}

	nodeKey := newKey(t)
	nodeDER, err := x509.CreateCertificate(rand.Reader, &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "conductor test node"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
	}, ca, &nodeKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(nodeKey)
	if err != nil {
		t.Fatal(err)
	}

	writePEM(t, c.ca, "CERTIFICATE", caDER)
	writePEM(t, c.cert, "CERTIFICATE", nodeDER)
	writePEM(t, c.key, "EC PRIVATE KEY", keyDER)
	return c
}

func newKey(t *testing.T) *ecdsa.PrivateKey {
	t.Helper()
	k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func writePEM(t *testing.T, path, blockType string, der []byte) {
	t.Helper()
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: blockType, Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
}

// env turns TLS on for a master or worker process; nil leaves it off.
func (c *testCerts) env() []string {
	if c == nil {
		return nil
	}
	return []string{
		"SECURITY_TLS_ENABLED=true",
		"SECURITY_TLS_AUTO_GENERATE=false",
		"SECURITY_TLS_SKIP_VERIFY=false",
		"SECURITY_TLS_SERVER_NAME=localhost",
		"SECURITY_TLS_CA_FILE=" + c.ca,
		"SECURITY_TLS_CERT_FILE=" + c.cert,
		"SECURITY_TLS_KEY_FILE=" + c.key,
		"SECURITY_RAFT_TLS_ENABLED=true",
		"SECURITY_RAFT_TLS_AUTO_GENERATE=false",
		"SECURITY_RAFT_TLS_SKIP_VERIFY=false",
		"SECURITY_RAFT_TLS_CA_FILE=" + c.ca,
		"SECURITY_RAFT_TLS_CERT_FILE=" + c.cert,
		"SECURITY_RAFT_TLS_KEY_FILE=" + c.key,
	}
}

// clientCreds trusts the test CA, presenting the node certificate only if
// withCert is set.
func (c *testCerts) clientCreds(withCert bool) credentials.TransportCredentials {
	return credentials.NewTLS(c.tlsConfig(withCert))
}

func (c *testCerts) tlsConfig(withCert bool) *tls.Config {
	pem, err := os.ReadFile(c.ca)
	if err != nil {
		panic(err)
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(pem)
	cfg := &tls.Config{RootCAs: pool, ServerName: "localhost", MinVersion: tls.VersionTLS13}
	if withCert {
		pair, err := tls.LoadX509KeyPair(c.cert, c.key)
		if err != nil {
			panic(err)
		}
		cfg.Certificates = []tls.Certificate{pair}
	}
	return cfg
}

// clientOptions makes a client dial a master with mTLS; nil dials plaintext.
func (c *testCerts) clientOptions() []client.Option {
	if c == nil {
		return nil
	}
	return []client.Option{client.WithTLS(c.ca, c.cert, c.key, false)}
}
