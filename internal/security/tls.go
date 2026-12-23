package security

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
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc/credentials"
)

type TLSConfig struct {
	Enabled      bool
	CertFile     string
	KeyFile      string
	CAFile       string
	ServerName   string
	SkipVerify   bool
	AutoGenerate bool // Write a self-signed certificate if the files are missing
}

type CertManager struct {
	config *TLSConfig
	logger *zap.Logger
}

func NewCertManager(config *TLSConfig, logger *zap.Logger) *CertManager {
	return &CertManager{
		config: config,
		logger: logger,
	}
}

func (cm *CertManager) LoadOrGenerateServerTLS() (credentials.TransportCredentials, error) {
	if !cm.config.Enabled {
		return nil, nil
	}

	if cm.config.AutoGenerate && (!fileExists(cm.config.CertFile) || !fileExists(cm.config.KeyFile)) {
		cm.logger.Info("Auto-generating self-signed certificates for development")
		if err := cm.GenerateSelfSignedCert(); err != nil {
			return nil, fmt.Errorf("failed to generate certificates: %w", err)
		}
	}

	cert, err := tls.LoadX509KeyPair(cm.config.CertFile, cm.config.KeyFile)
	if err != nil {
		return nil, fmt.Errorf("failed to load server certificate: %w", err)
	}

	certPool := x509.NewCertPool()
	if cm.config.CAFile != "" {
		ca, err := os.ReadFile(cm.config.CAFile)
		if err != nil {
			return nil, fmt.Errorf("failed to read CA certificate: %w", err)
		}
		if !certPool.AppendCertsFromPEM(ca) {
			return nil, fmt.Errorf("failed to append CA certificate")
		}
	}

	tlsConfig := &tls.Config{
		Certificates: []tls.Certificate{cert},
		ClientCAs:    certPool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		MinVersion:   tls.VersionTLS13,
	}

	if cm.config.SkipVerify {
		cm.logger.Warn("TLS client verification disabled - NOT FOR PRODUCTION")
		tlsConfig.ClientAuth = tls.NoClientCert
	}

	return credentials.NewTLS(tlsConfig), nil
}

func (cm *CertManager) LoadOrGenerateClientTLS() (credentials.TransportCredentials, error) {
	if !cm.config.Enabled {
		return nil, nil
	}

	if cm.config.AutoGenerate && (!fileExists(cm.config.CertFile) || !fileExists(cm.config.KeyFile)) {
		cm.logger.Info("Auto-generating self-signed certificates for development")
		if err := cm.GenerateSelfSignedCert(); err != nil {
			return nil, fmt.Errorf("failed to generate certificates: %w", err)
		}
	}

	cert, err := tls.LoadX509KeyPair(cm.config.CertFile, cm.config.KeyFile)
	if err != nil {
		return nil, fmt.Errorf("failed to load client certificate: %w", err)
	}

	certPool := x509.NewCertPool()
	if cm.config.CAFile != "" {
		ca, err := os.ReadFile(cm.config.CAFile)
		if err != nil {
			return nil, fmt.Errorf("failed to read CA certificate: %w", err)
		}
		if !certPool.AppendCertsFromPEM(ca) {
			return nil, fmt.Errorf("failed to append CA certificate")
		}
	}

	tlsConfig := &tls.Config{
		Certificates: []tls.Certificate{cert},
		RootCAs:      certPool,
		ServerName:   cm.config.ServerName,
		MinVersion:   tls.VersionTLS13,
	}

	if cm.config.SkipVerify {
		cm.logger.Warn("TLS server verification disabled - NOT FOR PRODUCTION")
		tlsConfig.InsecureSkipVerify = true
	}

	return credentials.NewTLS(tlsConfig), nil
}

func (cm *CertManager) GenerateSelfSignedCert() error {
	certDir := filepath.Dir(cm.config.CertFile)
	if err := os.MkdirAll(certDir, 0755); err != nil {
		return fmt.Errorf("failed to create cert directory: %w", err)
	}

	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return fmt.Errorf("failed to generate private key: %w", err)
	}

	serialNumber, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return fmt.Errorf("failed to generate serial number: %w", err)
	}

	template := x509.Certificate{
		SerialNumber: serialNumber,
		Subject: pkix.Name{
			Organization: []string{"Conductor Development"},
			CommonName:   "localhost",
		},
		NotBefore:             time.Now(),
		NotAfter:              time.Now().Add(365 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageKeyEncipherment | x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
		DNSNames:              []string{"localhost", "conductor", "*.conductor.local"},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")},
	}

	certDER, err := x509.CreateCertificate(rand.Reader, &template, &template, &priv.PublicKey, priv)
	if err != nil {
		return fmt.Errorf("failed to create certificate: %w", err)
	}

	certOut, err := os.Create(cm.config.CertFile)
	if err != nil {
		return fmt.Errorf("failed to create cert file: %w", err)
	}
	defer certOut.Close()

	if err := pem.Encode(certOut, &pem.Block{Type: "CERTIFICATE", Bytes: certDER}); err != nil {
		return fmt.Errorf("failed to write certificate: %w", err)
	}

	cm.logger.Info("Generated certificate", zap.String("file", cm.config.CertFile))

	keyOut, err := os.OpenFile(cm.config.KeyFile, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0600)
	if err != nil {
		return fmt.Errorf("failed to create key file: %w", err)
	}
	defer keyOut.Close()

	privBytes, err := x509.MarshalECPrivateKey(priv)
	if err != nil {
		return fmt.Errorf("failed to marshal private key: %w", err)
	}

	if err := pem.Encode(keyOut, &pem.Block{Type: "EC PRIVATE KEY", Bytes: privBytes}); err != nil {
		return fmt.Errorf("failed to write private key: %w", err)
	}

	cm.logger.Info("Generated private key", zap.String("file", cm.config.KeyFile))

	// A self-signed certificate is its own CA.
	if cm.config.CAFile != "" {
		caOut, err := os.Create(cm.config.CAFile)
		if err != nil {
			return fmt.Errorf("failed to create CA file: %w", err)
		}
		defer caOut.Close()

		if err := pem.Encode(caOut, &pem.Block{Type: "CERTIFICATE", Bytes: certDER}); err != nil {
			return fmt.Errorf("failed to write CA certificate: %w", err)
		}

		cm.logger.Info("Generated CA certificate", zap.String("file", cm.config.CAFile))
	}

	return nil
}

func (cm *CertManager) LoadRaftTLSConfig() (*tls.Config, error) {
	if !cm.config.Enabled {
		return nil, nil
	}

	if cm.config.AutoGenerate && (!fileExists(cm.config.CertFile) || !fileExists(cm.config.KeyFile)) {
		if err := cm.GenerateSelfSignedCert(); err != nil {
			return nil, fmt.Errorf("failed to generate certificates: %w", err)
		}
	}

	cert, err := tls.LoadX509KeyPair(cm.config.CertFile, cm.config.KeyFile)
	if err != nil {
		return nil, fmt.Errorf("failed to load Raft certificate: %w", err)
	}

	certPool := x509.NewCertPool()
	if cm.config.CAFile != "" {
		ca, err := os.ReadFile(cm.config.CAFile)
		if err != nil {
			return nil, fmt.Errorf("failed to read CA certificate: %w", err)
		}
		if !certPool.AppendCertsFromPEM(ca) {
			return nil, fmt.Errorf("failed to append CA certificate")
		}
	}

	// No ServerName: tls.Dial checks each peer against the host it dials.
	tlsConfig := &tls.Config{
		Certificates: []tls.Certificate{cert},
		ClientCAs:    certPool,
		RootCAs:      certPool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		MinVersion:   tls.VersionTLS13,
	}

	if cm.config.SkipVerify {
		cm.logger.Warn("Raft TLS verification disabled - NOT FOR PRODUCTION")
		tlsConfig.ClientAuth = tls.NoClientCert
		tlsConfig.InsecureSkipVerify = true
	}

	return tlsConfig, nil
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}
