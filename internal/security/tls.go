package security

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"

	"github.com/francisco3ferraz/conductor/internal/config"
	"google.golang.org/grpc/credentials"
)

type CertManager struct {
	config config.TLSConfig
}

func NewCertManager(cfg config.TLSConfig) *CertManager {
	return &CertManager{config: cfg}
}

func (cm *CertManager) load() (tls.Certificate, *x509.CertPool, error) {
	cert, err := tls.LoadX509KeyPair(cm.config.CertFile, cm.config.KeyFile)
	if err != nil {
		return tls.Certificate{}, nil, fmt.Errorf("failed to load certificate: %w", err)
	}

	ca, err := os.ReadFile(cm.config.CAFile)
	if err != nil {
		return tls.Certificate{}, nil, fmt.Errorf("failed to read CA certificate: %w", err)
	}
	certPool := x509.NewCertPool()
	if !certPool.AppendCertsFromPEM(ca) {
		return tls.Certificate{}, nil, fmt.Errorf("failed to append CA certificate")
	}
	return cert, certPool, nil
}

func (cm *CertManager) LoadServerTLS() (credentials.TransportCredentials, error) {
	cert, certPool, err := cm.load()
	if err != nil {
		return nil, err
	}
	return credentials.NewTLS(&tls.Config{
		Certificates: []tls.Certificate{cert},
		ClientCAs:    certPool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		MinVersion:   tls.VersionTLS13,
	}), nil
}

func (cm *CertManager) LoadClientTLS() (credentials.TransportCredentials, error) {
	cert, certPool, err := cm.load()
	if err != nil {
		return nil, err
	}
	return credentials.NewTLS(&tls.Config{
		Certificates: []tls.Certificate{cert},
		RootCAs:      certPool,
		ServerName:   cm.config.ServerName,
		MinVersion:   tls.VersionTLS13,
	}), nil
}

func (cm *CertManager) LoadRaftTLSConfig() (*tls.Config, error) {
	cert, certPool, err := cm.load()
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		Certificates: []tls.Certificate{cert},
		ClientCAs:    certPool,
		RootCAs:      certPool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		MinVersion:   tls.VersionTLS13,
	}, nil
}
