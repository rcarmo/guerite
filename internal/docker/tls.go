package docker

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
)

func configureEngineTLS(transport *http.Transport, endpoint *url.URL) error {
	verify := os.Getenv("DOCKER_TLS_VERIFY")
	if verify != "" && verify != "0" {
		endpoint.Scheme = "https"
	}
	if endpoint.Scheme != "https" {
		return nil
	}
	config := &tls.Config{MinVersion: tls.VersionTLS12}
	dir := os.Getenv("DOCKER_CERT_PATH")
	if dir == "" && verify != "" && verify != "0" {
		home, err := os.UserHomeDir()
		if err != nil {
			return errors.New("cannot locate Docker TLS certificate directory")
		}
		dir = filepath.Join(home, ".docker")
	}
	if dir != "" {
		ca, err := os.ReadFile(filepath.Join(dir, "ca.pem"))
		if err != nil {
			return errors.New("cannot read Docker TLS CA certificate")
		}
		config.RootCAs = x509.NewCertPool()
		if !config.RootCAs.AppendCertsFromPEM(ca) {
			return errors.New("invalid Docker TLS CA certificate")
		}
		cert, err := tls.LoadX509KeyPair(filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem"))
		if err != nil {
			return errors.New("cannot load Docker TLS client certificate and key")
		}
		config.Certificates = []tls.Certificate{cert}
	}
	transport.TLSClientConfig = config
	return nil
}
