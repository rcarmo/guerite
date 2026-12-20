package docker

import (
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDockerTLSVerifyAndClientCertificate(t *testing.T) {
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || len(r.TLS.PeerCertificates) != 1 {
			t.Error("no TLS client certificate")
			http.Error(w, "client certificate required", 403)
			return
		}
		fmt.Fprint(w, `{"ApiVersion":"1.45"}`)
	}))
	server.TLS = &tls.Config{ClientAuth: tls.RequireAnyClientCert}
	server.StartTLS()
	t.Cleanup(server.Close)
	dir := t.TempDir()
	t.Setenv("DOCKER_TLS_VERIFY", "1")
	t.Setenv("DOCKER_CERT_PATH", dir)
	endpoint := "tcp://" + strings.TrimPrefix(server.URL, "https://")
	if client, err := Connect(t.Context(), endpoint); err == nil {
		client.Close()
		t.Fatal("missing TLS certificates accepted")
	}
	cert := server.TLS.Certificates[0]
	key, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range []struct {
		name, kind string
		der        []byte
	}{
		{"ca.pem", "CERTIFICATE", cert.Certificate[0]},
		{"cert.pem", "CERTIFICATE", cert.Certificate[0]},
		{"key.pem", "PRIVATE KEY", key},
	} {
		if err := os.WriteFile(filepath.Join(dir, item.name), pem.EncodeToMemory(&pem.Block{Type: item.kind, Bytes: item.der}), 0600); err != nil {
			t.Fatal(err)
		}
	}
	client, err := Connect(t.Context(), endpoint)
	if err != nil {
		t.Fatal(err)
	}
	client.Close()
}
