package ai

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/pem"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
)

func TestDefaultProviderTrustUsesMacOSBundle(t *testing.T) {
	client, err := openAIHTTPClient(DefaultOpenAITimeout, "")
	if err != nil {
		t.Fatal(err)
	}
	transport, ok := client.Transport.(providerTrustTransport)
	if ok != (runtime.GOOS == "darwin") || (ok && transport.bundle != "/etc/ssl/cert.pem") {
		t.Fatalf("unexpected default provider transport on %s: %T", runtime.GOOS, client.Transport)
	}
}

func TestProviderTrustFailureBeforePost(t *testing.T) {
	var posts atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		posts.Add(1)
		body, err := io.ReadAll(r.Body)
		if err != nil || string(body) != "plan" || r.Header.Get("Authorization") != "Bearer test" {
			t.Errorf("provider received the wrong request")
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()
	cert := server.Certificate()
	caFile := filepath.Join(t.TempDir(), "system.pem")
	if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Raw}), 0600); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, reason, bundle string
		wrongHost            bool
		success              bool
	}{
		{"internal trust failure", "x509: OSStatus -26276", caFile, false, true},
		{"wrong endpoint hostname", "x509: OSStatus -26276", caFile, true, false},
		{"explicit rejection", "x509: certificate signed by unknown authority", caFile, false, false},
		{"missing system bundle", "x509: OSStatus -26276", caFile + ".missing", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			primary := server.Client().Transport.(*http.Transport).Clone()
			defer primary.CloseIdleConnections()
			var handshakes atomic.Int32
			primary.TLSClientConfig.VerifyConnection = func(state tls.ConnectionState) error {
				if handshakes.Add(1) > 1 {
					return nil
				}
				return &tls.CertificateVerificationError{UnverifiedCertificates: state.PeerCertificates, Err: errors.New(tc.reason)}
			}
			client := http.Client{Transport: providerTrustTransport{primary: primary, bundle: tc.bundle}}
			req, err := http.NewRequest(http.MethodPost, server.URL, bytes.NewBufferString("plan"))
			if err != nil {
				t.Fatal(err)
			}
			if tc.wrongHost {
				primary.TLSClientConfig.ServerName = req.URL.Hostname()
				addr := req.URL.Host
				req.URL.Host = "wrong-host.invalid"
				primary.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
					return (&net.Dialer{}).DialContext(ctx, network, addr)
				}
			}
			req.Header.Set("Authorization", "Bearer test")
			before := posts.Load()
			resp, err := client.Do(req)
			if resp != nil {
				resp.Body.Close()
			}
			wantPosts := int32(0)
			if tc.success {
				wantPosts = 1
			}
			if (err == nil) != tc.success || posts.Load()-before != wantPosts {
				t.Fatalf("posts=%d, error=%v", posts.Load()-before, err)
			}
		})
	}
}
