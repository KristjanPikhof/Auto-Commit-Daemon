package ai

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http"
	"net/http/httptrace"
	"os"
	"sync/atomic"
)

// A macOS worker can receive errSecInternal from Security.framework even for
// a valid public chain. Recover only before net/http obtains a connection.
type providerTrustTransport struct {
	primary *http.Transport
	bundle  string
}

func (t providerTrustTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Scheme != "https" {
		return t.primary.RoundTrip(req)
	}
	var connected atomic.Bool
	trace := &httptrace.ClientTrace{GotConn: func(httptrace.GotConnInfo) { connected.Store(true) }}
	resp, err := t.primary.RoundTrip(req.WithContext(httptrace.WithClientTrace(req.Context(), trace)))
	var failure *tls.CertificateVerificationError
	if err == nil || connected.Load() || !errors.As(err, &failure) ||
		failure.Err.Error() != "x509: OSStatus -26276" || len(failure.UnverifiedCertificates) == 0 ||
		req.Context().Err() != nil || (req.Body != nil && req.GetBody == nil) {
		return resp, err
	}

	// Validate the exact peer and endpoint before extending trust for a
	// single handshake. An HTTPS proxy uses its ordinary trust settings.
	peer := failure.UnverifiedCertificates[0]
	data, readErr := os.ReadFile(t.bundle)
	roots := x509.NewCertPool()
	if readErr != nil || !roots.AppendCertsFromPEM(data) {
		return nil, err
	}
	intermediates := x509.NewCertPool()
	for _, intermediate := range failure.UnverifiedCertificates[1:] {
		intermediates.AddCert(intermediate)
	}
	chains, verifyErr := peer.Verify(x509.VerifyOptions{
		DNSName: req.URL.Hostname(), Roots: roots, Intermediates: intermediates,
	})
	if verifyErr != nil {
		return nil, verifyErr
	}

	transport := t.primary.Clone()
	if transport.TLSClientConfig == nil {
		transport.TLSClientConfig = &tls.Config{}
	}
	trusted, poolErr := x509.SystemCertPool()
	if poolErr != nil {
		return nil, err
	}
	// Recheck the chain during TLS. The extra system root may vouch only
	// for the same leaf that failed native verification.
	chain := chains[0]
	trusted.AddCertWithConstraint(chain[len(chain)-1], func(chain []*x509.Certificate) error {
		if len(chain) > 0 && peer.Equal(chain[0]) {
			return nil
		}
		return errors.New("provider certificate changed during TLS verification")
	})
	transport.TLSClientConfig.RootCAs = trusted
	transport.DisableKeepAlives = true
	defer transport.CloseIdleConnections()

	next := req.Clone(req.Context())
	if req.Body != nil {
		body, bodyErr := req.GetBody()
		if bodyErr != nil {
			return nil, bodyErr
		}
		next.Body = body
	}
	return transport.RoundTrip(next)
}
