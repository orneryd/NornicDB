package security

import (
	"crypto/mldsa"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
)

// TLSPolicy selects optional constraints on top of the standard TLS verifier.
// The zero value leaves the caller's TLS configuration intact.
type TLSPolicy struct {
	DenyRSA        bool
	KeyExchange    string
	Authentication string
}

// Validate rejects unsupported policy values before a listener starts.
func (p TLSPolicy) Validate() error {
	switch p.KeyExchange {
	case "", "default", "hybrid_required":
	default:
		return fmt.Errorf("invalid TLS key exchange policy %q", p.KeyExchange)
	}
	switch p.Authentication {
	case "", "default", "ml_dsa_required":
	default:
		return fmt.Errorf("invalid TLS authentication policy %q", p.Authentication)
	}
	return nil
}

// Active reports whether the policy adds any handshake constraints.
func (p TLSPolicy) Active() bool {
	return p.DenyRSA || p.KeyExchange == "hybrid_required" || p.Authentication == "ml_dsa_required"
}

// Apply configures an owned TLS config before it is used by any handshake.
// Certificate checks also apply to certificates returned by rotation callbacks.
func (p TLSPolicy) Apply(cfg *tls.Config) error {
	return p.apply(cfg, false)
}

// ApplyToRotatingServer validates the current certificate before startup and
// keeps the same checks on each handshake. Use it for a single configured
// identity, such as Bolt's file rotator, whose getter needs no client input.
// Use Apply for SNI-based certificate selection.
func (p TLSPolicy) ApplyToRotatingServer(cfg *tls.Config) error {
	return p.apply(cfg, true)
}

func (p TLSPolicy) apply(cfg *tls.Config, checkCurrent bool) error {
	if err := p.Validate(); err != nil {
		return err
	}
	if !p.Active() {
		return nil
	}
	if cfg == nil {
		return errors.New("TLS policy requires TLS configuration")
	}
	if cfg.GetConfigForClient != nil {
		return errors.New("TLS policy requires a single handshake configuration")
	}
	if p.KeyExchange == "hybrid_required" || p.Authentication == "ml_dsa_required" {
		if cfg.MaxVersion != 0 && cfg.MaxVersion < tls.VersionTLS13 {
			return errors.New("TLS policy requires TLS 1.3")
		}
		cfg.MinVersion = tls.VersionTLS13
	}
	if p.KeyExchange == "hybrid_required" {
		cfg.CurvePreferences = []tls.CurveID{tls.X25519MLKEM768, tls.SecP256r1MLKEM768, tls.SecP384r1MLKEM1024}
	}
	// Every strict connection must authenticate with the current policy.
	cfg.SessionTicketsDisabled = true
	if !p.DenyRSA && p.Authentication != "ml_dsa_required" {
		return nil
	}
	if cfg.InsecureSkipVerify {
		return errors.New("TLS certificate policy requires peer verification")
	}
	for i := range cfg.Certificates {
		if err := p.checkLocal(&cfg.Certificates[i]); err != nil {
			return err
		}
	}
	if get := cfg.GetCertificate; get != nil {
		cfg.GetCertificate = func(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
			cert, err := get(hello)
			if err != nil {
				return nil, err
			}
			return cert, p.checkLocal(cert)
		}
		if checkCurrent {
			if _, err := cfg.GetCertificate(&tls.ClientHelloInfo{}); err != nil {
				return err
			}
		}
	}
	if get := cfg.GetClientCertificate; get != nil {
		cfg.GetClientCertificate = func(request *tls.CertificateRequestInfo) (*tls.Certificate, error) {
			cert, err := get(request)
			if err != nil || cert == nil || len(cert.Certificate) == 0 {
				return cert, err
			}
			return cert, p.checkLocal(cert)
		}
	}
	verify := cfg.VerifyConnection
	cfg.VerifyConnection = func(state tls.ConnectionState) error {
		if len(state.PeerCertificates) > 0 {
			if err := p.checkChain(state.PeerCertificates); err != nil {
				return err
			}
			for _, chain := range state.VerifiedChains {
				if err := p.checkChain(chain); err == nil {
					if verify != nil {
						return verify(state)
					}
					return nil
				}
			}
			return errors.New("TLS peer has no verified certificate chain allowed by policy")
		}
		// Listeners without client certificates still authenticate the server.
		if verify != nil {
			return verify(state)
		}
		return nil
	}
	return nil
}

func (p TLSPolicy) checkLocal(cert *tls.Certificate) error {
	if cert == nil || len(cert.Certificate) == 0 {
		return errors.New("TLS policy requires a certificate")
	}
	chain := make([]*x509.Certificate, len(cert.Certificate))
	for i, der := range cert.Certificate {
		if i == 0 && cert.Leaf != nil {
			chain[i] = cert.Leaf
			continue
		}
		parsed, err := x509.ParseCertificate(der)
		if err != nil {
			return fmt.Errorf("TLS policy cannot parse local certificate: %w", err)
		}
		chain[i] = parsed
	}
	return p.checkChain(chain)
}

func (p TLSPolicy) checkChain(chain []*x509.Certificate) error {
	if p.Authentication == "ml_dsa_required" {
		if _, ok := chain[0].PublicKey.(*mldsa.PublicKey); !ok {
			return errors.New("TLS policy requires an ML-DSA leaf certificate")
		}
	}
	if p.DenyRSA {
		for _, cert := range chain {
			if cert.PublicKeyAlgorithm == x509.RSA {
				return errors.New("TLS policy denies RSA certificate keys")
			}
			switch cert.SignatureAlgorithm {
			case x509.MD2WithRSA, x509.MD5WithRSA, x509.SHA1WithRSA, x509.SHA256WithRSA,
				x509.SHA384WithRSA, x509.SHA512WithRSA, x509.SHA256WithRSAPSS, x509.SHA384WithRSAPSS,
				x509.SHA512WithRSAPSS:
				return errors.New("TLS policy denies RSA certificate signatures")
			}
		}
	}
	return nil
}
