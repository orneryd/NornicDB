package security

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"math/big"
	"net"
	"testing"
	"time"
)

func policyTestCertificate(t *testing.T, key crypto.Signer, parent *x509.Certificate, signer crypto.Signer) (tls.Certificate, *x509.Certificate) {
	t.Helper()
	now := time.Now()
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), DNSNames: []string{"localhost"}, IsCA: parent == nil,
		BasicConstraintsValid: true, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		KeyUsage:    x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	if parent == nil {
		parent, signer = template, key
	}
	der, err := x509.CreateCertificate(rand.Reader, template, parent, key.Public(), signer)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}, leaf
}

func policyTestHandshake(t *testing.T, serverConfig, clientConfig *tls.Config) (tls.ConnectionState, error) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	serverErr := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err == nil {
			defer conn.Close()
			_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
			err = tls.Server(conn, serverConfig).Handshake()
		}
		serverErr <- err
	}()
	peer, err := net.DialTimeout("tcp", listener.Addr().String(), 5*time.Second)
	if err != nil {
		_ = listener.Close()
		<-serverErr
		t.Fatal(err)
	}
	_ = peer.SetDeadline(time.Now().Add(5 * time.Second))
	client := tls.Client(peer, clientConfig)
	err = client.Handshake()
	state := client.ConnectionState()
	_ = peer.Close()
	if serr := <-serverErr; err == nil {
		err = serr
	}
	return state, err
}

func TestTLSPolicyHandshakes(t *testing.T) {
	ec, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	rk, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	pq, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		t.Fatal(err)
	}
	ecCert, ecRoot := policyTestCertificate(t, ec, nil, nil)
	rsaCert, rsaRoot := policyTestCertificate(t, rk, nil, nil)
	rsaSignedEC, _ := policyTestCertificate(t, ec, rsaRoot, rk)
	pqCert, pqRoot := policyTestCertificate(t, pq, nil, nil)
	roots := x509.NewCertPool()
	for _, cert := range []*x509.Certificate{ecRoot, rsaRoot, pqRoot} {
		roots.AddCert(cert)
	}

	for _, tc := range []struct {
		name      string
		policy    TLSPolicy
		cert      tls.Certificate
		rotated   bool
		server    bool
		classical bool
		wantError bool
		wantGroup tls.CurveID
	}{
		{name: "default keeps RSA", cert: rsaCert, server: true, classical: true},
		{name: "hybrid rejects classical peers", cert: ecCert, server: true, policy: TLSPolicy{KeyExchange: "hybrid_required"}, classical: true, wantError: true},
		{name: "hybrid and non-RSA", cert: ecCert, server: true, policy: TLSPolicy{KeyExchange: "hybrid_required", DenyRSA: true}, wantGroup: tls.X25519MLKEM768},
		{name: "rotated RSA rejected", cert: rsaCert, server: true, rotated: true, policy: TLSPolicy{DenyRSA: true}, wantError: true},
		{name: "RSA signed peer rejected", cert: rsaSignedEC, policy: TLSPolicy{DenyRSA: true}, wantError: true},
		{name: "managed ML-DSA", cert: pqCert, server: true, policy: TLSPolicy{KeyExchange: "hybrid_required", Authentication: "ml_dsa_required"}, wantGroup: tls.X25519MLKEM768},
		{name: "classical auth rejected by ML-DSA client", cert: ecCert, policy: TLSPolicy{Authentication: "ml_dsa_required"}, wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := &tls.Config{Certificates: []tls.Certificate{tc.cert}}
			if tc.rotated {
				server.Certificates = nil
				server.GetCertificate = func(*tls.ClientHelloInfo) (*tls.Certificate, error) { return &tc.cert, nil }
			}
			client := &tls.Config{ServerName: "localhost", RootCAs: roots, CurvePreferences: []tls.CurveID{tls.X25519MLKEM768}}
			if tc.classical {
				client.CurvePreferences = []tls.CurveID{tls.X25519}
			}
			target := client
			if tc.server {
				target = server
			}
			if err := tc.policy.Apply(target); err != nil {
				t.Fatal(err)
			}
			got, err := policyTestHandshake(t, server, client)
			if (err != nil) != tc.wantError {
				t.Fatalf("handshake error = %v, want error %v", err, tc.wantError)
			}
			if tc.wantGroup != 0 && got.CurveID != tc.wantGroup {
				t.Errorf("negotiated group = %v, want %v", got.CurveID, tc.wantGroup)
			}
		})
	}
}

func TestRotatingServerChecksCurrentAndReplacementCertificates(t *testing.T) {
	ec, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	valid, root := policyTestCertificate(t, ec, nil, nil)
	rk, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	invalid, _ := policyTestCertificate(t, rk, nil, nil)
	current := &invalid
	get := func(_ *tls.ClientHelloInfo) (*tls.Certificate, error) { return current, nil }
	policy := TLSPolicy{DenyRSA: true}
	if err := policy.ApplyToRotatingServer(&tls.Config{GetCertificate: get}); err == nil {
		t.Fatal("started with a prohibited local certificate")
	}
	current = &valid
	cfg := &tls.Config{GetCertificate: get}
	if err := policy.ApplyToRotatingServer(cfg); err != nil {
		t.Fatal(err)
	}
	if len(cfg.Certificates) != 0 {
		t.Fatal("a static certificate would bypass rotation without SNI")
	}
	roots := x509.NewCertPool()
	roots.AddCert(root)
	client := &tls.Config{ServerName: "localhost", RootCAs: roots}
	if _, err := policyTestHandshake(t, cfg, client); err != nil {
		t.Fatal(err)
	}
	current = &invalid
	if _, err := cfg.GetCertificate(&tls.ClientHelloInfo{}); err == nil {
		t.Fatal("policy ignored the replacement certificate")
	}
	current = &valid
	if _, err := policyTestHandshake(t, cfg, client); err != nil {
		t.Fatal(err)
	}
}
