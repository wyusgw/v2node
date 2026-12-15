package node

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/tls"
	"os"
	"path/filepath"
	"testing"

	panel "github.com/wyusgw/v2node/api/panel"
)

func TestGenerateSelfSslCertificateIsECDSA(t *testing.T) {
	dir := t.TempDir()
	certPath := filepath.Join(dir, "node.cer")
	keyPath := filepath.Join(dir, "node.key")
	if err := generateSelfSslCertificate("example.com", certPath, keyPath); err != nil {
		t.Fatal(err)
	}
	pair, err := tls.LoadX509KeyPair(certPath, keyPath)
	if err != nil {
		t.Fatal(err)
	}
	key, ok := pair.PrivateKey.(*ecdsa.PrivateKey)
	if !ok || key.Curve != elliptic.P256() {
		t.Fatalf("want an ECDSA P-256 key, got %T", pair.PrivateKey)
	}
	if !certUsable(certPath, keyPath, "example.com", false) {
		t.Fatal("generated certificate is not usable")
	}
}

func TestRemoteCertificateReplacement(t *testing.T) {
	dir := t.TempDir()
	certPath, keyPath := filepath.Join(dir, "node.crt"), filepath.Join(dir, "node.key")
	generate := func() (string, string) {
		t.Helper()
		if err := generateSelfSslCertificate("example.com", certPath, keyPath); err != nil {
			t.Fatal(err)
		}
		cert, err := os.ReadFile(certPath)
		if err != nil {
			t.Fatal(err)
		}
		key, err := os.ReadFile(keyPath)
		if err != nil {
			t.Fatal(err)
		}
		return string(cert), string(key)
	}
	cert, key := generate()
	_, otherKey := generate()
	info := &panel.CertInfo{CertMode: "remote", CertFile: certPath, KeyFile: keyPath, TlsCert: cert, TlsKey: key}
	c := &Controller{info: &panel.NodeInfo{Common: &panel.CommonNode{CertInfo: info}}}
	if err := c.requestCert(); err != nil {
		t.Fatal(err)
	}
	info.TlsKey = otherKey
	if err := c.requestCert(); err == nil {
		t.Fatal("mismatched certificate accepted")
	}
	for path, want := range map[string]string{certPath: cert, keyPath: key} {
		if data, err := os.ReadFile(path); err != nil || string(data) != want {
			t.Fatalf("bad remote certificate replacement: %s", path)
		}
	}
}
