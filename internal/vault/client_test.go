package vault

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pika-chew/DangUBI_Sync/internal/config"
)

const (
	testJWT   = "sa-jwt-should-not-leak"
	testToken = "hvs.token-should-not-leak"
)

// fakeVault는 Kubernetes 로그인과 Transit HMAC만 흉내 낸다.
type fakeVault struct {
	key           []byte
	keyVersion    int
	leaseSeconds  int
	logins        atomic.Int32
	hmacCalls     atomic.Int32
	revokeNext    atomic.Bool // 다음 HMAC 요청을 403으로 거부한다
	loginStatus   int         // 0이 아니면 로그인을 이 상태로 거부한다
	mu            sync.Mutex
	issuedTokens  map[string]bool
	lastLoginJWT  string
	lastHMACInput string
}

func newFakeVault(t *testing.T) *fakeVault {
	return &fakeVault{key: []byte("transit-key"), keyVersion: 1, leaseSeconds: 3600, issuedTokens: map[string]bool{}}
}

func (f *fakeVault) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/v1/auth/kubernetes/login":
		var body struct{ Role, JWT string }
		_ = json.NewDecoder(r.Body).Decode(&body)
		if f.loginStatus != 0 {
			w.WriteHeader(f.loginStatus)
			fmt.Fprint(w, `{"errors":["permission denied"]}`)
			return
		}
		if body.Role != "dangubi-sync" {
			w.WriteHeader(http.StatusBadRequest)
			fmt.Fprint(w, `{"errors":["invalid role name"]}`)
			return
		}
		n := f.logins.Add(1)
		token := fmt.Sprintf("%s-%d", testToken, n)
		f.mu.Lock()
		f.issuedTokens[token] = true
		f.lastLoginJWT = body.JWT
		f.mu.Unlock()
		fmt.Fprintf(w, `{"auth":{"client_token":%q,"lease_duration":%d}}`, token, f.leaseSeconds)

	case "/v1/transit/hmac/vehicle-public-id/sha2-256":
		f.hmacCalls.Add(1)
		token := r.Header.Get("X-Vault-Token")
		f.mu.Lock()
		valid := f.issuedTokens[token]
		f.mu.Unlock()
		if !valid || f.revokeNext.CompareAndSwap(true, false) {
			f.mu.Lock()
			delete(f.issuedTokens, token)
			f.mu.Unlock()
			w.WriteHeader(http.StatusForbidden)
			fmt.Fprint(w, `{"errors":["permission denied"]}`)
			return
		}
		var body struct{ Input string }
		_ = json.NewDecoder(r.Body).Decode(&body)
		input, err := base64.StdEncoding.DecodeString(body.Input)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		f.mu.Lock()
		f.lastHMACInput = string(input)
		f.mu.Unlock()
		m := hmac.New(sha256.New, f.key)
		m.Write(input)
		fmt.Fprintf(w, `{"data":{"hmac":"vault:v%d:%s"}}`, f.keyVersion, base64.StdEncoding.EncodeToString(m.Sum(nil)))

	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

// newTestClient는 TLS 가짜 Vault와, 그 서버 인증서를 CA로 믿는 Client를 만든다.
func newTestClient(t *testing.T, fv *fakeVault) (*Client, *httptest.Server, string) {
	t.Helper()
	srv := httptest.NewTLSServer(fv)
	t.Cleanup(srv.Close)

	dir := t.TempDir()
	caFile := filepath.Join(dir, "ca.crt")
	var caPEM bytes.Buffer
	_ = pem.Encode(&caPEM, &pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	if err := os.WriteFile(caFile, caPEM.Bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	tokenFile := filepath.Join(dir, "token")
	if err := os.WriteFile(tokenFile, []byte(testJWT+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	c, err := New(config.Vault{
		Addr:         srv.URL,
		CACertFile:   caFile,
		AuthMount:    "kubernetes",
		Role:         "dangubi-sync",
		TokenFile:    tokenFile,
		TransitMount: "transit",
		TransitKey:   "vehicle-public-id",
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c, srv, tokenFile
}

func expectedMAC(key []byte, input string) []byte {
	m := hmac.New(sha256.New, key)
	m.Write([]byte(input))
	return m.Sum(nil)
}

func TestHMAC_로그인한_뒤_Transit으로_계산한_값과_키_버전을_돌려준다(t *testing.T) {
	fv := newFakeVault(t)
	c, _, _ := newTestClient(t, fv)

	version, mac, err := c.HMAC(context.Background(), []byte("VIN-PSEUDO-0042"))
	if err != nil {
		t.Fatalf("HMAC: %v", err)
	}
	if version != 1 {
		t.Errorf("version = %d, want 1", version)
	}
	if !bytes.Equal(mac, expectedMAC(fv.key, "VIN-PSEUDO-0042")) {
		t.Errorf("mac mismatch")
	}
	if fv.lastLoginJWT != testJWT {
		t.Errorf("login jwt = %q, want trimmed token file content", fv.lastLoginJWT)
	}
	if fv.lastHMACInput != "VIN-PSEUDO-0042" {
		t.Errorf("hmac input = %q", fv.lastHMACInput)
	}
}

func TestHMAC_토큰이_유효하면_다시_로그인하지_않는다(t *testing.T) {
	fv := newFakeVault(t)
	c, _, _ := newTestClient(t, fv)

	for i := 0; i < 3; i++ {
		if _, _, err := c.HMAC(context.Background(), []byte("v")); err != nil {
			t.Fatalf("HMAC: %v", err)
		}
	}
	if got := fv.logins.Load(); got != 1 {
		t.Errorf("logins = %d, want 1", got)
	}
}

func TestHMAC_토큰_수명의_75퍼센트가_지나면_토큰파일을_다시_읽어_로그인한다(t *testing.T) {
	fv := newFakeVault(t)
	fv.leaseSeconds = 100
	c, _, tokenFile := newTestClient(t, fv)
	now := time.Date(2026, 12, 9, 0, 0, 0, 0, time.UTC)
	c.now = func() time.Time { return now }

	if _, _, err := c.HMAC(context.Background(), []byte("v")); err != nil {
		t.Fatal(err)
	}
	now = now.Add(74 * time.Second)
	if _, _, err := c.HMAC(context.Background(), []byte("v")); err != nil {
		t.Fatal(err)
	}
	if got := fv.logins.Load(); got != 1 {
		t.Fatalf("logins after 74s = %d, want 1", got)
	}

	// kubelet이 토큰 파일을 새 토큰으로 바꾼 상황
	if err := os.WriteFile(tokenFile, []byte("rotated-sa-jwt"), 0o600); err != nil {
		t.Fatal(err)
	}
	now = now.Add(2 * time.Second)
	if _, _, err := c.HMAC(context.Background(), []byte("v")); err != nil {
		t.Fatal(err)
	}
	if got := fv.logins.Load(); got != 2 {
		t.Errorf("logins after 76s = %d, want 2", got)
	}
	if fv.lastLoginJWT != "rotated-sa-jwt" {
		t.Errorf("login used %q, want rotated token", fv.lastLoginJWT)
	}
}

func TestHMAC_토큰이_거부되면_한번_다시_로그인해_재시도한다(t *testing.T) {
	fv := newFakeVault(t)
	c, _, _ := newTestClient(t, fv)
	if _, _, err := c.HMAC(context.Background(), []byte("v")); err != nil {
		t.Fatal(err)
	}

	fv.revokeNext.Store(true)
	if _, _, err := c.HMAC(context.Background(), []byte("v")); err != nil {
		t.Fatalf("HMAC after revoke: %v", err)
	}
	if got := fv.logins.Load(); got != 2 {
		t.Errorf("logins = %d, want 2", got)
	}
}

func TestHMAC_로그인이_거부되면_오류에_토큰과_JWT가_없다(t *testing.T) {
	fv := newFakeVault(t)
	fv.loginStatus = http.StatusForbidden
	c, _, _ := newTestClient(t, fv)

	_, _, err := c.HMAC(context.Background(), []byte("v"))
	if err == nil {
		t.Fatal("expected error")
	}
	if !strings.Contains(err.Error(), "permission denied") || !strings.Contains(err.Error(), "dangubi-sync") {
		t.Errorf("error should explain the failure: %v", err)
	}
	for _, secret := range []string{testJWT, testToken} {
		if strings.Contains(err.Error(), secret) {
			t.Errorf("error leaks %q: %v", secret, err)
		}
	}
}

func TestHMAC_CA가_맞지_않으면_접속하지_않는다(t *testing.T) {
	fv := newFakeVault(t)
	_, srv, tokenFile := newTestClient(t, fv)

	// 시스템 루트만 믿는 Client는 httptest의 자체 서명 인증서를 거부해야 한다.
	c, err := New(config.Vault{Addr: srv.URL, AuthMount: "kubernetes", Role: "dangubi-sync", TokenFile: tokenFile,
		TransitMount: "transit", TransitKey: "vehicle-public-id"})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := c.HMAC(context.Background(), []byte("v")); err == nil {
		t.Fatal("expected TLS verification error")
	}
	if fv.logins.Load() != 0 {
		t.Error("login reached server despite untrusted certificate")
	}
}

func TestHMAC_토큰파일이_없으면_실패한다(t *testing.T) {
	fv := newFakeVault(t)
	c, _, tokenFile := newTestClient(t, fv)
	_ = os.Remove(tokenFile)

	if _, _, err := c.HMAC(context.Background(), []byte("v")); err == nil {
		t.Fatal("expected error")
	}
}

func TestNew_CA파일에_인증서가_없으면_실패한다(t *testing.T) {
	f := filepath.Join(t.TempDir(), "ca.crt")
	_ = os.WriteFile(f, []byte("not a pem"), 0o600)
	if _, err := New(config.Vault{CACertFile: f}); err == nil {
		t.Fatal("expected error")
	}
}

func TestParseHMAC(t *testing.T) {
	raw := base64.StdEncoding.EncodeToString([]byte{1, 2, 3})
	v, mac, err := ParseHMAC("vault:v7:" + raw)
	if err != nil || v != 7 || !bytes.Equal(mac, []byte{1, 2, 3}) {
		t.Fatalf("ParseHMAC = %d %v %v", v, mac, err)
	}
	for _, bad := range []string{"", "vault:v1", "x:v1:" + raw, "vault:1:" + raw, "vault:v0:" + raw, "vault:vX:" + raw, "vault:v1:%%%", "vault:v1:"} {
		if _, _, err := ParseHMAC(bad); err == nil {
			t.Errorf("ParseHMAC(%q): expected error", bad)
		}
	}
}
