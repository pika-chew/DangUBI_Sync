// Package vault는 Vault Kubernetes 인증으로 로그인해 Transit HMAC을 호출한다.
//
// 로그인에는 파드에 projected volume으로 마운트한 ServiceAccount 토큰(audience: vault)을 쓴다.
// kubelet이 이 파일을 주기적으로 새 토큰으로 바꾸므로 로그인할 때마다 파일을 다시 읽는다.
// 받은 Vault 토큰은 메모리에만 두고, 만료 전에 다시 로그인한다.
//
// Transit 키는 Vault 밖으로 나오지 않는다. Sync 정책은 transit/hmac/<key> update만 허용한다.
package vault

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/pika-chew/DangUBI_Sync/internal/config"
)

const (
	requestTimeout = 10 * time.Second
	// 토큰 수명의 이 비율이 지나면 다시 로그인한다.
	renewFraction = 0.75
	// lease_duration이 0(만료 없음)으로 오면 이 주기로 다시 로그인해 토큰 상태를 새로 받는다.
	defaultTokenTTL = 5 * time.Minute
	// 오류 메시지에 붙일 Vault 응답 본문의 최대 길이.
	maxErrorBody = 512
	// HMAC 알고리즘을 Vault 기본값에 맡기지 않고 고정한다.
	hmacAlgorithm = "sha2-256"
)

// Client는 Vault 토큰을 관리하며 HMAC을 계산한다. 여러 고루틴에서 함께 써도 된다.
type Client struct {
	cfg  config.Vault
	http *http.Client
	now  func() time.Time

	mu        sync.Mutex
	token     string
	renewAt   time.Time
	hasLogged bool
}

// New는 Client를 만든다. 이 시점에는 Vault에 접속하지 않는다.
func New(cfg config.Vault) (*Client, error) {
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if cfg.CACertFile != "" {
		pem, err := os.ReadFile(cfg.CACertFile)
		if err != nil {
			return nil, fmt.Errorf("read vault ca file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, errors.New("vault ca file has no PEM certificate")
		}
		tlsCfg.RootCAs = pool
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = tlsCfg

	return &Client{
		cfg:  cfg,
		http: &http.Client{Transport: transport, Timeout: requestTimeout},
		now:  time.Now,
	}, nil
}

// HMAC은 input의 HMAC을 Transit 키로 계산해 키 버전과 HMAC 바이트를 돌려준다.
// 토큰이 거부되면(403) 한 번 다시 로그인해 재시도한다.
func (c *Client) HMAC(ctx context.Context, input []byte) (keyVersion int, mac []byte, err error) {
	token, err := c.ensureToken(ctx, false)
	if err != nil {
		return 0, nil, err
	}

	keyVersion, mac, status, err := c.hmac(ctx, token, input)
	if status == http.StatusForbidden {
		// 토큰이 취소됐거나 만료된 경우다. 정책 문제라면 다시 로그인해도 같은 403이 난다.
		token, err = c.ensureToken(ctx, true)
		if err != nil {
			return 0, nil, err
		}
		keyVersion, mac, _, err = c.hmac(ctx, token, input)
	}
	return keyVersion, mac, err
}

func (c *Client) hmac(ctx context.Context, token string, input []byte) (int, []byte, int, error) {
	path := fmt.Sprintf("/v1/%s/hmac/%s/%s",
		url.PathEscape(c.cfg.TransitMount), url.PathEscape(c.cfg.TransitKey), hmacAlgorithm)
	body := map[string]string{"input": base64.StdEncoding.EncodeToString(input)}

	var resp struct {
		Data struct {
			HMAC string `json:"hmac"`
		} `json:"data"`
	}
	status, err := c.post(ctx, path, token, body, &resp)
	if err != nil {
		return 0, nil, status, fmt.Errorf("vault transit hmac: %w", err)
	}
	version, mac, err := ParseHMAC(resp.Data.HMAC)
	if err != nil {
		return 0, nil, status, fmt.Errorf("vault transit hmac: %w", err)
	}
	return version, mac, status, nil
}

// ensureToken은 쓸 수 있는 토큰을 돌려준다. force면 기존 토큰을 버리고 다시 로그인한다.
func (c *Client) ensureToken(ctx context.Context, force bool) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if !force && c.hasLogged && c.now().Before(c.renewAt) {
		return c.token, nil
	}

	jwt, err := os.ReadFile(c.cfg.TokenFile)
	if err != nil {
		return "", fmt.Errorf("read service account token: %w", err)
	}
	path := fmt.Sprintf("/v1/auth/%s/login", strings.Trim(c.cfg.AuthMount, "/"))
	body := map[string]string{"role": c.cfg.Role, "jwt": strings.TrimSpace(string(jwt))}

	var resp struct {
		Auth struct {
			ClientToken   string `json:"client_token"`
			LeaseDuration int    `json:"lease_duration"`
		} `json:"auth"`
	}
	if _, err := c.post(ctx, path, "", body, &resp); err != nil {
		return "", fmt.Errorf("vault kubernetes login (role %s): %w", c.cfg.Role, err)
	}
	if resp.Auth.ClientToken == "" {
		return "", fmt.Errorf("vault kubernetes login (role %s): empty client token", c.cfg.Role)
	}

	ttl := time.Duration(resp.Auth.LeaseDuration) * time.Second
	if ttl <= 0 {
		ttl = defaultTokenTTL
	}
	c.token = resp.Auth.ClientToken
	c.renewAt = c.now().Add(time.Duration(float64(ttl) * renewFraction))
	c.hasLogged = true
	return c.token, nil
}

// post는 JSON 요청을 보내고 2xx 응답을 out에 풀어 넣는다. 상태 코드는 항상 돌려준다.
// 오류에는 요청 본문(JWT 등)과 토큰을 넣지 않고, Vault 응답의 errors 내용만 넣는다.
func (c *Client) post(ctx context.Context, path, token string, body any, out any) (int, error) {
	buf, err := json.Marshal(body)
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(c.cfg.Addr, "/")+path, bytes.NewReader(buf))
	if err != nil {
		return 0, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("X-Vault-Token", token)
	}

	res, err := c.http.Do(req)
	if err != nil {
		return 0, err
	}
	defer res.Body.Close()

	if res.StatusCode < 200 || res.StatusCode > 299 {
		return res.StatusCode, &StatusError{Code: res.StatusCode, Errors: readErrors(res.Body)}
	}
	if err := json.NewDecoder(res.Body).Decode(out); err != nil {
		return res.StatusCode, fmt.Errorf("decode response: %w", err)
	}
	return res.StatusCode, nil
}

// StatusError는 Vault가 2xx가 아닌 응답을 준 경우다.
type StatusError struct {
	Code   int
	Errors string
}

func (e *StatusError) Error() string {
	if e.Errors == "" {
		return "status " + strconv.Itoa(e.Code)
	}
	return "status " + strconv.Itoa(e.Code) + ": " + e.Errors
}

func readErrors(r io.Reader) string {
	raw, _ := io.ReadAll(io.LimitReader(r, 64*1024))
	var body struct {
		Errors []string `json:"errors"`
	}
	if json.Unmarshal(raw, &body) != nil || len(body.Errors) == 0 {
		return ""
	}
	msg := strings.Join(body.Errors, "; ")
	if len(msg) > maxErrorBody {
		msg = msg[:maxErrorBody] + "..."
	}
	return msg
}

// ParseHMAC은 Vault HMAC 결과("vault:v<버전>:<base64>")를 키 버전과 HMAC 바이트로 나눈다.
func ParseHMAC(s string) (keyVersion int, mac []byte, err error) {
	parts := strings.SplitN(s, ":", 3)
	if len(parts) != 3 || parts[0] != "vault" || !strings.HasPrefix(parts[1], "v") {
		return 0, nil, errors.New("unexpected hmac format")
	}
	keyVersion, err = strconv.Atoi(strings.TrimPrefix(parts[1], "v"))
	if err != nil || keyVersion <= 0 {
		return 0, nil, errors.New("unexpected hmac key version")
	}
	mac, err = base64.StdEncoding.DecodeString(parts[2])
	if err != nil || len(mac) == 0 {
		return 0, nil, errors.New("unexpected hmac encoding")
	}
	return keyVersion, mac, nil
}
