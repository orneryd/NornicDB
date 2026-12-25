package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestServeWritesConfiguredAuditTrail(t *testing.T) {
	if os.Getenv("NORNICDB_TEST_AUDIT_SERVE") == "1" {
		for i, arg := range os.Args {
			if arg == "--" {
				os.Args = append([]string{os.Args[0]}, os.Args[i+1:]...)
				main()
				return
			}
		}
		os.Exit(2)
	}
	dir := t.TempDir()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := listener.Addr().(*net.TCPAddr).Port
	require.NoError(t, listener.Close())
	configPath := filepath.Join(dir, "config.yaml")
	require.NoError(t, os.WriteFile(configPath, []byte("{}\n"), 0600))
	auditPath := filepath.Join(dir, "audit.jsonl")
	logFile, err := os.Create(filepath.Join(dir, "server.log"))
	require.NoError(t, err)
	defer logFile.Close()
	password := "audit-test-password-2026"
	cmd := exec.Command(os.Args[0], "-test.run=^TestServeWritesConfiguredAuditTrail$", "--", "serve", "--config="+configPath,
		"--headless", "--address=127.0.0.1", "--http-port="+fmt.Sprint(port), "--bolt-port=0",
		"--data-dir="+filepath.Join(dir, "data"), "--admin-password="+password,
		"--embedding-enabled=false", "--search-vector-enabled=false", "--search-bm25-enabled=false", "--stdio-log-max-kb=0")
	cmd.Dir = dir
	cmd.Stdout, cmd.Stderr = logFile, logFile
	for _, value := range os.Environ() {
		if !strings.HasPrefix(value, "NORNICDB_") && !strings.HasPrefix(value, "NEO4J_") && !strings.HasPrefix(value, "HOME=") {
			cmd.Env = append(cmd.Env, value)
		}
	}
	cmd.Env = append(cmd.Env, "HOME="+dir, "NORNICDB_TEST_AUDIT_SERVE=1", "NORNICDB_LANGUAGE=en",
		"NORNICDB_BOLT_ENABLED=false", "NORNICDB_EMBEDDING_ENABLED=false", "NORNICDB_TELEMETRY_LISTEN=127.0.0.1:0",
		"NORNICDB_AUDIT_ENABLED=true", "NORNICDB_AUDIT_LOG_PATH="+auditPath, cliTestStoragePasswordEnv)
	require.NoError(t, cmd.Start())
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("audit test server did not exit")
		}
	})
	base := fmt.Sprintf("http://127.0.0.1:%d", port)
	client := &http.Client{Timeout: time.Second}
	var token string
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		body, _ := json.Marshal(map[string]string{"username": "admin", "password": password})
		resp, requestErr := client.Post(base+"/auth/token", "application/json", bytes.NewReader(body))
		if requestErr != nil {
			select {
			case exitErr := <-done:
				logs, _ := os.ReadFile(filepath.Join(dir, "server.log"))
				t.Fatalf("serve exited before login: %v: %s", exitErr, logs)
			default:
			}
			continue
		}
		var reply struct {
			AccessToken string `json:"access_token"`
		}
		decodeErr := json.NewDecoder(resp.Body).Decode(&reply)
		resp.Body.Close()
		if resp.StatusCode == http.StatusOK && decodeErr == nil && reply.AccessToken != "" {
			token = reply.AccessToken
			break
		}
	}
	require.NotEmpty(t, token, "server did not accept admin login")
	badLogin, err := client.Post(base+"/auth/token", "application/json", strings.NewReader(`{"username":"admin","password":"wrong"}`))
	require.NoError(t, err)
	badLogin.Body.Close()
	require.Equal(t, http.StatusUnauthorized, badLogin.StatusCode)
	request, err := http.NewRequest(http.MethodPost, base+"/db/nornic/tx/commit", strings.NewReader(`{"statements":[{"statement":"RETURN 1 AS one"}]}`))
	require.NoError(t, err)
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(request)
	require.NoError(t, err)
	resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	request, err = http.NewRequest(http.MethodPost, base+"/db/nornic/tx/commit", strings.NewReader(`{"statements":[{"statement":"CREATE (:AuditCase {value: 1})"}]}`))
	require.NoError(t, err)
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Content-Type", "application/json")
	resp, err = client.Do(request)
	require.NoError(t, err)
	resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	// Statements do not wait for their lines, which follow shortly after.
	var entries []byte
	require.Eventually(t, func() bool {
		entries, err = os.ReadFile(auditPath)
		return err == nil && bytes.Contains(entries, []byte(`"type":"DATA_READ"`)) && bytes.Contains(entries, []byte(`"type":"DATA_UPDATE"`))
	}, 10*time.Second, 10*time.Millisecond, "configured audit file was not written")
	require.Contains(t, string(entries), `"type":"LOGIN"`)
	require.Contains(t, string(entries), `"type":"LOGIN_FAILED"`)
	require.Contains(t, string(entries), `"username":"admin"`)
	require.Contains(t, string(entries), `"type":"DATA_READ"`)
	require.Contains(t, string(entries), `"type":"DATA_UPDATE"`)
	require.NotContains(t, string(entries), `CREATE (:AuditCase`)
}
