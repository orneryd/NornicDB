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
)

func TestServePasswordAndSessionPolicy(t *testing.T) {
	if os.Getenv("NORNICDB_TEST_AUTH_POLICY_SERVE") == "1" {
		for i, arg := range os.Args {
			if arg == "--" {
				os.Args = append([]string{os.Args[0]}, os.Args[i+1:]...)
				main()
				return
			}
		}
		os.Exit(2)
	}
	for _, source := range []string{"environment", "yaml"} {
		t.Run(source, func(t *testing.T) {
			dir := t.TempDir()
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			port := listener.Addr().(*net.TCPAddr).Port
			listener.Close()
			args := []string{"-test.run=^TestServePasswordAndSessionPolicy$", "--", "serve", "--headless", "--address=127.0.0.1",
				"--http-port=" + fmt.Sprint(port), "--bolt-port=0", "--data-dir=" + filepath.Join(dir, "data"),
				"--admin-password=long-admin-password-2026", "--embedding-enabled=false", "--search-vector-enabled=false",
				"--search-bm25-enabled=false", "--stdio-log-max-kb=0"}
			env := []string{"NORNICDB_TEST_AUTH_POLICY_SERVE=1", "NORNICDB_LANGUAGE=en", "NORNICDB_BOLT_ENABLED=false",
				"NORNICDB_EMBEDDING_ENABLED=false", "NORNICDB_TELEMETRY_LISTEN=127.0.0.1:0"}
			if source == "environment" {
				env = append(env, "NORNICDB_MIN_PASSWORD_LENGTH=12", "NORNICDB_MAX_FAILED_LOGINS=2",
					"NORNICDB_LOCKOUT_DURATION=1s", "NORNICDB_SESSION_TIMEOUT=2s", "NORNICDB_AUTH_TOKEN_EXPIRY=10m")
			} else {
				path := filepath.Join(dir, "config.yaml")
				body := "auth:\n  min_password_length: 12\n  token_expiry: 10m\ncompliance:\n  max_failed_logins: 2\n  lockout_duration: 1s\n  session_timeout: 2s\n"
				if err := os.WriteFile(path, []byte(body), 0600); err != nil {
					t.Fatal(err)
				}
				args = append(args, "--config="+path)
			}
			proc := exec.Command(os.Args[0], args...)
			proc.Dir = dir
			logPath := filepath.Join(dir, "serve.log")
			logFile, err := os.Create(logPath)
			if err != nil {
				t.Fatal(err)
			}
			defer logFile.Close()
			proc.Stdout, proc.Stderr = logFile, logFile
			for _, value := range os.Environ() {
				if !strings.HasPrefix(value, "NORNICDB_") && !strings.HasPrefix(value, "NEO4J_") && !strings.HasPrefix(value, "HOME=") {
					proc.Env = append(proc.Env, value)
				}
			}
			proc.Env = append(proc.Env, "HOME="+dir)
			proc.Env = append(proc.Env, env...)
			if err := proc.Start(); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- proc.Wait() }()
			t.Cleanup(func() {
				proc.Process.Kill()
				select {
				case <-done:
				case <-time.After(5 * time.Second):
					t.Error("server did not stop")
				}
			})
			client := &http.Client{Timeout: 2 * time.Second}
			base := fmt.Sprintf("http://127.0.0.1:%d", port)
			request := func(method, path, token string, payload any) (int, map[string]any) {
				var body []byte
				if payload != nil {
					body, _ = json.Marshal(payload)
				}
				req, err := http.NewRequest(method, base+path, bytes.NewReader(body))
				if err != nil {
					t.Fatal(err)
				}
				req.Header.Set("Content-Type", "application/json")
				if token != "" {
					req.Header.Set("Authorization", "Bearer "+token)
				}
				resp, err := client.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				defer resp.Body.Close()
				var result map[string]any
				_ = json.NewDecoder(resp.Body).Decode(&result)
				return resp.StatusCode, result
			}
			ready := false
			for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
				if conn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", port), 100*time.Millisecond); err == nil {
					conn.Close()
					ready = true
					break
				}
				select {
				case exitErr := <-done:
					logs, _ := os.ReadFile(logPath)
					t.Fatalf("serve exited: %v\n%s", exitErr, logs)
				default:
				}
			}
			if !ready {
				t.Fatal("server did not start")
			}
			login := func(username, password string) (int, string) {
				status, result := request("POST", "/auth/token", "", map[string]string{"username": username, "password": password})
				token, _ := result["access_token"].(string)
				return status, token
			}
			status, adminToken := login("admin", "long-admin-password-2026")
			if status != http.StatusOK || adminToken == "" {
				t.Fatalf("admin login: %d", status)
			}
			status, _ = request("POST", "/auth/users", adminToken, map[string]string{"username": "worker", "password": "short123"})
			if status != http.StatusBadRequest {
				t.Fatalf("short password accepted: %d", status)
			}
			status, _ = request("POST", "/auth/users", adminToken, map[string]string{"username": "worker", "password": "long-password-2026"})
			if status != http.StatusCreated {
				t.Fatalf("create worker: %d", status)
			}
			for i := 0; i < 2; i++ {
				status, _ = login("worker", "wrong-password")
				if status == http.StatusOK {
					t.Fatal("wrong password accepted")
				}
			}
			status, _ = login("worker", "long-password-2026")
			if status != http.StatusTooManyRequests {
				t.Fatalf("lockout threshold ignored: %d", status)
			}
			time.Sleep(1500 * time.Millisecond)
			status, workerToken := login("worker", "long-password-2026")
			if status != http.StatusOK || workerToken == "" {
				t.Fatalf("lockout duration ignored: %d", status)
			}
			status, _ = request("GET", "/auth/me", workerToken, nil)
			if status != http.StatusOK {
				t.Fatalf("fresh token rejected: %d", status)
			}
			time.Sleep(2500 * time.Millisecond)
			status, _ = request("GET", "/auth/me", workerToken, nil)
			if status != http.StatusUnauthorized {
				t.Fatalf("session timeout ignored: %d", status)
			}
		})
	}
}
