package main

import (
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestServeBindAddresses(t *testing.T) {
	if os.Getenv("NORNICDB_TEST_BIND_SERVE") == "1" {
		for i, arg := range os.Args {
			if arg == "--" {
				os.Args = append([]string{os.Args[0]}, os.Args[i+1:]...)
				main()
				return
			}
		}
		os.Exit(2)
	}
	// An address on another local interface reaches a wildcard listener, but
	// never one bound to 127.0.0.1.
	remoteIP := ""
	interfaces, err := net.Interfaces()
	if err != nil {
		t.Fatal(err)
	}
	for _, iface := range interfaces {
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
			continue
		}
		addresses, err := iface.Addrs()
		if err != nil {
			continue
		}
		for _, address := range addresses {
			ip, _, err := net.ParseCIDR(address.String())
			if err == nil && ip.To4() != nil {
				remoteIP = ip.String()
				break
			}
		}
		if remoteIP != "" {
			break
		}
	}
	if remoteIP == "" {
		t.Skip("no non-loopback IPv4 address")
	}
	probe, err := net.Listen("tcp", net.JoinHostPort(remoteIP, "0"))
	if err != nil {
		t.Skipf("non-loopback address unavailable: %v", err)
	}
	probe.Close()
	for _, tc := range []struct {
		name, yaml string
		missing    bool
		env        []string
		flags      []string
		remoteHTTP bool
		remoteBolt bool
	}{
		{name: "missing explicit config", missing: true},
		{name: "environment address overrides file", yaml: "server:\n  host: 0.0.0.0\n", env: []string{"NORNICDB_ADDRESS=127.0.0.1"}},
		{name: "Bolt-only address does not open HTTP", env: []string{"NORNICDB_BOLT_ADDRESS=127.0.0.1"}},
		{name: "protocol addresses are independent", env: []string{"NORNICDB_HTTP_ADDRESS=0.0.0.0", "NORNICDB_BOLT_ADDRESS=127.0.0.1"}, remoteHTTP: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			freePort := func() int {
				listener, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				port := listener.Addr().(*net.TCPAddr).Port
				listener.Close()
				return port
			}
			httpPort, boltPort := freePort(), freePort()
			path := filepath.Join(dir, "config.yaml")
			if tc.yaml != "" {
				if err := os.WriteFile(path, []byte(tc.yaml), 0600); err != nil {
					t.Fatal(err)
				}
			}
			args := []string{"-test.run=^TestServeBindAddresses$", "--", "serve", "--headless", "--no-auth",
				"--http-port=" + fmt.Sprint(httpPort), "--bolt-port=" + fmt.Sprint(boltPort), "--data-dir=" + filepath.Join(dir, "data"),
				"--embedding-enabled=false", "--search-vector-enabled=false", "--search-bm25-enabled=false", "--stdio-log-max-kb=0"}
			if tc.yaml != "" || tc.missing {
				args = append(args, "--config="+path)
			}
			args = append(args, tc.flags...)
			proc := exec.Command(os.Args[0], args...)
			proc.Dir = dir
			logPath := filepath.Join(dir, "server.log")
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
			proc.Env = append(proc.Env, "HOME="+dir, "NORNICDB_TEST_BIND_SERVE=1", "NORNICDB_LANGUAGE=en",
				"NORNICDB_EMBEDDING_ENABLED=false", "NORNICDB_TELEMETRY_LISTEN=127.0.0.1:0")
			proc.Env = append(proc.Env, tc.env...)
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
			ready := false
			for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
				if conn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", httpPort), 100*time.Millisecond); err == nil {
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
				logs, _ := os.ReadFile(logPath)
				t.Fatalf("HTTP listener did not start:\n%s", logs)
			}
			for _, endpoint := range []struct {
				label string
				port  int
				want  bool
			}{
				{"HTTP", httpPort, tc.remoteHTTP}, {"Bolt", boltPort, tc.remoteBolt},
			} {
				conn, err := net.DialTimeout("tcp", net.JoinHostPort(remoteIP, fmt.Sprint(endpoint.port)), 200*time.Millisecond)
				if conn != nil {
					conn.Close()
				}
				if got := err == nil; got != endpoint.want {
					logs, _ := os.ReadFile(logPath)
					t.Fatalf("%s reachable from alias=%t, want %t: %v\n%s", endpoint.label, got, endpoint.want, err, logs)
				}
			}
		})
	}
}
