package main

// Exercise public protocols against separate real servers. Child processes use
// an allowlisted synthetic environment and are stopped by test cleanup.
import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/neo4j/neo4j-go-driver/v5/neo4j"
)

const investigationPass = "synthetic-userpass-investigation-48263917"
const investigationMarker = "real-remote-marker-67193824"
const investigationRead = "MATCH (n:AuthInvestigation) RETURN n.marker AS marker"

// investigationFailingRead is admitted by every ingress and fails when the
// remote participant executes its projection, so the implicit workflow must
// roll back the remote sub-transaction instead of committing it.
const investigationFailingRead = "MATCH (n:AuthInvestigation) RETURN 1 / 0 AS value"

func investigationDiagnostic(message string) string {
	message = strings.ReplaceAll(message, investigationPass, "<synthetic-password>")
	return strings.ReplaceAll(message, base64.StdEncoding.EncodeToString([]byte("admin:"+investigationPass)), "<synthetic-basic-auth>")
}

// investigationServer tracks one disposable real server. Its completion channel
// and captured log let a failed readiness wait report whether the child was
// still starting or had already exited, without echoing configuration values.
type investigationServer struct {
	role    string
	cmd     *exec.Cmd
	logPath string
	done    chan struct{}
	stop    func()
}

// state reports the sanitized child state: whether it has exited and its exit
// code (-1 when unavailable).
func (s *investigationServer) state() (bool, int) {
	select {
	case <-s.done:
		if s.cmd.ProcessState != nil {
			return true, s.cmd.ProcessState.ExitCode()
		}
		return true, -1
	default:
		return false, 0
	}
}

// tail returns the captured child-log lines a startup report needs: the whole
// log when it is short, otherwise its opening and closing lines. The synthetic
// credential forms are redacted, so a startup failure is diagnosable without
// disclosing configuration values.
func (s *investigationServer) tail(limit int) []string {
	data, err := os.ReadFile(s.logPath)
	if err != nil {
		return []string{"process log unreadable: " + investigationDiagnostic(err.Error())}
	}
	lines := strings.Split(strings.TrimRight(string(data), "\n"), "\n")
	selected := lines
	if len(lines) > limit {
		head, foot := limit/2, limit-limit/2
		selected = append(append(append([]string{}, lines[:head]...), fmt.Sprintf("... %d child log lines omitted ...", len(lines)-head-foot)), lines[len(lines)-foot:]...)
	}
	redacted := make([]string, 0, len(selected))
	for _, line := range selected {
		redacted = append(redacted, investigationDiagnostic(line))
	}
	return redacted
}

func TestServerStartupLogDiagnosticsPreserveCauseAndRedactCredentials(t *testing.T) {
	path := filepath.Join(t.TempDir(), "startup.log")
	basic := base64.StdEncoding.EncodeToString([]byte("admin:" + investigationPass))
	lines := []string{"startup failure: address already in use " + investigationPass, "opening config", "middle 1", "middle 2", "closing config", "exit: " + basic}
	if err := os.WriteFile(path, []byte(strings.Join(lines, "\n")), 0600); err != nil {
		t.Fatal(err)
	}
	server := &investigationServer{logPath: path}
	report := strings.Join(server.tail(4), "\n")
	if !strings.Contains(report, "address already in use") || !strings.Contains(report, "2 child log lines omitted") || !strings.Contains(report, "exit:") {
		t.Fatal("startup diagnostics lost the opening cause, truncation count or final status")
	}
	for _, secret := range []string{investigationPass, basic} {
		if strings.Contains(report, secret) {
			t.Fatal("startup diagnostics disclosed synthetic credentials")
		}
	}
	if got := len(server.tail(40)); got != len(lines) {
		t.Fatalf("short log lost lines: got %d want %d", got, len(lines))
	}
}

// investigationStart launches one disposable real server and keeps its
// process state so a readiness wait can report startup evidence.
func investigationStart(t *testing.T, binary, dir, hp, bp string, remote bool, parser string) *investigationServer {
	t.Helper()
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	logFile, err := os.CreateTemp(dir, "process-*.log")
	if err != nil {
		t.Fatal(err)
	}
	args := []string{"serve", "--address=127.0.0.1", "--http-port=" + hp, "--bolt-port=" + bp, "--data-dir=" + filepath.Join(dir, "data"), "--embedding-enabled=false", "--stdio-log-max-kb=0"}
	if remote {
		args = append(args, "--admin-password="+investigationPass)
	} else {
		args = append(args, "--no-auth")
	}
	cmd := exec.Command(binary, args...)
	cmd.Dir = dir
	cmd.Env = []string{"HOME=" + dir, "PATH=/usr/local/go/bin:/usr/local/bin:/usr/bin:/bin", "NORNICDB_LANGUAGE=en", "NORNICDB_BOLT_ENABLED=true", "NORNICDB_EMBEDDING_ENABLED=false", "NORNICDB_TELEMETRY_ENABLED=false", "NORNICDB_TELEMETRY_LISTEN=127.0.0.1:0", "NORNICDB_AUTH_JWT_SECRET=synthetic-investigation-encryption-key-78369214", cliTestStoragePasswordEnv}
	cmd.Env = append(cmd.Env, "NORNICDB_PARSER="+parser)
	role := "coordinator"
	if remote {
		role = "remote"
	}
	srv := &investigationServer{role: role, cmd: cmd, logPath: logFile.Name(), done: make(chan struct{})}
	t.Logf("real server parser=%s authenticated_remote=%t", parser, remote)
	cmd.Stdout, cmd.Stderr = logFile, logFile
	if err := cmd.Start(); err != nil {
		logFile.Close()
		t.Fatal(err)
	}
	go func() {
		_ = cmd.Wait()
		close(srv.done)
	}()
	var stopped sync.Once
	srv.stop = func() {
		stopped.Do(func() {
			_ = cmd.Process.Kill()
			<-srv.done
			_ = logFile.Close()
			data, _ := os.ReadFile(logFile.Name())
			for _, secret := range []string{investigationPass, base64.StdEncoding.EncodeToString([]byte("admin:" + investigationPass))} {
				if bytes.Contains(data, []byte(secret)) {
					t.Error("process logs disclosed synthetic remote credentials")
					for _, line := range strings.Split(string(data), "\n") {
						if strings.Contains(line, secret) {
							t.Log(investigationDiagnostic(line))
						}
					}
				}
			}
		})
	}
	t.Cleanup(srv.stop)
	return srv
}

// investigationWaitReady keeps the existing readiness allowance — three
// attempts at least 30 seconds apart — and reports every attempt through the
// canonical CLI readiness classification so an unready server names its
// transport status and process state instead of failing anonymously. A child
// that has already exited fails immediately: it cannot become ready.
func investigationWaitReady(t *testing.T, srv *investigationServer, target, notReady, password string) {
	t.Helper()
	outcome := cliProbeOutcome{LastClass: "no_response", ExitCode: -1}
	started := time.Now()
	for attempt := 1; attempt <= 3; attempt++ {
		if exited, code := srv.state(); exited {
			outcome.Exited, outcome.ExitCode = true, code
			break
		}
		outcome.Attempts = attempt
		status, _, err := investigationHTTP(target, "nornic", "RETURN 1", password)
		outcome.LastStatus = status
		switch {
		case err != nil:
			outcome.LastClass = cliTransportClass(err)
		case status == http.StatusOK:
			outcome.Elapsed = time.Since(started)
			outcome.Ready = true
			return
		default:
			outcome.LastClass = "unexpected_status"
		}
		t.Logf("readiness attempt %d/3 role=%s: %s", attempt, srv.role, outcome.describe())
		if attempt < 3 {
			// An exiting child cannot become ready: report its exit state now.
			select {
			case <-srv.done:
			case <-time.After(30 * time.Second):
			}
		}
	}
	outcome.Elapsed = time.Since(started)
	for _, line := range srv.tail(40) {
		t.Logf("captured %s process log: %s", srv.role, line)
	}
	t.Fatalf("%s: role=%s %s", notReady, srv.role, outcome.describe())
}

type investigationResponse struct {
	Results []struct {
		Data []struct {
			Row []any `json:"row"`
		} `json:"data"`
	} `json:"results"`
	Errors []struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	} `json:"errors"`
}

func investigationHTTP(base, db, query, password string) (int, []byte, error) {
	raw, _ := json.Marshal(map[string]any{"statements": []map[string]string{{"statement": query}}})
	req, err := http.NewRequest(http.MethodPost, base+"/db/"+db+"/tx/commit", bytes.NewReader(raw))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if password != "" {
		req.SetBasicAuth("admin", password)
	}
	response, err := (&http.Client{Timeout: 8 * time.Second}).Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer response.Body.Close()
	data, err := io.ReadAll(response.Body)
	return response.StatusCode, data, err
}

func investigationMustHTTP(t *testing.T, base, db, query, password string, marker bool) {
	t.Helper()
	status, data, err := investigationHTTP(base, db, query, password)
	var body investigationResponse
	parseErr := json.Unmarshal(data, &body)
	if err != nil || parseErr != nil || status != 200 || len(body.Errors) > 0 || (marker && !bytes.Contains(data, []byte(investigationMarker))) {
		t.Fatalf("HTTP control/setup failed: status=%d transportError=%t parseError=%t errors=%d marker=%t details=%s", status, err != nil, parseErr != nil, len(body.Errors), bytes.Contains(data, []byte(investigationMarker)), investigationDiagnostic(fmt.Sprint(body.Errors)))
	}
}

func investigationBolt(uri, db, query string, auth neo4j.AuthToken) (bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	driver, err := neo4j.NewDriverWithContext(uri, auth)
	if err != nil {
		return false, err
	}
	defer driver.Close(context.Background())
	session := driver.NewSession(ctx, neo4j.SessionConfig{DatabaseName: db})
	defer session.Close(context.Background())
	result, err := session.Run(ctx, query, nil)
	if err != nil {
		return false, err
	}
	records, err := result.Collect(ctx)
	if err != nil {
		return false, err
	}
	for _, record := range records {
		for _, value := range record.Values {
			if value == investigationMarker {
				return true, nil
			}
		}
	}
	return false, nil
}

type investigationWire struct {
	mu                           sync.Mutex
	data                         []byte
	requests, correct, encrypted int
	events                       []string
}

func (w *investigationWire) add(p []byte) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if len(w.data) < 65536 {
		w.data = append(w.data, p...)
	}
}
func (w *investigationWire) reset() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.data = nil
	w.requests = 0
	w.correct = 0
	w.encrypted = 0
	w.events = nil
}
func (w *investigationWire) info() (int, bool, bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.requests, w.correct > 0 || bytes.Contains(w.data, []byte(investigationPass)), w.encrypted > 0 || bytes.Contains(w.data, []byte("enc:v1:"))
}

type investigationStatusWriter struct {
	http.ResponseWriter
	status int
}

func (w *investigationStatusWriter) WriteHeader(status int) {
	w.status = status
	w.ResponseWriter.WriteHeader(status)
}

// Transparent proxies forward to real authenticated NornicDB. They retain only
// synthetic wire data in memory and log booleans, never credential values.
func investigationHTTPProxy(t *testing.T, target string) (string, *investigationWire) {
	t.Helper()
	u, _ := url.Parse(target)
	proxy := httputil.NewSingleHostReverseProxy(u)
	wire := &investigationWire{}
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, pass, ok := r.BasicAuth()
		wire.mu.Lock()
		wire.requests++
		if ok && user == "admin" && pass == investigationPass {
			wire.correct++
		}
		if strings.HasPrefix(pass, "enc:v1:") {
			wire.encrypted++
		}
		wire.mu.Unlock()
		wrapped := &investigationStatusWriter{ResponseWriter: w, status: 200}
		proxy.ServeHTTP(wrapped, r)
		authClass := "none"
		if ok {
			authClass = "other"
		}
		if ok && user == "admin" && pass == investigationPass {
			authClass = "correct"
		}
		if strings.HasPrefix(pass, "enc:v1:") {
			authClass = "encrypted"
		}
		wire.mu.Lock()
		wire.events = append(wire.events, fmt.Sprintf("%s %s auth=%s remote_status=%d", r.Method, r.URL.Path, authClass, wrapped.status))
		wire.mu.Unlock()
	}))
	t.Cleanup(s.Close)
	return s.URL, wire
}

func investigationBoltProxy(t *testing.T, target string) (string, *investigationWire) {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	wire := &investigationWire{}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			client, err := l.Accept()
			if err != nil {
				return
			}
			remote, err := net.DialTimeout("tcp", target, 3*time.Second)
			if err != nil {
				client.Close()
				continue
			}
			_ = client.SetDeadline(time.Now().Add(20 * time.Second))
			_ = remote.SetDeadline(time.Now().Add(20 * time.Second))
			wire.mu.Lock()
			wire.requests++
			wire.mu.Unlock()
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer client.Close()
				defer remote.Close()
				done := make(chan struct{})
				go func() { _, _ = io.Copy(client, remote); client.Close(); close(done) }()
				buf := make([]byte, 4096)
				for {
					n, e := client.Read(buf)
					if n > 0 {
						wire.add(buf[:n])
						if _, err := remote.Write(buf[:n]); err != nil {
							break
						}
					}
					if e != nil {
						break
					}
				}
				remote.Close()
				<-done
			}()
		}
	}()
	t.Cleanup(func() { _ = l.Close(); wg.Wait() })
	return "bolt://" + l.Addr().String(), wire
}

func TestRemoteConstituentCredentials(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	binary := cliTestExecutablePath(dir, "nornicdb")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	build := exec.CommandContext(ctx, "go", "build", "-tags=noui,nolocalllm", "-o", binary, "./cmd/nornicdb")
	build.Dir = root
	if data, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, data)
	}
	rh, rb, lh, lb := solPort(t), solPort(t), solPort(t), solPort(t)
	parser := "nornic"
	if strings.EqualFold(strings.TrimSpace(os.Getenv("NORNICDB_PARSER")), "antlr") {
		parser = "antlr"
	}
	remoteSrv := investigationStart(t, binary, filepath.Join(dir, "remote"), rh, rb, true, parser)
	// Inline remote constituent DDL is a native extension not represented by
	// the ANTLR administration grammar. Configure through public native Cypher,
	// then restart against the same persisted metadata for ANTLR workflows.
	coordinator := investigationStart(t, binary, filepath.Join(dir, "coordinator"), lh, lb, false, "nornic")
	remote, local := "http://127.0.0.1:"+rh, "http://127.0.0.1:"+lh
	// At most one readiness attempt every 30 seconds.
	investigationWaitReady(t, remoteSrv, remote, "real NornicDB not ready", investigationPass)
	investigationWaitReady(t, coordinator, local, "real NornicDB not ready", "")
	investigationMustHTTP(t, remote, "nornic", "CREATE (n:AuthInvestigation {marker: '"+investigationMarker+"'})", investigationPass, false)
	investigationMustHTTP(t, remote, "nornic", investigationRead, investigationPass, true)
	status, _, err := investigationHTTP(remote, "nornic", investigationRead, "synthetic-wrong-password-82361749")
	if err != nil || status != 401 {
		t.Fatalf("remote HTTP wrong-password control: status=%d error=%t", status, err != nil)
	}
	found, err := investigationBolt("bolt://127.0.0.1:"+rb, "nornic", investigationRead, neo4j.BasicAuth("admin", investigationPass, ""))
	if err != nil || !found {
		t.Fatalf("remote Bolt correct-password control: error=%v marker=%t", err, found)
	}
	_, err = investigationBolt("bolt://127.0.0.1:"+rb, "nornic", investigationRead, neo4j.BasicAuth("admin", "synthetic-wrong-password-82361749", ""))
	if err == nil {
		t.Fatal("remote Bolt accepted wrong password")
	}
	t.Log("real remote controls: correct HTTP/Bolt credentials return marker; wrong HTTP/Bolt credentials rejected")
	httpURI, httpWire := investigationHTTPProxy(t, remote)
	boltURI, boltWire := investigationBoltProxy(t, "127.0.0.1:"+rb)
	for _, entry := range []struct{ alias, uri string }{{"h", httpURI}, {"b", boltURI}} {
		create := "CREATE COMPOSITE DATABASE explicit_" + entry.alias + " ALIAS r FOR DATABASE nornic AT '" + entry.uri + "' USER admin PASSWORD '" + investigationPass + "' TYPE remote ACCESS read_write"
		investigationMustHTTP(t, local, "system", create, "", false)
		u, _ := url.Parse(entry.uri)
		u.User = url.UserPassword("admin", investigationPass)
		create = "CREATE COMPOSITE DATABASE uri_" + entry.alias + " ALIAS r FOR DATABASE nornic AT '" + u.String() + "' TYPE remote ACCESS read_write"
		investigationMustHTTP(t, local, "system", create, "", false)
	}
	if parser == "antlr" {
		coordinator.stop()
		restarted := investigationStart(t, binary, filepath.Join(dir, "coordinator"), lh, lb, false, parser)
		investigationWaitReady(t, restarted, local, "ANTLR coordinator restart not ready", "")
		t.Log("native public-Cypher metadata setup complete; coordinator and remote now use ANTLR for every runtime workflow")
	}
	for _, target := range []struct {
		label string
		wire  *investigationWire
	}{{"h", httpWire}, {"b", boltWire}} {
		for _, mode := range []string{"explicit", "uri"} {
			graph := mode + "_" + target.label + ".r"
			for _, ingress := range []string{"HTTP", "GraphQL", "Bolt"} {
				for _, ending := range []string{"commit", "rollback"} {
					name := ingress
					if ending == "rollback" {
						name += "_implicit_rollback"
					}
					t.Run(mode+"/remote_"+target.label+"/"+name, func(t *testing.T) {
						target.wire.reset()
						query := "USE " + graph + " " + investigationRead
						if ending == "rollback" {
							query = "USE " + graph + " " + investigationFailingRead
						}
						ok, failed, status, requestErr := investigationIngress(local, "bolt://127.0.0.1:"+lb, ingress, query)
						requests, correct, encrypted := target.wire.info()
						t.Logf("marker=%t http_status=%d transport_error=%t outgoing_requests=%d plaintext_password=%t encrypted_password=%t", ok, status, requestErr != nil, requests, correct, encrypted)
						for _, event := range fixtureowner.Snapshot(&target.wire.mu, &target.wire.events) {
							t.Log(event)
						}
						var neoErr *neo4j.Neo4jError
						if errors.As(requestErr, &neoErr) {
							t.Logf("Bolt ingress error code=%s", neoErr.Code)
						}
						if (ending == "commit" && (!ok || failed)) || (ending == "rollback" && !failed) || !correct || encrypted {
							t.Errorf("configured credential did not authenticate the full remote workflow")
						}
						// A failed statement rolls back on the participant. Successful
						// remote reads still release their session with an explicit rollback.
						if target.label == "h" && ending == "rollback" {
							investigationAssertHTTPWorkflow(t, target.wire, target.label, "statement failure")
							investigationAssertFailedHTTPTransactionClosed(t, remote, target.wire)
						} else {
							investigationAssertHTTPWorkflow(t, target.wire, target.label, "rollback")
						}
					})
				}
			}
			for _, ingress := range []string{"HTTP", "Bolt"} {
				for _, ending := range []string{"commit", "rollback"} {
					t.Run(mode+"/remote_"+target.label+"/explicit_"+ingress+"_"+ending, func(t *testing.T) {
						target.wire.reset()
						if ingress == "HTTP" {
							investigationHTTPTransaction(t, local, mode+"_"+target.label, "USE "+graph+" "+investigationRead, ending)
						} else {
							investigationBoltTransaction(t, "bolt://127.0.0.1:"+lb, mode+"_"+target.label, "USE "+graph+" "+investigationRead, ending)
						}
						requests, correct, encrypted := target.wire.info()
						t.Logf("explicit workflow: outgoing_requests=%d plaintext_password=%t encrypted_password=%t", requests, correct, encrypted)
						if !correct || encrypted {
							t.Error("explicit transaction credentials wrong")
						}
						investigationAssertHTTPWorkflow(t, target.wire, target.label, "rollback")
					})
				}
			}
			for _, ingress := range []string{"HTTP", "GraphQL", "Bolt"} {
				t.Run(mode+"/remote_"+target.label+"/write_"+ingress, func(t *testing.T) {
					id := mode + "_" + target.label + "_implicit_" + ingress
					target.wire.reset()
					statement := "USE " + graph + " CREATE (n:CredentialWriteProof {caseID: '" + id + "', marker: '" + investigationMarker + "'}) RETURN n.marker"
					ok, failed, status, err := investigationIngress(local, "bolt://127.0.0.1:"+lb, ingress, statement)
					if err != nil || failed || !ok {
						t.Fatalf("authenticated implicit write failed: status=%d marker=%t failed=%t error=%t", status, ok, failed, err != nil)
					}
					_, correct, encrypted := target.wire.info()
					if !correct || encrypted {
						t.Error("implicit write used incorrect credentials")
					}
					investigationAssertHTTPWorkflow(t, target.wire, target.label, "commit")
					investigationAssertRemoteWrite(t, remote, id, true)
				})
			}
			for _, ingress := range []string{"HTTP", "Bolt"} {
				for _, ending := range []string{"commit", "rollback"} {
					t.Run(mode+"/remote_"+target.label+"/write_explicit_"+ingress+"_"+ending, func(t *testing.T) {
						id := mode + "_" + target.label + "_explicit_" + ingress + "_" + ending
						statement := "USE " + graph + " CREATE (n:CredentialWriteProof {caseID: '" + id + "', marker: '" + investigationMarker + "'}) RETURN n.marker"
						target.wire.reset()
						if ingress == "HTTP" {
							investigationHTTPTransaction(t, local, mode+"_"+target.label, statement, ending)
						} else {
							investigationBoltTransaction(t, "bolt://127.0.0.1:"+lb, mode+"_"+target.label, statement, ending)
						}
						_, correct, encrypted := target.wire.info()
						if !correct || encrypted {
							t.Error("explicit write used incorrect credentials")
						}
						investigationAssertHTTPWorkflow(t, target.wire, target.label, ending)
						investigationAssertRemoteWrite(t, remote, id, ending == "commit")
					})
				}
			}

		}
		// Database-addressed constituent queries use the manager's runtime
		// resolver rather than the USE/Fabric catalog. Check the real marker.
		t.Run("direct_database/remote_"+target.label, func(t *testing.T) {
			target.wire.reset()
			investigationMustHTTP(t, local, "explicit_"+target.label+".r", investigationRead, "", true)
			requests, correct, encrypted := target.wire.info()
			t.Logf("direct constituent: outgoing_requests=%d plaintext_password=%t encrypted_password=%t", requests, correct, encrypted)
			if !correct || encrypted {
				t.Error("direct constituent credentials wrong")
			}
		})
	}
}

func investigationIngress(base, boltURI, ingress, query string) (bool, bool, int, error) {
	if ingress == "Bolt" {
		marker, err := investigationBolt(boltURI, "nornic", query, neo4j.NoAuth())
		return marker, err != nil, 0, err
	}
	var status int
	var data []byte
	var err error
	if ingress == "HTTP" {
		status, data, err = investigationHTTP(base, "nornic", query, "")
	} else {
		raw, _ := json.Marshal(map[string]string{"query": fmt.Sprintf("query { cypher(input: {statement: %q}) {columns rows rowCount} }", query)})
		response, requestErr := (&http.Client{Timeout: 8 * time.Second}).Post(base+"/graphql", "application/json", bytes.NewReader(raw))
		err = requestErr
		if err == nil {
			data, err = io.ReadAll(response.Body)
			response.Body.Close()
			status = response.StatusCode
		}
	}
	var body struct {
		Errors []json.RawMessage `json:"errors"`
	}
	if err == nil {
		err = json.Unmarshal(data, &body)
	}
	return bytes.Contains(data, []byte(investigationMarker)), len(body.Errors) > 0, status, err
}

func investigationAssertHTTPWorkflow(t *testing.T, wire *investigationWire, transport, ending string) {
	t.Helper()
	if transport != "h" {
		return
	}
	var opened, queried, ended bool
	for _, event := range fixtureowner.Snapshot(&wire.mu, &wire.events) {
		t.Log(event)
		if !strings.Contains(event, "auth=correct") || strings.Contains(event, "remote_status=401") {
			t.Error("remote workflow request did not retain its credentials")
		}
		if strings.HasPrefix(event, "POST /db/nornic/tx ") {
			opened = true
		}
		if strings.HasPrefix(event, "POST /db/nornic/tx/") && !strings.Contains(event, "/commit ") {
			queried = true
		}
		// Catalog preflight reads may use /tx/commit. Only this opened
		// transaction's ID-bearing terminal request proves its completion.
		transactionCommit := strings.HasPrefix(event, "POST /db/nornic/tx/") && !strings.HasPrefix(event, "POST /db/nornic/tx/commit ") && strings.Contains(event, "/commit ")
		if ending == "commit" && transactionCommit {
			ended = true
		}
		if ending == "rollback" && strings.HasPrefix(event, "DELETE ") {
			ended = true
		}
		if ending != "commit" && transactionCommit {
			t.Error("remote workflow unexpectedly sent COMMIT")
		}
	}
	if !opened || !queried || (ending != "statement failure" && !ended) {
		t.Error("remote workflow did not complete open, query and " + ending)
	}
}

// Probe the remote participant directly so the check cannot mask a missing
// coordinator request in the captured wire events.
func investigationAssertFailedHTTPTransactionClosed(t *testing.T, remote string, wire *investigationWire) {
	t.Helper()
	var path string
	for _, event := range fixtureowner.Snapshot(&wire.mu, &wire.events) {
		if strings.HasPrefix(event, "POST /db/nornic/tx/") && !strings.Contains(event, "/commit ") {
			path, _, _ = strings.Cut(strings.TrimPrefix(event, "POST "), " ")
		}
	}
	if path == "" {
		t.Fatal("no remote transaction statement to check")
	}

	req, err := http.NewRequestWithContext(t.Context(), http.MethodDelete, remote+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.SetBasicAuth("admin", investigationPass)
	client := &http.Client{Timeout: 10 * time.Second}
	response, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	var result struct {
		Errors []struct{ Code string } `json:"errors"`
	}
	if err := json.NewDecoder(response.Body).Decode(&result); err != nil {
		t.Fatal(err)
	}
	if response.StatusCode != http.StatusNotFound || len(result.Errors) != 1 ||
		result.Errors[0].Code != "Neo.ClientError.Transaction.TransactionNotFound" {
		t.Errorf("failed remote statement left a live transaction: HTTP %d, errors %v", response.StatusCode, result.Errors)
	}
}

func investigationHTTPTransaction(t *testing.T, base, db, statement, ending string) {
	t.Helper()
	request := func(method, target, statement string) []byte {
		t.Helper()
		var reader io.Reader
		if method != http.MethodDelete {
			statements := []map[string]string{}
			if statement != "" {
				statements = append(statements, map[string]string{"statement": statement})
			}
			raw, _ := json.Marshal(map[string]any{"statements": statements})
			reader = bytes.NewReader(raw)
		}
		req, err := http.NewRequest(method, target, reader)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		response, err := (&http.Client{Timeout: 8 * time.Second}).Do(req)
		if err != nil {
			t.Fatal("explicit HTTP request failed")
		}
		defer response.Body.Close()
		data, _ := io.ReadAll(response.Body)
		var decoded investigationResponse
		if json.Unmarshal(data, &decoded) != nil || response.StatusCode >= 400 || len(decoded.Errors) > 0 {
			t.Fatalf("explicit HTTP workflow failed: method=%s status=%d errors=%s", method, response.StatusCode, investigationDiagnostic(fmt.Sprint(decoded.Errors)))
		}
		return data
	}
	data := request(http.MethodPost, base+"/db/"+db+"/tx", "")
	var opened struct {
		Commit string `json:"commit"`
	}
	_ = json.Unmarshal(data, &opened)
	if opened.Commit == "" {
		t.Fatal("explicit HTTP transaction URL missing")
	}
	executeURL := strings.TrimSuffix(opened.Commit, "/commit")
	t.Cleanup(func() {
		req, _ := http.NewRequest(http.MethodDelete, executeURL, nil)
		response, err := (&http.Client{Timeout: 8 * time.Second}).Do(req)
		if err == nil {
			response.Body.Close()
		}
	})
	data = request(http.MethodPost, executeURL, statement)
	if !bytes.Contains(data, []byte(investigationMarker)) {
		t.Fatal("explicit HTTP query did not return real remote marker")
	}
	if ending == "commit" {
		request(http.MethodPost, opened.Commit, "")
	} else {
		request(http.MethodDelete, executeURL, "")
	}
}

func investigationBoltTransaction(t *testing.T, uri, db, statement, ending string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	driver, err := neo4j.NewDriverWithContext(uri, neo4j.NoAuth())
	if err != nil {
		t.Fatal(err)
	}
	defer driver.Close(context.Background())
	session := driver.NewSession(ctx, neo4j.SessionConfig{DatabaseName: db})
	defer session.Close(context.Background())
	tx, err := session.BeginTransaction(ctx)
	if err != nil {
		t.Fatal("Bolt BEGIN failed")
	}
	defer tx.Close(context.Background())
	result, err := tx.Run(ctx, statement, nil)
	if err != nil {
		t.Fatal("explicit Bolt query failed")
	}
	records, err := result.Collect(ctx)
	if err != nil || len(records) != 1 || len(records[0].Values) != 1 || records[0].Values[0] != investigationMarker {
		t.Fatal("explicit Bolt query did not return real remote marker")
	}
	if ending == "commit" {
		err = tx.Commit(ctx)
	} else {
		err = tx.Rollback(ctx)
	}
	if err != nil {
		t.Fatal("Bolt " + ending + " failed: " + investigationDiagnostic(err.Error()))
	}
}

// Read the authenticated remote independently after the coordinator's terminal
// operation: a returned write result alone does not establish commit/rollback.
func investigationAssertRemoteWrite(t *testing.T, remote, id string, committed bool) {
	t.Helper()
	status, data, err := investigationHTTP(remote, "nornic", "MATCH (n:CredentialWriteProof {caseID: '"+id+"'}) RETURN n.marker", investigationPass)
	var body investigationResponse
	parseErr := json.Unmarshal(data, &body)
	if err != nil || parseErr != nil || status != http.StatusOK || len(body.Errors) != 0 || len(body.Results) != 1 {
		t.Fatalf("remote durable-outcome read failed: status=%d transportError=%t parseError=%t results=%d errors=%d", status, err != nil, parseErr != nil, len(body.Results), len(body.Errors))
	}
	rows := body.Results[0].Data
	if !committed {
		if len(rows) != 0 {
			t.Fatalf("rolled-back remote write persisted %d rows", len(rows))
		}
		return
	}
	if len(rows) != 1 || len(rows[0].Row) != 1 || rows[0].Row[0] != investigationMarker {
		t.Fatalf("committed remote write missing or duplicated: rows=%d", len(rows))
	}
}
