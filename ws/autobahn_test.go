//go:build autobahn

package ws

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// The Autobahn suite checks RFC 6455 conformance. Run it with
// `make autobahn`, which needs Docker. Compression (12.*, 13.*) is not
// implemented and is excluded.
const autobahnImage = "crossbario/autobahn-testsuite:25.10.1@sha256:519915fb568b04c9383f70a1c405ae3ff44ab9e35835b085239c258b6fac3074"

var autobahnExcluded = []string{"12.*", "13.*"}

// echo returns every message on c until the connection ends. A server Conn
// answers the peer's close itself; a client Conn already has.
func echo(c *Conn) {
	defer c.Close()
	for {
		kind, data, err := c.ReadMessage()
		if closed, ok := errors.AsType[*CloseError](err); ok {
			if !c.client {
				c.writeClose(closed.Code, "", time.Now().Add(time.Second))
			}
			return
		}
		if err != nil {
			if code := failCode(err); code != 0 && !c.client {
				c.writeClose(code, "", time.Now().Add(time.Second))
			}
			return
		}
		if err := c.WriteMessage(kind, data); err != nil {
			return
		}
	}
}

func writeJSON(t *testing.T, path string, v any) {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
}

// checkReport fails the test for every case whose behavior is not OK,
// NON-STRICT or INFORMATIONAL.
func checkReport(t *testing.T, path string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var report map[string]map[string]struct{ Behavior, BehaviorClose string }
	if err := json.Unmarshal(data, &report); err != nil {
		t.Fatal(err)
	}
	counts := map[string]int{}
	for _, cases := range report {
		for id, result := range cases {
			counts[result.Behavior]++
			if result.Behavior == "NON-STRICT" {
				t.Logf("case %s is non-strict", id)
			}
			if !slices.Contains([]string{"OK", "NON-STRICT", "INFORMATIONAL"}, result.Behavior) ||
				!slices.Contains([]string{"OK", "INFORMATIONAL"}, result.BehaviorClose) {
				t.Errorf("case %s: behavior %s, close %s", id, result.Behavior, result.BehaviorClose)
			}
		}
	}
	t.Logf("results: %v", counts)
}

func TestAutobahnServer(t *testing.T) {
	ln, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		t.Fatal(err)
	}
	go http.Serve(ln, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := upgrade(w, r, http.Header{}, func(*http.Request) bool { return true }, 10*time.Second, 64<<20)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		echo(c)
	}))
	defer ln.Close()

	dir := t.TempDir()
	port := ln.Addr().(*net.TCPAddr).Port
	writeJSON(t, filepath.Join(dir, "fuzzingclient.json"), map[string]any{
		"outdir":        "/work/reports/servers",
		"servers":       []map[string]any{{"agent": "luminyra", "url": fmt.Sprintf("ws://host.docker.internal:%d", port)}},
		"cases":         []string{"*"},
		"exclude-cases": autobahnExcluded,
	})
	cmd := exec.Command("docker", "run", "--rm", "--platform", "linux/amd64",
		"--add-host", "host.docker.internal:host-gateway", "-v", dir+":/work", autobahnImage,
		"wstest", "-m", "fuzzingclient", "-s", "/work/fuzzingclient.json")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("wstest: %v\n%s", err, out)
	}
	checkReport(t, filepath.Join(dir, "reports", "servers", "index.json"))
}

func TestAutobahnClient(t *testing.T) {
	dir := t.TempDir()
	writeJSON(t, filepath.Join(dir, "fuzzingserver.json"), map[string]any{
		"url":           "ws://0.0.0.0:9001",
		"outdir":        "/work/reports/clients",
		"cases":         []string{"*"},
		"exclude-cases": autobahnExcluded,
	})
	out, err := exec.Command("docker", "run", "-d", "--rm", "--platform", "linux/amd64",
		"-p", "127.0.0.1::9001", "-v", dir+":/work", autobahnImage,
		"wstest", "-m", "fuzzingserver", "-s", "/work/fuzzingserver.json").Output()
	if err != nil {
		t.Fatalf("start wstest: %v", err)
	}
	id := strings.TrimSpace(string(out))
	defer exec.Command("docker", "stop", id).Run()
	out, err = exec.Command("docker", "port", id, "9001/tcp").Output()
	if err != nil {
		t.Fatal(err)
	}
	base := "ws://" + strings.TrimSpace(strings.Split(string(out), "\n")[0])

	ctx := t.Context()
	// wstest checks that the Host header names the port it listens on.
	dialer := &Dialer{MaxMessageBytes: 64 << 20, Header: http.Header{"Host": {"127.0.0.1:9001"}}}
	var count int
	for attempt := 0; ; attempt++ {
		c, _, err := dialer.Dial(ctx, base+"/getCaseCount")
		if err == nil {
			_, data, err := c.ReadMessage()
			c.Close()
			if count, err = strconv.Atoi(string(data)); err == nil {
				break
			}
		}
		if attempt == 60 {
			t.Fatalf("wstest did not start: %v", err)
		}
		time.Sleep(time.Second)
	}
	for i := 1; i <= count; i++ {
		c, _, err := dialer.Dial(ctx, fmt.Sprintf("%s/runCase?case=%d&agent=luminyra", base, i))
		if err != nil {
			t.Fatalf("case %d: %v", i, err)
		}
		echo(c)
	}
	c, _, err := dialer.Dial(ctx, base+"/updateReports?agent=luminyra")
	if err != nil {
		t.Fatal(err)
	}
	echo(c)
	report := filepath.Join(dir, "reports", "clients", "index.json")
	for attempt := 0; attempt < 30; attempt++ {
		if _, err := os.Stat(report); err == nil {
			break
		}
		time.Sleep(time.Second)
	}
	checkReport(t, report)
}
