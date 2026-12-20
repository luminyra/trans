package ws

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/exec"
	"runtime"
	"runtime/pprof"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestIdleMemory measures the server's memory per idle connection: an
// Upgrade handler that blocks in ReadMessage, as a server holding many
// long-lived connections does. The clients run in a child process so that
// their memory does not count. Run with -v to see the numbers and
// WS_IDLE_CONNS to change the count; WS_MEMPROFILE names a file for a heap
// profile of the idle connections.
func TestIdleMemory(t *testing.T) {
	n := 500
	if v, err := strconv.Atoi(os.Getenv("WS_IDLE_CONNS")); err == nil {
		n = v
	}
	s := &Server{PingInterval: -1, Logger: slog.New(slog.DiscardHandler)}
	ready := make(chan struct{}, n)
	srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := s.Upgrade(w, r)
		if err != nil {
			return
		}
		defer conn.Close()
		ready <- struct{}{}
		for {
			if _, _, err := conn.ReadMessage(); err != nil {
				return
			}
		}
	})}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go srv.Serve(ln)
	defer srv.Close()

	heap0, stack0 := memInUse()
	cmd := exec.Command(os.Args[0], "-test.run=^TestHelperIdleClients$")
	cmd.Env = append(os.Environ(), "WS_IDLE_ADDR=ws://"+ln.Addr().String()+"/", "WS_IDLE_N="+strconv.Itoa(n))
	stdin, _ := cmd.StdinPipe()
	stdout, _ := cmd.StdoutPipe()
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		s.Shutdown(ctx)
		stdin.Close()
		cmd.Wait()
	}()
	line, err := bufio.NewReader(stdout).ReadString('\n')
	if err != nil || line != "ready\n" {
		t.Fatalf("client: %q %v", line, err)
	}
	for range n {
		<-ready
	}
	waitReading(t, n)
	heap1, stack1 := memInUse()
	if path := os.Getenv("WS_MEMPROFILE"); path != "" {
		f, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		pprof.WriteHeapProfile(f)
		f.Close()
	}
	heap, stack := (int64(heap1)-int64(heap0))/int64(n), (int64(stack1)-int64(stack0))/int64(n)
	t.Logf("about %d bytes per idle connection (heap %d, stack %d) over %d connections", heap+stack, heap, stack, n)
	if heap+stack > 64<<10 {
		t.Errorf("%d bytes per idle connection", heap+stack)
	}
}

// waitReading waits until n goroutines are blocked reading in ReadMessage,
// as the idle handlers are once they have started.
func waitReading(t *testing.T, n int) {
	t.Helper()
	var stacks bytes.Buffer
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(5 * time.Millisecond) {
		stacks.Reset()
		if err := pprof.Lookup("goroutine").WriteTo(&stacks, 2); err != nil {
			t.Fatal(err)
		}
		reading := 0
		for g := range strings.SplitSeq(stacks.String(), "\n\n") {
			if strings.Contains(g, "[IO wait") && strings.Contains(g, ").ReadMessage(") {
				reading++
			}
		}
		if reading >= n {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d of %d handlers reading", reading, n)
		}
	}
}

// memInUse returns the heap and stack memory in use after garbage collection.
func memInUse() (heap, stack uint64) {
	var m runtime.MemStats
	for range 3 {
		runtime.GC()
	}
	runtime.ReadMemStats(&m)
	return m.HeapInuse, m.StackInuse
}

// TestHelperIdleClients is the client process of TestIdleMemory.
func TestHelperIdleClients(t *testing.T) {
	addr := os.Getenv("WS_IDLE_ADDR")
	if addr == "" {
		t.Skip("client process of TestIdleMemory")
	}
	n, _ := strconv.Atoi(os.Getenv("WS_IDLE_N"))
	conns := make([]*Conn, 0, n)
	for range n {
		conn, _, err := new(Dialer).Dial(t.Context(), addr)
		if err != nil {
			t.Fatal(err)
		}
		conns = append(conns, conn)
	}
	fmt.Println("ready")
	var b [1]byte
	os.Stdin.Read(b[:]) // until the parent closes stdin
	runtime.KeepAlive(conns)
}
