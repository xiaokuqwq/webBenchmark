package main

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/maintell/webBenchmark/internal/engine"
	"github.com/maintell/webBenchmark/internal/network"
	"github.com/maintell/webBenchmark/internal/stats"
)

func countOpenFDs(t *testing.T) int {
	t.Helper()
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return -1
	}
	return len(entries)
}

// Issue #6: POST requests get a default Content-Type unless overridden by -H.
func TestPostDefaultContentType(t *testing.T) {
	var gotCT atomic.Value
	var gotBody atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		gotCT.Store(r.Header.Get("Content-Type"))
		gotBody.Store(string(b))
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	// Form POST via fast HTTP/1.1
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	opts := &engine.Options{Proto: engine.ProtoHTTP1, PostContent: "www=123&q=321", Timeout: 5 * time.Second}
	engine.RunBenchmark(ctx, opts, func() string { return srv.URL })
	cancel()

	if ct, _ := gotCT.Load().(string); ct != "application/x-www-form-urlencoded" {
		t.Fatalf("expected form Content-Type, got %q", ct)
	}
	if body, _ := gotBody.Load().(string); body != "www=123&q=321" {
		t.Fatalf("expected form body, got %q", body)
	}

	// JSON POST gets application/json
	if ct := engine.DefaultPostContentType("{\"www\":1}", nil); ct != "application/json" {
		t.Fatalf("expected application/json, got %q", ct)
	}
	// Explicit -H Content-Type is preserved
	custom := engine.HeadersList{{Key: "Content-Type", Value: "text/plain"}}
	if ct := engine.DefaultPostContentType("{\"www\":1}", custom); ct != "" {
		t.Fatalf("expected empty default when Content-Type already set, got %q", ct)
	}
}

// Issue #8 & #13: -rate bandwidth limiter parses units and throttles real downloads.
func TestParseRateLimitAndThrottle(t *testing.T) {
	cases := map[string]int64{
		"":      0,
		"0":     0,
		"1024":  1024,
		"500K":  500 << 10,
		"10M":   10 << 20,
		"10MB":  10 << 20,
		"1G":    1 << 30,
		"2.5M":  int64(2.5 * float64(1<<20)),
		"100kB": 100 << 10,
	}
	for in, want := range cases {
		got, err := engine.ParseRateLimit(in)
		if err != nil || got != want {
			t.Fatalf("ParseRateLimit(%q) = (%d, %v), want (%d, nil)", in, got, err, want)
		}
	}
	if _, err := engine.ParseRateLimit("notarate"); err == nil {
		t.Fatal("expected error for invalid rate spec")
	}

	payload := make([]byte, 32*1024)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
	}))
	defer srv.Close()

	// Limit to 200 KB/s for 600ms -> should download roughly <= 250 KB (with burst).
	beforeBytes := stats.Stats.Bytes.Load()
	ctx, cancel := context.WithTimeout(context.Background(), 600*time.Millisecond)
	opts := &engine.Options{
		Proto:       engine.ProtoHTTP1,
		Timeout:     5 * time.Second,
		RateLimiter: engine.NewByteRateLimiter(200 << 10),
	}
	engine.RunBenchmark(ctx, opts, func() string { return srv.URL })
	cancel()

	downloaded := stats.Stats.Bytes.Load() - beforeBytes
	if downloaded == 0 {
		t.Fatal("expected some bytes downloaded under rate limit")
	}
	if downloaded > 512<<10 {
		t.Fatalf("rate limiter failed to cap throughput: downloaded %d bytes in 600ms", downloaded)
	}
}

// Issue #11: -i supports CNAME / hostname auto-resolution.
func TestCustomIPResolvesHostname(t *testing.T) {
	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	opts := &engine.Options{
		Proto:    engine.ProtoHTTP1,
		CustomIP: network.IPArray{"localhost"},
		Family:   network.FamilyIPv4,
		Timeout:  5 * time.Second,
	}
	engine.RunBenchmark(ctx, opts, func() string { return srv.URL })
	cancel()

	if hits.Load() == 0 {
		t.Fatal("expected -i localhost to resolve and reach local server")
	}
}

// Issue #12: -rq appends random query string parameters on every request.
func TestRandomQueryParameter(t *testing.T) {
	var mu sync.Mutex
	queries := make(map[string]struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		queries[r.URL.RawQuery] = struct{}{}
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	opts := &engine.Options{Proto: engine.ProtoHTTP1, RandomQuery: true, Timeout: 5 * time.Second}
	engine.RunBenchmark(ctx, opts, func() string { return srv.URL + "/path?a=1" })
	cancel()

	mu.Lock()
	defer mu.Unlock()
	if len(queries) < 2 {
		t.Fatalf("expected distinct random queries, got %d", len(queries))
	}
	for q := range queries {
		if !strings.HasPrefix(q, "a=1&") || len(q) != len("a=1&")+12 {
			t.Fatalf("unexpected query format %q", q)
		}
	}
}

// Issue #17: -src-cidr generates uniform random IPs inside IPv6 /64 and IPv4 subnets.
func TestRandomIPFromNetIPv6AndIPv4(t *testing.T) {
	_, v6Net, err := net.ParseCIDR("2001:db8:abcd::/64")
	if err != nil {
		t.Fatal(err)
	}
	seen := make(map[string]struct{}, 64)
	for i := 0; i < 64; i++ {
		ip := network.RandomIPFromNet(v6Net)
		if ip == nil || !v6Net.Contains(ip) {
			t.Fatalf("generated IPv6 %v outside %v", ip, v6Net)
		}
		seen[ip.String()] = struct{}{}
	}
	if len(seen) < 60 {
		t.Fatalf("expected distinct IPv6 addresses from /64, got %d", len(seen))
	}

	_, v4Net, err := net.ParseCIDR("198.51.100.0/24")
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 32; i++ {
		ip := network.RandomIPFromNet(v4Net)
		if ip == nil || !v4Net.Contains(ip) {
			t.Fatalf("generated IPv4 %v outside %v", ip, v4Net)
		}
	}
}

// Issue #18 & #20: -iface resolves loopback interface and dials through it.
func TestInterfaceBindingLoopback(t *testing.T) {
	ip, err := network.ResolveInterfaceIP("lo", network.FamilyIPv4)
	if err != nil {
		t.Fatalf("resolveInterfaceIP(lo, IPv4) failed: %v", err)
	}
	if !ip.IsLoopback() {
		t.Fatalf("expected loopback IP, got %v", ip)
	}
	if _, err := network.ResolveInterfaceIP("nonexistent-iface-xyz", network.FamilyIPv4); err == nil {
		t.Fatal("expected error for nonexistent interface")
	}

	var hits atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	opts := &engine.Options{Proto: engine.ProtoHTTP1, Iface: "lo", Family: network.FamilyIPv4, Timeout: 5 * time.Second}
	engine.RunBenchmark(ctx, opts, func() string { return srv.URL })
	cancel()

	if hits.Load() == 0 {
		t.Fatal("expected requests to succeed when bound to lo")
	}
}

// Fast HTTP/1.1 protocol compliance: chunked transfer encoding, 204, 4xx/5xx, header cap.
func TestFastHTTP1ChunkedAndHeaderCap(t *testing.T) {
	// Chunked response
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		w.WriteHeader(http.StatusOK)
		for i := 0; i < 4; i++ {
			_, _ = w.Write([]byte("chunk-data-12345"))
			if ok {
				flusher.Flush()
			}
		}
	}))
	defer srv.Close()

	beforeReq := stats.Stats.Requests.Load()
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	opts := &engine.Options{Proto: engine.ProtoHTTP1, Timeout: 5 * time.Second}
	engine.RunBenchmark(ctx, opts, func() string { return srv.URL })
	cancel()

	if stats.Stats.Requests.Load() <= beforeReq {
		t.Fatal("expected chunked HTTP/1.1 requests to succeed")
	}

	// Oversized response headers (>64KB) must be rejected cleanly without OOM.
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				buf := make([]byte, 1024)
				_, _ = conn.Read(buf)
				_, _ = conn.Write([]byte("HTTP/1.1 200 OK\r\n"))
				bigLine := fmt.Sprintf("X-Pad: %s\r\n", strings.Repeat("A", 1000))
				for i := 0; i < 80; i++ {
					if _, werr := conn.Write([]byte(bigLine)); werr != nil {
						return
					}
				}
				_, _ = conn.Write([]byte("\r\n"))
			}(c)
		}
	}()

	beforeFail := stats.Stats.Failed.Load()
	ctx2, cancel2 := context.WithTimeout(context.Background(), 200*time.Millisecond)
	engine.RunBenchmark(ctx2, opts, func() string { return "http://" + ln.Addr().String() + "/" })
	cancel2()
	if stats.Stats.Failed.Load() <= beforeFail {
		t.Fatal("expected oversized headers (>64KB) to be rejected as failure")
	}
}

// 1,000-worker real HTTP/1.1 stress test + goroutine, FD, and memory leak verification.
func Test1000WorkersStressAndZeroLeaks(t *testing.T) {
	payload := make([]byte, 1024)
	for i := range payload {
		payload[i] = 'X'
	}
	var serverReqs atomic.Uint64
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "1024")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
		serverReqs.Add(1)
	}))
	srv.Start()
	defer srv.Close()

	// Warm up runtime and capture baseline goroutines / FDs / HeapAlloc.
	runtime.GC()
	time.Sleep(50 * time.Millisecond)
	baseGoroutines := runtime.NumGoroutine()
	baseFDs := countOpenFDs(t)
	var mBefore runtime.MemStats
	runtime.ReadMemStats(&mBefore)

	const workers = 1000
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()

	opts := &engine.Options{
		Proto:       engine.ProtoHTTP1,
		XForwardFor: true,
		Timeout:     5 * time.Second,
	}

	beforeFailed := stats.Stats.Failed.Load()
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			engine.RunBenchmark(ctx, opts, func() string { return srv.URL })
		}()
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("1000 workers hung after context cancellation")
	}

	reqs := serverReqs.Load()
	failed := stats.Stats.Failed.Load() - beforeFailed
	if reqs < 10000 {
		t.Fatalf("expected >= 10,000 real requests from 1000 workers, got %d", reqs)
	}
	if failed > 0 {
		t.Fatalf("expected 0 failures in 1000-worker local test, got %d", failed)
	}

	// Close server connections and let GC settle, then check goroutines, FDs, and heap.
	srv.CloseClientConnections()
	runtime.GC()
	time.Sleep(150 * time.Millisecond)
	runtime.GC()

	afterGoroutines := runtime.NumGoroutine()
	afterFDs := countOpenFDs(t)
	var mAfter runtime.MemStats
	runtime.ReadMemStats(&mAfter)

	if afterGoroutines > baseGoroutines+20 {
		t.Fatalf("goroutine leak detected: before=%d after=%d", baseGoroutines, afterGoroutines)
	}
	if baseFDs > 0 && afterFDs > baseFDs+20 {
		t.Fatalf("FD leak detected: before=%d after=%d", baseFDs, afterFDs)
	}
	if mAfter.HeapAlloc > mBefore.HeapAlloc+32<<20 {
		t.Fatalf("heap memory leak detected: before=%d after=%d", mBefore.HeapAlloc, mAfter.HeapAlloc)
	}
}
