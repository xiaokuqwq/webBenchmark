package main

import (
	"context"
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	letterBytes   = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
	letterIdxBits = 6                    // 6 bits to represent a letter index
	letterIdxMask = 1<<letterIdxBits - 1 // All 1-bits, as many as letterIdxBits
	letterIdxMax  = 63 / letterIdxBits   // # of letter indices fitting in 63 bits
)

type header struct {
	key, value string
}

type headersList []header

func (h *headersList) String() string {
	if h == nil {
		return ""
	}
	parts := make([]string, 0, len(*h))
	for _, head := range *h {
		parts = append(parts, head.key+": "+head.value)
	}
	return strings.Join(parts, ", ")
}

func (h *headersList) HasContentType() bool {
	if h == nil {
		return false
	}
	for _, head := range *h {
		if strings.EqualFold(head.key, "Content-Type") {
			return true
		}
	}
	return false
}

// Set parses -H 'Key:Value' and returns an error on malformed headers.
func (h *headersList) Set(value string) error {
	res := strings.SplitN(value, ":", 2)
	if len(res) != 2 {
		return fmt.Errorf("want 'Key:Value', got %q", value)
	}
	key := strings.TrimSpace(res[0])
	if key == "" {
		return fmt.Errorf("header name is empty in %q", value)
	}
	*h = append(*h, header{key: key, value: strings.TrimSpace(res[1])})
	return nil
}

type ipArray []string

func (i *ipArray) String() string {
	if i == nil {
		return ""
	}
	return strings.Join(*i, ",")
}

func (i *ipArray) Set(value string) error {
	v := strings.TrimSpace(value)
	if v == "" {
		return fmt.Errorf("empty address")
	}
	*i = append(*i, v)
	return nil
}

// appendRandLetters appends n random ASCII letters to dst without allocating
// when dst has sufficient capacity. Uses lock-free math/rand/v2.
func appendRandLetters(dst []byte, n int) []byte {
	if n <= 0 {
		return dst
	}
	start := len(dst)
	dst = append(dst, make([]byte, n)...)
	b := dst[start:]
	for i, cache, remain := n-1, rand.Uint64(), letterIdxMax; i >= 0; {
		if remain == 0 {
			cache, remain = rand.Uint64(), letterIdxMax
		}
		if idx := int(cache & letterIdxMask); idx < len(letterBytes) {
			b[i] = letterBytes[idx]
			i--
		}
		cache >>= letterIdxBits
		remain--
	}
	return dst
}

// RandStringBytesMaskImpr returns n random letters; returns "" when n <= 0.
func RandStringBytesMaskImpr(n int) string {
	if n <= 0 {
		return ""
	}
	if n <= 64 {
		var stack [64]byte
		out := appendRandLetters(stack[:0], n)
		return string(out)
	}
	b := make([]byte, 0, n)
	return string(appendRandLetters(b, n))
}

// randomCount recognizes "Random<N>" placeholders.
func randomCount(s string) (int, bool) {
	if !strings.HasPrefix(s, "Random") {
		return 0, false
	}
	n, err := strconv.Atoi(strings.TrimPrefix(s, "Random"))
	if err != nil || n < 0 {
		return 0, false
	}
	return n, true
}

// randIntn is a defensive wrapper around math/rand/v2.IntN (lock-free).
func randIntn(n int) int {
	if n <= 0 {
		return 0
	}
	return rand.IntN(n)
}

// appendIPv4 formats a packed uint32 IPv4 address into dst with zero allocations.
func appendIPv4(dst []byte, v uint32) []byte {
	dst = strconv.AppendUint(dst, uint64(byte(v>>24)), 10)
	dst = append(dst, '.')
	dst = strconv.AppendUint(dst, uint64(byte(v>>16)), 10)
	dst = append(dst, '.')
	dst = strconv.AppendUint(dst, uint64(byte(v>>8)), 10)
	dst = append(dst, '.')
	dst = strconv.AppendUint(dst, uint64(byte(v)), 10)
	return dst
}

func generateRandomIPAddress() string {
	var buf [15]byte
	return string(appendIPv4(buf[:0], rand.Uint32()))
}

// defaultPostContentType picks a sensible Content-Type for POST requests when
// the user did not specify one via -H (fixes #6 so form/JSON backends parse POST bodies).
func defaultPostContentType(body string, list headersList) string {
	if list.HasContentType() {
		return ""
	}
	trimmed := strings.TrimSpace(body)
	if len(trimmed) > 0 && (trimmed[0] == '{' || trimmed[0] == '[') {
		return "application/json"
	}
	return "application/x-www-form-urlencoded"
}

// withRandomQuery appends a random query parameter to rawURL (fixes #12).
func withRandomQuery(rawURL string) string {
	var buf [128]byte
	dst := append(buf[:0], rawURL...)
	if strings.IndexByte(rawURL, '?') >= 0 {
		dst = append(dst, '&')
	} else {
		dst = append(dst, '?')
	}
	dst = appendRandLetters(dst, 12)
	return string(dst)
}

// parseRateLimit parses a human-readable bandwidth limit in bytes/sec (e.g. "10M", "500K", "1GB", "1048576").
// Returns 0 for empty or "0" (unlimited). Fixes #8 and #13.
func parseRateLimit(spec string) (int64, error) {
	s := strings.TrimSpace(strings.ToUpper(spec))
	if s == "" || s == "0" {
		return 0, nil
	}
	s = strings.TrimSuffix(s, "/S")
	s = strings.TrimSuffix(s, "B")
	mult := int64(1)
	switch {
	case strings.HasSuffix(s, "K"):
		mult = 1 << 10
		s = strings.TrimSuffix(s, "K")
	case strings.HasSuffix(s, "M"):
		mult = 1 << 20
		s = strings.TrimSuffix(s, "M")
	case strings.HasSuffix(s, "G"):
		mult = 1 << 30
		s = strings.TrimSuffix(s, "G")
	}
	val, err := strconv.ParseFloat(strings.TrimSpace(s), 64)
	if err != nil || val < 0 {
		return 0, fmt.Errorf("invalid rate limit %q (want e.g. 500K, 10M, 1G)", spec)
	}
	if val == 0 {
		return 0, nil
	}
	return int64(val * float64(mult)), nil
}

// byteRateLimiter is a lightweight token-bucket bandwidth limiter shared across workers.
type byteRateLimiter struct {
	mu     sync.Mutex
	rate   float64 // bytes per second
	burst  float64
	tokens float64
	last   time.Time
}

func newByteRateLimiter(bytesPerSec int64) *byteRateLimiter {
	if bytesPerSec <= 0 {
		return nil
	}
	burst := float64(bytesPerSec) / 10
	if burst < 32*1024 {
		burst = 32 * 1024
	}
	if burst > float64(bytesPerSec) {
		burst = float64(bytesPerSec)
	}
	return &byteRateLimiter{
		rate:   float64(bytesPerSec),
		burst:  burst,
		tokens: burst,
		last:   time.Now(),
	}
}

// Wait blocks until n bytes are permitted or ctx is canceled.
func (l *byteRateLimiter) Wait(ctx context.Context, n int) error {
	if l == nil || n <= 0 {
		return nil
	}
	l.mu.Lock()
	now := time.Now()
	elapsed := now.Sub(l.last).Seconds()
	if elapsed > 0 {
		l.tokens += elapsed * l.rate
		if l.tokens > l.burst {
			l.tokens = l.burst
		}
		l.last = now
	}
	l.tokens -= float64(n)
	deficit := -l.tokens
	l.mu.Unlock()

	if deficit <= 0 {
		return nil
	}
	wait := time.Duration(deficit / l.rate * float64(time.Second))
	if wait <= 0 {
		return nil
	}
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
