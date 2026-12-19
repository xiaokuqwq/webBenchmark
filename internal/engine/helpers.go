package engine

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
	LetterBytes   = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
	letterIdxBits = 6                    // 6 bits to represent a letter index
	letterIdxMask = 1<<letterIdxBits - 1 // All 1-bits, as many as letterIdxBits
	letterIdxMax  = 63 / letterIdxBits   // # of letter indices fitting in 63 bits
)

type Header struct {
	Key, Value string
}

type HeadersList []Header

func (h *HeadersList) String() string {
	if h == nil {
		return ""
	}
	parts := make([]string, 0, len(*h))
	for _, head := range *h {
		parts = append(parts, head.Key+": "+head.Value)
	}
	return strings.Join(parts, ", ")
}

func (h *HeadersList) HasContentType() bool {
	if h == nil {
		return false
	}
	for _, head := range *h {
		if strings.EqualFold(head.Key, "Content-Type") {
			return true
		}
	}
	return false
}

// Set parses -H 'Key:Value' and returns an error on malformed headers.
func (h *HeadersList) Set(value string) error {
	res := strings.SplitN(value, ":", 2)
	if len(res) != 2 {
		return fmt.Errorf("want 'Key:Value', got %q", value)
	}
	key := strings.TrimSpace(res[0])
	if key == "" {
		return fmt.Errorf("header name is empty in %q", value)
	}
	*h = append(*h, Header{Key: key, Value: strings.TrimSpace(res[1])})
	return nil
}

// AppendRandLetters appends n random ASCII letters to dst without allocating
// when dst has sufficient capacity. Uses lock-free math/rand/v2.
func AppendRandLetters(dst []byte, n int) []byte {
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
		if idx := int(cache & letterIdxMask); idx < len(LetterBytes) {
			b[i] = LetterBytes[idx]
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
		out := AppendRandLetters(stack[:0], n)
		return string(out)
	}
	b := make([]byte, 0, n)
	return string(AppendRandLetters(b, n))
}

// RandomCount recognizes "Random<N>" placeholders.
func RandomCount(s string) (int, bool) {
	if !strings.HasPrefix(s, "Random") {
		return 0, false
	}
	n, err := strconv.Atoi(strings.TrimPrefix(s, "Random"))
	if err != nil || n < 0 {
		return 0, false
	}
	return n, true
}

// DefaultPostContentType picks a sensible Content-Type for POST requests when
// the user did not specify one via -H (fixes #6 so form/JSON backends parse POST bodies).
func DefaultPostContentType(body string, list HeadersList) string {
	if list.HasContentType() {
		return ""
	}
	trimmed := strings.TrimSpace(body)
	if len(trimmed) > 0 && (trimmed[0] == '{' || trimmed[0] == '[') {
		return "application/json"
	}
	return "application/x-www-form-urlencoded"
}

// WithRandomQuery appends a random query parameter to rawURL (fixes #12).
func WithRandomQuery(rawURL string) string {
	var buf [128]byte
	dst := append(buf[:0], rawURL...)
	if strings.IndexByte(rawURL, '?') >= 0 {
		dst = append(dst, '&')
	} else {
		dst = append(dst, '?')
	}
	dst = AppendRandLetters(dst, 12)
	return string(dst)
}

// ParseRateLimit parses a human-readable bandwidth limit in bytes/sec (e.g. "10M", "500K", "1GB", "1048576").
// Returns 0 for empty or "0" (unlimited). Fixes #8 and #13.
func ParseRateLimit(spec string) (int64, error) {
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

// ByteRateLimiter is a lightweight token-bucket bandwidth limiter shared across workers.
type ByteRateLimiter struct {
	mu     sync.Mutex
	rate   float64 // bytes per second
	burst  float64
	tokens float64
	last   time.Time
}

func NewByteRateLimiter(bytesPerSec int64) *ByteRateLimiter {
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
	return &ByteRateLimiter{
		rate:   float64(bytesPerSec),
		burst:  burst,
		tokens: burst,
		last:   time.Now(),
	}
}

// Wait blocks until n bytes are permitted or ctx is canceled.
func (l *ByteRateLimiter) Wait(ctx context.Context, n int) error {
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
