package engine

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/maintell/webBenchmark/internal/network"
	"github.com/maintell/webBenchmark/internal/stats"
)

const (
	fastReadBufSize        = 8 * 1024
	fastDrainBufSize       = 16 * 1024
	maxResponseHeaderBytes = 64 * 1024
	maxChunkLineBytes      = 4 * 1024
	maxRetainedReqBuf      = 64 * 1024
	deadlineRefreshStep    = 100 * time.Millisecond
)

var (
	bufioReaderPool = sync.Pool{
		New: func() any { return bufio.NewReaderSize(nil, fastReadBufSize) },
	}
	drainBufPool = sync.Pool{
		New: func() any {
			b := make([]byte, fastDrainBufSize)
			return &b
		},
	}
)

type parsedTarget struct {
	raw        string
	scheme     string
	hostHeader string // host[:port] for Host header
	dialAddr   string // host:port for DialContext
	serverName string // bare hostname for TLS SNI
	requestURI string // /path?query
	hasQuery   bool
	isTLS      bool
}

func parseTargetURL(raw string) (*parsedTarget, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, err
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("unsupported scheme %q", u.Scheme)
	}
	if u.Host == "" {
		return nil, fmt.Errorf("empty host in %q", raw)
	}
	isTLS := u.Scheme == "https"
	port := u.Port()
	hostname := u.Hostname()
	if port == "" {
		if isTLS {
			port = "443"
		} else {
			port = "80"
		}
	}
	reqURI := u.RequestURI()
	if reqURI == "" {
		reqURI = "/"
	}
	return &parsedTarget{
		raw:        raw,
		scheme:     u.Scheme,
		hostHeader: u.Host,
		dialAddr:   net.JoinHostPort(hostname, port),
		serverName: hostname,
		requestURI: reqURI,
		hasQuery:   strings.IndexByte(reqURI, '?') >= 0,
		isTLS:      isTLS,
	}, nil
}

type fastHTTP1Conn struct {
	conn         net.Conn
	br           *bufio.Reader
	stopCancel   func() bool
	targetAddr   string
	isTLS        bool
	lastDeadline int64 // monotonic ns from guardEpoch
}

func (fc *fastHTTP1Conn) refreshDeadline(timeout time.Duration) {
	if timeout <= 0 || fc.conn == nil {
		return
	}
	now := monoNow()
	if now-fc.lastDeadline >= int64(deadlineRefreshStep) {
		_ = fc.conn.SetDeadline(time.Now().Add(timeout))
		fc.lastDeadline = now
	}
}

func (fc *fastHTTP1Conn) close() {
	if fc.stopCancel != nil {
		fc.stopCancel()
		fc.stopCancel = nil
	}
	if fc.conn != nil {
		_ = fc.conn.Close()
		fc.conn = nil
	}
	if fc.br != nil {
		fc.br.Reset(nil)
		bufioReaderPool.Put(fc.br)
		fc.br = nil
	}
}

// runFastHTTP1Worker executes real HTTP/1.1 keep-alive requests with zero steady-state
// heap allocations, pooled buffers, lazy socket read deadlines, and immediate cancellation.
func runFastHTTP1Worker(ctx context.Context, opts *Options, target func() string) {
	dialFn := network.NewDialerWithConfig(opts.dialConfig())
	var fc fastHTTP1Conn
	defer fc.close()

	reqBuf := make([]byte, 0, 2048)
	drainPtr := drainBufPool.Get().(*[]byte)
	drainBuf := *drainPtr
	defer drainBufPool.Put(drainPtr)

	var cached *parsedTarget
	var lastRaw string

	for {
		if ctx.Err() != nil {
			return
		}

		current := target()
		if current == "" {
			if !waitOrDone(ctx, 100*time.Millisecond) {
				return
			}
			continue
		}

		if current != lastRaw || cached == nil {
			p, err := parseTargetURL(current)
			if err != nil {
				stats.Stats.RecordFailure(err, ctx)
				stats.ReportError(err)
				if !waitOrDone(ctx, 10*time.Millisecond) {
					return
				}
				continue
			}
			if cached != nil && (cached.dialAddr != p.dialAddr || cached.isTLS != p.isTLS) {
				fc.close()
			}
			cached = p
			lastRaw = current
		}

		if !opts.Gate.Acquire() {
			return
		}

		reqBuf = buildHTTP1Request(reqBuf[:0], cached, opts)
		ok := fastDoOne(ctx, &fc, dialFn, cached, opts, reqBuf, drainBuf)

		opts.Gate.Release()

		if cap(reqBuf) > maxRetainedReqBuf {
			reqBuf = make([]byte, 0, 2048)
		}

		if !ok {
			if !waitOrDone(ctx, 10*time.Millisecond) {
				return
			}
		}
	}
}

// buildHTTP1Request serializes a real HTTP/1.1 request into dst with zero allocations.
func buildHTTP1Request(dst []byte, pt *parsedTarget, opts *Options) []byte {
	isPost := opts.RandomPost || len(opts.PostContent) > 0
	if isPost {
		dst = append(dst, "POST "...)
	} else {
		dst = append(dst, "GET "...)
	}
	dst = append(dst, pt.requestURI...)
	if opts.RandomQuery {
		if pt.hasQuery {
			dst = append(dst, '&')
		} else {
			dst = append(dst, '?')
		}
		dst = AppendRandLetters(dst, 12)
	}
	dst = append(dst, " HTTP/1.1\r\nHost: "...)
	dst = append(dst, pt.hostHeader...)
	dst = append(dst, "\r\nUser-Agent: "...)
	dst = append(dst, randomUserAgent()...)
	dst = append(dst, "\r\nCookie: "...)
	dst = AppendRandLetters(dst, 12)
	dst = append(dst, "\r\nReferer: "...)
	if opts.Referer != "" {
		dst = append(dst, opts.Referer...)
	} else {
		dst = append(dst, pt.raw...)
	}
	dst = append(dst, "\r\n"...)

	if opts.ProxySpoof {
		var ipBuf [15]byte
		ip := network.AppendRandomForwardedIP(ipBuf[:0])
		spoofAnnounce.Do(func() {
			fmt.Fprintf(os.Stderr, "spoof: every proxy header carries a forged client address (first: %s)\n", ip)
		})
		for _, name := range ProxyHeaderNames {
			dst = append(dst, name...)
			dst = append(dst, ": "...)
			dst = append(dst, ip...)
			dst = append(dst, "\r\n"...)
		}
		dst = append(dst, "Forwarded: for="...)
		dst = append(dst, ip...)
		dst = append(dst, ";proto="...)
		dst = append(dst, pt.scheme...)
		dst = append(dst, "\r\nX-Forwarded-Proto: "...)
		dst = append(dst, pt.scheme...)
		dst = append(dst, "\r\nX-Forwarded-Host: "...)
		dst = append(dst, pt.hostHeader...)
		dst = append(dst, "\r\nX-Original-Host: "...)
		dst = append(dst, pt.hostHeader...)
		dst = append(dst, "\r\n"...)
	} else if opts.XForwardFor {
		var ipBuf [15]byte
		ip := network.AppendRandomForwardedIP(ipBuf[:0])
		dst = append(dst, "X-Forwarded-For: "...)
		dst = append(dst, ip...)
		dst = append(dst, "\r\nX-Real-IP: "...)
		dst = append(dst, ip...)
		dst = append(dst, "\r\n"...)
	}

	for _, head := range opts.Headers {
		if n, ok := RandomCount(head.Key); ok {
			dst = AppendRandLetters(dst, n)
		} else {
			dst = append(dst, head.Key...)
		}
		dst = append(dst, ": "...)
		if n, ok := RandomCount(head.Value); ok {
			dst = AppendRandLetters(dst, n)
		} else {
			dst = append(dst, head.Value...)
		}
		dst = append(dst, "\r\n"...)
	}

	if opts.NoReuse {
		dst = append(dst, "Connection: close\r\n"...)
	} else {
		dst = append(dst, "Connection: keep-alive\r\n"...)
	}

	if isPost {
		var bodyLen int
		var bodySample string
		if opts.RandomPost {
			bodyLen = opts.RandomSize
		} else {
			bodyLen = len(opts.PostContent)
			bodySample = opts.PostContent
		}
		if ct := DefaultPostContentType(bodySample, opts.Headers); ct != "" {
			dst = append(dst, "Content-Type: "...)
			dst = append(dst, ct...)
			dst = append(dst, "\r\n"...)
		}
		dst = append(dst, "Content-Length: "...)
		dst = strconv.AppendInt(dst, int64(bodyLen), 10)
		dst = append(dst, "\r\n\r\n"...)
		if opts.RandomPost {
			dst = AppendRandLetters(dst, opts.RandomSize)
		} else {
			dst = append(dst, opts.PostContent...)
		}
	} else {
		dst = append(dst, "\r\n"...)
	}
	return dst
}

func fastDialConn(ctx context.Context, fc *fastHTTP1Conn, dialFn func(context.Context, string, string) (net.Conn, error), pt *parsedTarget, opts *Options) error {
	dialCtx := ctx
	var cancel context.CancelFunc
	if opts.Timeout > 0 {
		dialCtx, cancel = context.WithTimeout(ctx, opts.Timeout)
		defer cancel()
	}
	rawConn, err := dialFn(dialCtx, "tcp", pt.dialAddr)
	if err != nil {
		return err
	}
	var conn net.Conn = rawConn
	if pt.isTLS {
		tlsConn := tls.Client(rawConn, clientTLSConfig(pt.serverName, []string{"http/1.1"}))
		if err := tlsConn.HandshakeContext(dialCtx); err != nil {
			_ = rawConn.Close()
			return err
		}
		conn = tlsConn
	}
	br := bufioReaderPool.Get().(*bufio.Reader)
	br.Reset(conn)
	fc.conn = conn
	fc.br = br
	fc.targetAddr = pt.dialAddr
	fc.isTLS = pt.isTLS
	fc.lastDeadline = 0
	fc.stopCancel = context.AfterFunc(ctx, func() {
		_ = conn.Close()
	})
	return nil
}

func fastDoOne(
	ctx context.Context,
	fc *fastHTTP1Conn,
	dialFn func(context.Context, string, string) (net.Conn, error),
	pt *parsedTarget,
	opts *Options,
	reqBytes []byte,
	drainBuf []byte,
) bool {
	reused := fc.conn != nil
	if !reused {
		if err := fastDialConn(ctx, fc, dialFn, pt, opts); err != nil {
			if ctx.Err() != nil {
				return false
			}
			stats.Stats.RecordFailure(err, ctx)
			stats.ReportError(err)
			return false
		}
	}

	fc.refreshDeadline(opts.Timeout)
	if _, err := fc.conn.Write(reqBytes); err != nil {
		fc.close()
		if ctx.Err() != nil {
			return false
		}
		// Retry once on a fresh connection if a reused keep-alive socket was closed by peer.
		if reused {
			return fastDoOne(ctx, fc, dialFn, pt, opts, reqBytes, drainBuf)
		}
		stats.Stats.RecordFailure(err, ctx)
		stats.ReportError(err)
		return false
	}

	statusCode, closeConn, err := readHTTP1Response(ctx, fc, opts, drainBuf)
	if err != nil {
		fc.close()
		if ctx.Err() != nil {
			return false
		}
		// If peer closed an idle keep-alive connection before sending headers, reconnect once.
		if reused && errors.Is(err, io.EOF) {
			return fastDoOne(ctx, fc, dialFn, pt, opts, reqBytes, drainBuf)
		}
		stats.Stats.RecordFailure(err, ctx)
		stats.ReportError(err)
		return false
	}

	if closeConn || opts.NoReuse {
		fc.close()
	}

	if statusCode < http.StatusOK {
		err := fmt.Errorf("got informational status %d instead of a final response", statusCode)
		stats.Stats.RecordFailure(err, ctx)
		stats.ReportError(err)
		return false
	}
	if statusCode >= http.StatusBadRequest {
		stats.Stats.RecordStatusCode()
		stats.ReportError(fmt.Errorf("target answered %d %s", statusCode, http.StatusText(statusCode)))
		return false
	}

	stats.Stats.Requests.Add(1)
	return true
}

func readHTTP1Response(ctx context.Context, fc *fastHTTP1Conn, opts *Options, drainBuf []byte) (statusCode int, closeConn bool, err error) {
	br := fc.br
	timeout := opts.Timeout
	refreshDeadline := func() { fc.refreshDeadline(timeout) }
	refreshDeadline()

	// Read status line: "HTTP/1.1 200 OK\r\n"
	line, err := readBoundedLine(br, maxChunkLineBytes)
	if err != nil {
		return 0, true, err
	}
	statusCode, protoMinor, ok := parseStatusLine(line)
	if !ok {
		return 0, true, fmt.Errorf("malformed HTTP status line: %q", stats.ShortText(string(line), 64))
	}
	closeConn = protoMinor == 0 // HTTP/1.0 defaults to close

	contentLength := int64(-1)
	chunked := false
	headerBytes := len(line)

	for {
		line, err = readBoundedLine(br, maxChunkLineBytes)
		if err != nil {
			return 0, true, err
		}
		headerBytes += len(line)
		if headerBytes > maxResponseHeaderBytes {
			return 0, true, fmt.Errorf("response headers exceed %d bytes", maxResponseHeaderBytes)
		}
		if len(line) == 0 {
			break
		}
		colon := bytes.IndexByte(line, ':')
		if colon <= 0 {
			continue
		}
		name := line[:colon]
		val := bytes.TrimSpace(line[colon+1:])
		switch len(name) {
		case 10: // Connection
			if asciiEqualFold(name, "connection") {
				if asciiContainsFold(val, "close") {
					closeConn = true
				} else if asciiContainsFold(val, "keep-alive") {
					closeConn = false
				}
			}
		case 14: // Content-Length
			if asciiEqualFold(name, "content-length") {
				if cl, parseErr := parseDecimalInt64(val); parseErr == nil && cl >= 0 {
					contentLength = cl
				}
			}
		case 17: // Transfer-Encoding
			if asciiEqualFold(name, "transfer-encoding") && asciiContainsFold(val, "chunked") {
				chunked = true
			}
		}
	}

	// 1xx, 204, 304 carry no message body per RFC 9112.
	if statusCode < 200 || statusCode == 204 || statusCode == 304 {
		return statusCode, closeConn, nil
	}

	if chunked {
		if err := drainChunkedBody(ctx, br, drainBuf, opts.RateLimiter, refreshDeadline); err != nil {
			return statusCode, true, err
		}
		return statusCode, closeConn, nil
	}

	if contentLength >= 0 {
		rem := contentLength
		for rem > 0 {
			toRead := len(drainBuf)
			if int64(toRead) > rem {
				toRead = int(rem)
			}
			n, rerr := br.Read(drainBuf[:toRead])
			if n > 0 {
				stats.Stats.Bytes.Add(uint64(n))
				rem -= int64(n)
				refreshDeadline()
				if opts.RateLimiter != nil {
					if werr := opts.RateLimiter.Wait(ctx, n); werr != nil {
						return statusCode, true, werr
					}
				}
			}
			if rerr != nil {
				if rerr == io.EOF && rem == 0 {
					break
				}
				return statusCode, true, rerr
			}
		}
		return statusCode, closeConn, nil
	}

	// No Content-Length and not chunked: read until EOF and close connection.
	closeConn = true
	for {
		n, rerr := br.Read(drainBuf)
		if n > 0 {
			stats.Stats.Bytes.Add(uint64(n))
			refreshDeadline()
			if opts.RateLimiter != nil {
				if werr := opts.RateLimiter.Wait(ctx, n); werr != nil {
					return statusCode, true, werr
				}
			}
		}
		if rerr == io.EOF {
			return statusCode, true, nil
		}
		if rerr != nil {
			return statusCode, true, rerr
		}
	}
}

func drainChunkedBody(ctx context.Context, br *bufio.Reader, drainBuf []byte, limiter *ByteRateLimiter, refreshDeadline func()) error {
	for {
		line, err := readBoundedLine(br, maxChunkLineBytes)
		if err != nil {
			return err
		}
		if semi := bytes.IndexByte(line, ';'); semi >= 0 {
			line = line[:semi]
		}
		chunkSize, ok := parseHexInt64(bytes.TrimSpace(line))
		if !ok || chunkSize < 0 {
			return fmt.Errorf("malformed chunk size %q", stats.ShortText(string(line), 32))
		}
		if chunkSize == 0 {
			// Consume trailing headers until blank line.
			for {
				tline, terr := readBoundedLine(br, maxChunkLineBytes)
				if terr != nil {
					return terr
				}
				if len(tline) == 0 {
					return nil
				}
			}
		}
		rem := chunkSize
		for rem > 0 {
			toRead := len(drainBuf)
			if int64(toRead) > rem {
				toRead = int(rem)
			}
			n, rerr := br.Read(drainBuf[:toRead])
			if n > 0 {
				stats.Stats.Bytes.Add(uint64(n))
				rem -= int64(n)
				refreshDeadline()
				if limiter != nil {
					if werr := limiter.Wait(ctx, n); werr != nil {
						return werr
					}
				}
			}
			if rerr != nil {
				return rerr
			}
		}
		// Consume chunk trailing CRLF.
		if _, err := readBoundedLine(br, 64); err != nil {
			return err
		}
	}
}

func readBoundedLine(br *bufio.Reader, maxLen int) ([]byte, error) {
	line, isPrefix, err := br.ReadLine()
	if err != nil {
		return nil, err
	}
	if !isPrefix {
		return line, nil
	}
	buf := make([]byte, len(line), len(line)*2)
	copy(buf, line)
	for isPrefix {
		var chunk []byte
		chunk, isPrefix, err = br.ReadLine()
		if err != nil {
			return nil, err
		}
		if len(buf)+len(chunk) > maxLen {
			return nil, fmt.Errorf("HTTP line exceeds %d bytes", maxLen)
		}
		buf = append(buf, chunk...)
	}
	return buf, nil
}

func parseStatusLine(line []byte) (code int, minor int, ok bool) {
	// Expected: "HTTP/1.1 200 ..." (at least 12 bytes)
	if len(line) < 12 || !bytes.HasPrefix(line, []byte("HTTP/1.")) {
		return 0, 0, false
	}
	minor = int(line[7] - '0')
	if minor < 0 || minor > 9 || line[8] != ' ' {
		return 0, 0, false
	}
	d1, d2, d3 := line[9]-'0', line[10]-'0', line[11]-'0'
	if d1 > 9 || d2 > 9 || d3 > 9 {
		return 0, 0, false
	}
	return int(d1)*100 + int(d2)*10 + int(d3), minor, true
}

func parseDecimalInt64(b []byte) (int64, error) {
	if len(b) == 0 {
		return 0, errors.New("empty")
	}
	var v int64
	for _, c := range b {
		if c < '0' || c > '9' {
			return 0, errors.New("non-digit")
		}
		v = v*10 + int64(c-'0')
	}
	return v, nil
}

func parseHexInt64(b []byte) (int64, bool) {
	if len(b) == 0 {
		return 0, false
	}
	var v int64
	for _, c := range b {
		var d byte
		switch {
		case c >= '0' && c <= '9':
			d = c - '0'
		case c >= 'a' && c <= 'f':
			d = c - 'a' + 10
		case c >= 'A' && c <= 'F':
			d = c - 'A' + 10
		default:
			return 0, false
		}
		v = (v << 4) | int64(d)
	}
	return v, true
}

func asciiEqualFold(b []byte, lower string) bool {
	if len(b) != len(lower) {
		return false
	}
	for i := 0; i < len(b); i++ {
		c := b[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != lower[i] {
			return false
		}
	}
	return true
}

func asciiContainsFold(b []byte, lower string) bool {
	n := len(lower)
	if len(b) < n {
		return false
	}
	for i := 0; i <= len(b)-n; i++ {
		if asciiEqualFold(b[i:i+n], lower) {
			return true
		}
	}
	return false
}
