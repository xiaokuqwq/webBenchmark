package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

// runBenchmark 持续发请求直到 ctx 被取消。
func runBenchmark(ctx context.Context, opts *benchOptions, target func() string) {
	if opts.proto == protoHTTP1 {
		runFastHTTP1Worker(ctx, opts, target)
		return
	}
	transport := opts.sharedTransport
	if transport == nil {
		transport = newTransport(opts)
		defer transport.CloseIdleConnections()
	}

	// 这里刻意不设 client.Timeout：那是"整个请求"的总时限，
	// 一个大文件在慢链路上必然超过它，于是每个请求都被判失败——目标没问题，
	// 是我们的秒表掐得太死。超时交给 sendOnce 里的空闲看门，只在真的没数据时触发。
	client := &http.Client{Transport: transport}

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

		// 自动模式下闸门可以动态收放；固定模式 opts.gate 为 nil，等于没有限制。
		if !opts.gate.Acquire() {
			return
		}
		ok := sendOnce(ctx, client, opts, current)
		opts.gate.Release()

		if !ok {
			// 失败时退让一下，避免变成满核空转的忙循环。
			if !waitOrDone(ctx, 10*time.Millisecond) {
				return
			}
		}
	}
}

// sendOnce 发一次请求，返回是否成功。
func sendOnce(ctx context.Context, client *http.Client, opts *benchOptions, target string) bool {
	method := http.MethodGet
	var body io.Reader
	var postSample string
	switch {
	case opts.randomPost:
		method = http.MethodPost
		body = strings.NewReader(RandStringBytesMaskImpr(opts.randomSize))
	case len(opts.postContent) > 0:
		method = http.MethodPost
		postSample = opts.postContent
		body = strings.NewReader(opts.postContent)
	}

	reqTarget := target
	if opts.randomQuery {
		reqTarget = withRandomQuery(target)
	}

	reqCtx, guard := newIdleGuard(ctx, opts.timeout)

	request, err := http.NewRequestWithContext(reqCtx, method, reqTarget, body)
	if err != nil {
		guard.stop()
		stats.recordFailure(err, reqCtx)
		reportError(err)
		return false
	}

	request.Header.Set("Cookie", RandStringBytesMaskImpr(12))
	request.Header.Set("User-Agent", randomUserAgent())

	requestReferer := opts.referer
	if requestReferer == "" {
		requestReferer = target
	}
	request.Header.Set("Referer", requestReferer)

	if opts.proxySpoof {
		// 伪造整套代理头：按"代理头里的客户端地址"做限流的服务端会看到每次都是新客户端。
		applyProxyHeaders(request)
	} else if opts.xforwardfor {
		// 空值不再写进头里，服务端不会再收到一个空的 X-Forwarded-For。
		// randomForwardedIP 永不阻塞，国家列表还没就绪时用完全随机地址。
		if ip := randomForwardedIP(); ip != "" {
			request.Header.Set("X-Forwarded-For", ip)
			request.Header.Set("X-Real-IP", ip)
		}
	}

	if method == http.MethodPost {
		if ct := defaultPostContentType(postSample, opts.headers); ct != "" {
			request.Header.Set("Content-Type", ct)
		}
	}
	applyCustomHeaders(request, opts.headers)

	resp, err := client.Do(request)
	if err != nil {
		guard.stop()
		// Ctrl+C 打断的在途请求不算失败，也不该刷错误。
		if ctx.Err() != nil {
			return false
		}
		stats.recordFailure(err, reqCtx)
		reportError(err)
		return false
	}

	// quic-go 的 HTTP/3 客户端会把 1xx（例如 Cloudflare 的 103 Early Hints）
	// 当作最终响应返回，若直接计数会把吞吐算成 0，这里显式拦掉。
	if resp.StatusCode < http.StatusOK {
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		guard.stop()
		stats.recordFailure(fmt.Errorf("got informational status %d instead of a final response", resp.StatusCode), reqCtx)
		reportError(fmt.Errorf("got informational status %d instead of a final response", resp.StatusCode))
		return false
	}

	// 只有在响应体读完、请求真正结束时才算成功。
	// 旧写法在拿到响应头时就记成功，读响应体时的超时被直接丢掉，
	// 于是"截断的请求"被当成成功，Loaded 明显低于实际链路能力。
	bufPtr := drainBufPool.Get().(*[]byte)
	_, copyErr := io.CopyBuffer(io.Discard, &countingReader{r: resp.Body, touch: guard.touch, ctx: reqCtx, limiter: opts.rateLimiter}, *bufPtr)
	drainBufPool.Put(bufPtr)
	resp.Body.Close()
	guard.stop()
	if copyErr != nil {
		if ctx.Err() != nil {
			return false
		}
		stats.recordFailure(copyErr, reqCtx)
		reportError(copyErr)
		return false
	}

	// 4xx/5xx 以前被当成成功计入 requests：压测全绿，实际全在报错。
	// 这里按失败计，并单独归到 rejected，自动模式据此判断目标是否已经在拒绝负载。
	if resp.StatusCode >= http.StatusBadRequest {
		stats.recordStatusCode()
		reportError(fmt.Errorf("target answered %d %s", resp.StatusCode, http.StatusText(resp.StatusCode)))
		return false
	}

	stats.requests.Add(1)
	return true
}

// countingReader 边读边累加字节数。
// 如果等请求结束再一次性加，长时间下载期间 Loaded 会一直停在旧值，
// 看起来像"没流量"，实际链路早就跑满了。
// 每次读到数据顺便重置空闲超时：有字节进来就说明链路是活的。
type countingReader struct {
	r       io.Reader
	touch   func()
	ctx     context.Context
	limiter *byteRateLimiter
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	if n > 0 {
		stats.bytes.Add(uint64(n))
		if c.touch != nil {
			c.touch()
		}
		if c.limiter != nil {
			if werr := c.limiter.Wait(c.ctx, n); werr != nil {
				return n, werr
			}
		}
	}
	return n, err
}

// spoofAnnounce 只提示一次，避免每请求刷一行。
var spoofAnnounce sync.Once

// proxyHeaderNames 是常见 CDN / 反向代理用来传递真实客户端地址的头。
// 服务端（或它前面的 WAF）只要信任其中任意一个，按 IP 做的限流就能被伪造地址绕过。
var proxyHeaderNames = []string{"X-Forwarded-For",
	"X-Real-IP",
	"X-Client-IP",
	"Client-IP",
	"True-Client-IP",
	"CF-Connecting-IP",
	"Fastly-Client-IP",
	"X-Cluster-Client-IP",
	"X-Originating-IP",
	"X-Remote-IP",
	"X-Remote-Addr",
	"X-Proxy-User-Ip",
	"X-Original-For",
}

// applyProxyHeaders 用同一个随机地址填满整套代理头。
//
// 只对"信任代理头"的部署有效：如果服务端直接面对客户端、按 TCP 源地址限流，
// 这些头不会改变任何东西——这正是本开关要测出来的结论。
func applyProxyHeaders(request *http.Request) {
	ip := randomForwardedIP()
	if ip == "" {
		return
	}
	spoofAnnounce.Do(func() {
		fmt.Fprintf(os.Stderr, "spoof: every proxy header carries a forged client address (first: %s)\n", ip)
	})

	scheme := request.URL.Scheme
	if scheme == "" {
		scheme = "https"
	}

	for _, name := range proxyHeaderNames {
		request.Header.Set(name, ip)
	}

	// RFC 7239 的标准写法，和上面那堆自定义头格式不同。
	request.Header.Set("Forwarded", fmt.Sprintf("for=%s;proto=%s", ip, scheme))
	request.Header.Set("X-Forwarded-Proto", scheme)
	if host := request.URL.Host; host != "" {
		request.Header.Set("X-Forwarded-Host", host)
		request.Header.Set("X-Original-Host", host)
	}
}

// applyCustomHeaders 应用 -H。Key 和 Value 都支持 Random<N> 占位符。
func applyCustomHeaders(request *http.Request, list headersList) {
	for _, head := range list {
		key := head.key
		if n, ok := randomCount(key); ok {
			key = RandStringBytesMaskImpr(n)
		}
		value := head.value
		if n, ok := randomCount(value); ok {
			value = RandStringBytesMaskImpr(n)
		}
		request.Header.Set(key, value)
	}
}

func waitOrDone(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
