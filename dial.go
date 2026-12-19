package main

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"
)

// newDialer redirects connections to -i addresses (bare IP or CNAME/hostname, #11),
// keeping the target URL port, and enforces -4/-6 and -rcvbuf.
func newDialer(ips ipArray, family ipFamily, rcvBuf int) func(ctx context.Context, network, addr string) (net.Conn, error) {
	return newDialerWithOpts(&benchOptions{
		customIP: ips,
		family:   family,
		recvBuf:  rcvBuf,
	})
}

// newDialerWithOpts builds a DialContext supporting -i (IP or CNAME), -4/-6, -rcvbuf, -iface (#18/#20), and -src-cidr (#17).
func newDialerWithOpts(opts *benchOptions) func(ctx context.Context, network, addr string) (net.Conn, error) {
	var ifaceIP net.IP
	if opts.iface != "" {
		if ip, err := resolveInterfaceIP(opts.iface, opts.family); err == nil {
			ifaceIP = ip
		}
	}
	ctrl := makeSocketControl(opts.recvBuf, opts.iface, opts.srcCIDR)

	baseDialer := &net.Dialer{
		Timeout:   30 * time.Second,
		KeepAlive: 30 * time.Second,
		Control:   ctrl,
	}
	if ifaceIP != nil && opts.srcCIDR == nil {
		baseDialer.LocalAddr = &net.TCPAddr{IP: ifaceIP}
	}

	pickDialer := func() *net.Dialer {
		if opts.srcCIDR == nil {
			return baseDialer
		}
		d := *baseDialer
		if ip := randomIPFromNet(opts.srcCIDR); ip != nil {
			d.LocalAddr = &net.TCPAddr{IP: ip}
		}
		return &d
	}

	ips := opts.customIP
	family := opts.family

	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		dialer := pickDialer()
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return dialer.DialContext(ctx, network, addr)
		}
		if len(ips) > 0 {
			entry := ips[randIntn(len(ips))]
			if net.ParseIP(entry) != nil {
				return dialer.DialContext(ctx, network, net.JoinHostPort(entry, port))
			}
			// -i given a CNAME/hostname (#11): resolve and apply address family filter.
			host = entry
		}
		if family == familyAny {
			if len(ips) > 0 {
				return dialer.DialContext(ctx, network, net.JoinHostPort(host, port))
			}
			return dialer.DialContext(ctx, network, addr)
		}
		return dialFamily(ctx, dialer, network, host, port, family)
	}
}

type resolveCacheEntry struct {
	addrs   []net.IPAddr
	expires time.Time
}

const (
	resolveTTL        = 60 * time.Second
	maxResolveEntries = 1024
)

var (
	resolveMu    sync.Mutex
	resolveTable = make(map[string]resolveCacheEntry)
)

func cachedLookup(ctx context.Context, host string) ([]net.IPAddr, error) {
	if ip := net.ParseIP(host); ip != nil {
		return []net.IPAddr{{IP: ip}}, nil
	}

	now := time.Now()
	resolveMu.Lock()
	if e, ok := resolveTable[host]; ok && now.Before(e.expires) {
		addrs := e.addrs
		resolveMu.Unlock()
		return addrs, nil
	}
	resolveMu.Unlock()

	addrs, err := net.DefaultResolver.LookupIPAddr(ctx, host)
	if err != nil {
		return nil, err
	}

	resolveMu.Lock()
	if len(resolveTable) >= maxResolveEntries {
		for k, v := range resolveTable {
			if !now.Before(v.expires) {
				delete(resolveTable, k)
			}
		}
		if len(resolveTable) >= maxResolveEntries {
			clear(resolveTable)
		}
	}
	resolveTable[host] = resolveCacheEntry{addrs: addrs, expires: now.Add(resolveTTL)}
	resolveMu.Unlock()
	return addrs, nil
}

// dialFamily 只用指定地址族去连，连不上就换下一个，不会退回另一族。
func dialFamily(ctx context.Context, dialer *net.Dialer, network, host, port string, family ipFamily) (net.Conn, error) {
	addrs, err := cachedLookup(ctx, host)
	if err != nil {
		return nil, err
	}
	var lastErr error
	tried := 0
	for _, a := range addrs {
		if family == familyIPv4 && a.IP.To4() == nil {
			continue
		}
		if family == familyIPv6 && a.IP.To4() != nil {
			continue
		}
		tried++
		conn, dialErr := dialer.DialContext(ctx, network, net.JoinHostPort(a.IP.String(), port))
		if dialErr == nil {
			return conn, nil
		}
		lastErr = dialErr
	}
	if tried == 0 {
		return nil, fmt.Errorf("no %s address found for %s, %s", family, host, familyHint(family))
	}
	return nil, lastErr
}

// sharedSessionCache 让所有 worker 共享 TLS 会话票据。
// Go 的 tls.Config 默认 ClientSessionCache 是 nil，也就是完全不做会话复用：
// 每新建一条连接都要走完整握手。在高 RTT 链路上一条握手就要两个来回，
// 而自动模式恰恰会在爬坡阶段连续新建很多连接，这笔开销直接吃掉了爬坡期的吞吐。
var sharedSessionCache = tls.NewLRUClientSessionCache(256)

// newTransport 每个 goroutine 独占一个 Transport，连接池互不干扰。
// HTTP/2 需要显式 ForceAttemptHTTP2：一旦设置了 TLSClientConfig 或 DialContext，
// Go 会保守地把 h2 关掉，那样永远只能测到 HTTP/1.1。
func newTransport(opts *benchOptions) roundTripperCloser {
	if opts.proto == protoHTTP3 {
		return newH3Transport(opts)
	}

	tr := &http.Transport{
		// 压测对象常常是裸 IP 或自签证书，证书链校验在这里没有意义。
		TLSClientConfig: &tls.Config{
			InsecureSkipVerify: true,
			ClientSessionCache: sharedSessionCache,
		},
		ForceAttemptHTTP2:   opts.proto == protoHTTP2,
		DisableKeepAlives:   opts.noReuse,
		MaxIdleConns:        256,
		MaxIdleConnsPerHost: 256,
		IdleConnTimeout:     30 * time.Second,
	}
	if len(opts.customIP) > 0 || opts.family != familyAny || opts.recvBuf > 0 || opts.iface != "" || opts.srcCIDR != nil {
		tr.DialContext = newDialerWithOpts(opts)
	}
	return tr
}
