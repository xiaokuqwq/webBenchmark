package network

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
func NewDialer(ips []string, family Family, rcvBuf int) func(ctx context.Context, network, addr string) (net.Conn, error) {
	return NewDialerWithConfig(DialConfig{CustomIP: ips, Family: family, RecvBuf: rcvBuf})
}

// DialConfig selects where and how outbound connections are made:
// -i addresses (IP or CNAME), -4/-6 family, -rcvbuf, -iface (#18/#20) and -src-cidr (#17).
type DialConfig struct {
	CustomIP []string
	Family   Family
	RecvBuf  int
	Iface    string
	SrcCIDR  *net.IPNet
}

// NewDialerWithConfig builds a DialContext honouring cfg.
func NewDialerWithConfig(cfg DialConfig) func(ctx context.Context, network, addr string) (net.Conn, error) {
	var ifaceIP net.IP
	if cfg.Iface != "" {
		if ip, err := ResolveInterfaceIP(cfg.Iface, cfg.Family); err == nil {
			ifaceIP = ip
		}
	}
	ctrl := makeSocketControl(cfg.RecvBuf, cfg.Iface, cfg.SrcCIDR)

	baseDialer := &net.Dialer{
		Timeout:   30 * time.Second,
		KeepAlive: 30 * time.Second,
		Control:   ctrl,
	}
	if ifaceIP != nil && cfg.SrcCIDR == nil {
		baseDialer.LocalAddr = &net.TCPAddr{IP: ifaceIP}
	}

	pickDialer := func() *net.Dialer {
		if cfg.SrcCIDR == nil {
			return baseDialer
		}
		d := *baseDialer
		if ip := RandomIPFromNet(cfg.SrcCIDR); ip != nil {
			d.LocalAddr = &net.TCPAddr{IP: ip}
		}
		return &d
	}

	ips := cfg.CustomIP
	family := cfg.Family

	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		dialer := pickDialer()
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return dialer.DialContext(ctx, network, addr)
		}
		if len(ips) > 0 {
			entry := ips[RandIntn(len(ips))]
			if net.ParseIP(entry) != nil {
				return dialer.DialContext(ctx, network, net.JoinHostPort(entry, port))
			}
			// -i given a CNAME/hostname (#11): resolve and apply address family filter.
			host = entry
		}
		if family == FamilyAny {
			if len(ips) > 0 {
				return dialer.DialContext(ctx, network, net.JoinHostPort(host, port))
			}
			return dialer.DialContext(ctx, network, addr)
		}
		return DialFamily(ctx, dialer, network, host, port, family)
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

func CachedLookup(ctx context.Context, host string) ([]net.IPAddr, error) {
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

// DialFamily 只用指定地址族去连，连不上就换下一个，不会退回另一族。
func DialFamily(ctx context.Context, dialer *net.Dialer, network, host, port string, family Family) (net.Conn, error) {
	addrs, err := CachedLookup(ctx, host)
	if err != nil {
		return nil, err
	}
	var lastErr error
	tried := 0
	for _, a := range addrs {
		if family == FamilyIPv4 && a.IP.To4() == nil {
			continue
		}
		if family == FamilyIPv6 && a.IP.To4() != nil {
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
		return nil, fmt.Errorf("no %s address found for %s, %s", family, host, FamilyHint(family))
	}
	return nil, lastErr
}

// sharedSessionCache 让所有 worker 共享 TLS 会话票据。
// Go 的 tls.Config 默认 ClientSessionCache 是 nil，也就是完全不做会话复用：
// 每新建一条连接都要走完整握手。在高 RTT 链路上一条握手就要两个来回，
// 而自动模式恰恰会在爬坡阶段连续新建很多连接，这笔开销直接吃掉了爬坡期的吞吐。
var SharedSessionCache = tls.NewLRUClientSessionCache(256)

// OneShotClient returns an HTTP client that never keeps connections idle, plus a
// cleanup func. Used by the small side requests (subscribe, location, probes).
func OneShotClient(timeout time.Duration) (*http.Client, func()) {
	tr := &http.Transport{DisableKeepAlives: true}
	return &http.Client{Timeout: timeout, Transport: tr}, tr.CloseIdleConnections
}
