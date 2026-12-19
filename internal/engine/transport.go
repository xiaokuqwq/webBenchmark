package engine

import (
	"crypto/tls"
	"net/http"
	"time"

	"github.com/maintell/webBenchmark/internal/network"
)

// dialConfig picks the dial settings that affect where a connection goes.
func (o *Options) dialConfig() network.DialConfig {
	return network.DialConfig{
		CustomIP: o.CustomIP,
		Family:   o.Family,
		RecvBuf:  o.RecvBuf,
		Iface:    o.Iface,
		SrcCIDR:  o.SrcCIDR,
	}
}

// NewTransport 每个 goroutine 独占一个 Transport，连接池互不干扰。
// HTTP/2 需要显式 ForceAttemptHTTP2：一旦设置了 TLSClientConfig 或 DialContext，
// Go 会保守地把 h2 关掉，那样永远只能测到 HTTP/1.1。
func NewTransport(opts *Options) roundTripperCloser {
	if opts.Proto == ProtoHTTP3 {
		return newH3Transport(opts)
	}

	tr := &http.Transport{
		// 压测对象常常是裸 IP 或自签证书，证书链校验在这里没有意义。
		TLSClientConfig:     clientTLSConfig("", nil),
		ForceAttemptHTTP2:   opts.Proto == protoHTTP2,
		DisableKeepAlives:   opts.NoReuse,
		MaxIdleConns:        256,
		MaxIdleConnsPerHost: 256,
		IdleConnTimeout:     30 * time.Second,
	}
	if len(opts.CustomIP) > 0 || opts.Family != network.FamilyAny || opts.RecvBuf > 0 || opts.Iface != "" || opts.SrcCIDR != nil {
		tr.DialContext = network.NewDialerWithConfig(opts.dialConfig())
	}
	return tr
}

// clientTLSConfig is the TLS setup shared by every benchmark path.
// Targets are often a bare IP or a self-signed certificate, so verification is skipped.
func clientTLSConfig(serverName string, nextProtos []string) *tls.Config {
	return &tls.Config{
		ServerName:         serverName,
		InsecureSkipVerify: true,
		ClientSessionCache: network.SharedSessionCache,
		NextProtos:         nextProtos,
	}
}
