package engine

import (
	"net"
	"sync/atomic"
	"time"

	"github.com/maintell/webBenchmark/internal/network"
)

type Options struct {
	PostContent     string
	RandomPost      bool
	RandomSize      int
	Referer         string
	XForwardFor     bool
	CustomIP        network.IPArray
	Headers         HeadersList
	NoReuse         bool
	Timeout         time.Duration
	Family          network.Family
	Gate            *limiter
	ProxySpoof      bool
	Proto           protoMode
	RecvBuf         int
	Raw             bool
	RawBudget       int64
	RandomQuery     bool
	Iface           string
	SrcCIDR         *net.IPNet
	RateLimiter     *ByteRateLimiter
	SharedTransport roundTripperCloser

	RampStep       float64
	RampMinGain    float64
	RampRefineGain float64
	RampWindow     time.Duration
	RampNoDuel     bool
}

var targetURL atomic.Value // string

func SetTargetURL(s string) {
	if s != "" {
		targetURL.Store(s)
	}
}

func GetTargetURL() string {
	if v, ok := targetURL.Load().(string); ok {
		return v
	}
	return ""
}
