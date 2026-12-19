package main

import (
	"errors"
	"flag"
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/maintell/webBenchmark/internal/cluster"
	"github.com/maintell/webBenchmark/internal/engine"
	"github.com/maintell/webBenchmark/internal/network"
)

const version = "0.16"

var (
	h               = flag.Bool("h", false, "show this help")
	count           = flag.Int("c", 0, "concurrent routines; omit or 0 to ramp up automatically until throughput stops improving")
	targetInput     = flag.String("s", "", "target url")
	postContent     = flag.String("p", "", "post content")
	randomPost      = flag.Bool("rp", false, "send random post content on every request")
	randomPostSize  = flag.Int("rps", 1024, "size in bytes of the random post content")
	referer         = flag.String("r", "", "referer url")
	detectLocation  = flag.Bool("d", false, "resolve the real target from the Location header")
	xforwardfor     = flag.Bool("f", true, "randomize X-Forwarded-For and X-Real-IP")
	proxySpoof      = flag.Bool("px", false, "spoof the whole set of proxy headers with a random client address on every request; use it to test whether your own rate limits can be bypassed by a forged address")
	xforwardCountry = flag.String("fc", "cn", "country code used to pick X-Forwarded-For addresses")
	subscribe       = flag.String("sub", "", "subscribe url that returns the target url")
	noReuse         = flag.Bool("nr", false, "open a new TCP connection for every request instead of reusing connections")
	requestTimeout  = flag.Int("t", 30, "idle timeout in seconds: a request fails when no data arrives for this long; 0 disables it")
	forceIPv4       = flag.Bool("4", false, "force IPv4 only; this is the default")
	forceIPv6       = flag.Bool("6", false, "force IPv6 only instead of the default IPv4")
	protoFlag       = flag.String("proto", "http1", "protocol to benchmark with: http1, http2 or http3 (http3 needs the server to support QUIC)")
	noProbe         = flag.Bool("noprobe", false, "skip the startup protocol capability probe")
	dnsServer       = flag.String("dns", "8.8.8.8", "dns server used for the target ip display")
	rcvBuf          = flag.Int("rcvbuf", 0, "cap the kernel receive buffer per connection in bytes, 0 lets the kernel auto-tune; lower it only when RAM, not bandwidth, is the constraint")
	rawMode         = flag.Bool("raw", false, "measure raw socket throughput: after the TLS handshake the encrypted stream is discarded without decrypting. No status codes and no per-request accounting; tcp + http1 only")
	randomQuery     = flag.Bool("rq", false, "append a random query parameter to the target URL on every request")
	rateLimit       = flag.String("rate", "", "limit total download bandwidth in bytes/sec, e.g. 500K, 10M, 1G; 0 disables")
	ifaceName       = flag.String("iface", "", "bind outbound connections to a specific network interface, e.g. eth0 or wg0")
	srcCIDRFlag     = flag.String("src-cidr", "", "source IPv6 or IPv4 CIDR subnet to pick a random local IP per connection, e.g. 2001:db8::/64")

	// 自动模式的收敛参数。分辨率优先于速度：宁可多测几个窗口，也不要停在错的一档。
	rampStep       = flag.Float64("ramp-step", engine.AutoStep, "auto mode: multiplicative concurrency step while climbing, e.g. 1.5 grows 4->6->9->14")
	rampGain       = flag.Float64("ramp-gain", engine.AutoMinGain, "auto mode: relative gain over the peak that still counts as an improvement while climbing")
	rampRefineGain = flag.Float64("ramp-refine-gain", engine.AutoRefineGain, "auto mode: smaller gain that still counts as an improvement during the refine pass")
	rampWindow     = flag.Int("ramp-window", int(engine.AutoWindow/time.Second), "auto mode: length of one measurement window in seconds")
	rampDuelFlag   = flag.Bool("ramp-duel", true, "auto mode: before settling, measure the chosen level and one step above with the same number of windows and keep the faster one")
	customIP       network.IPArray
	headers        engine.HeadersList

	// 分布式模式。主控只开一个 HTTPS 端口，从节点只向外连接。
	masterListen      = flag.String("master", "", "run as the master node (web console + agent control plane), e.g. -master 0.0.0.0:8443")
	agentFlag         = flag.Bool("agent", false, "run as an agent node and take tasks from the master")
	joinString        = flag.String("join", "", "join credential printed by the master; implies -agent")
	masterURL         = flag.String("master-url", "", "master base url for agent mode, e.g. https://10.0.0.1:8443")
	joinToken         = flag.String("join-token", "", "one-time join token, alternative to -join")
	caFingerprint     = flag.String("ca-fingerprint", "", "master CA sha256 fingerprint, alternative to -join")
	caCertFile        = flag.String("ca-cert", "", "path to the master ca.crt, used instead of -ca-fingerprint")
	distData          = flag.String("data", "", "state directory; defaults to ./webBenchmark-master or ./webBenchmark-agent")
	nodeName          = flag.String("node-name", "", "agent name shown in the console (default: hostname)")
	distAdminPassword = flag.String("admin-password", "", "master console password, at least 10 characters; a random one is generated when omitted")
	masterSAN         = flag.String("master-san", "", "extra comma separated SANs for the master certificate (ip or dns name)")
	joinTTLMin        = flag.Int("join-ttl", 30, "join token lifetime in minutes")
	agentBinaryPath   = flag.String("agent-binary", "", "path to the agent binary used by the ssh installer; defaults to the running executable")
)

func usage() {
	fmt.Fprintf(os.Stderr, `webBenchmark version: %s
Usage: webBenchmark [-c concurrent] [-s target] [-r refererUrl] [-raw] [-rcvbuf bytes] [-H header]

Options:
`, version)
	flag.PrintDefaults()
	fmt.Fprintf(os.Stderr, `
Examples:
  webBenchmark -s https://some.website
      auto ramp: raise concurrency until throughput stops improving, then hold it
  webBenchmark -c 16 -s https://some.website
      fixed 16 concurrent requests
  webBenchmark -c 16 -s https://some.website -i 10.0.0.1 -i 10.0.0.2
      same, but dial 10.0.0.1 and 10.0.0.2 at random instead of resolving dns
  webBenchmark -c 16 -s https://some.website -r https://referer.url
      benchmark https://some.website with a custom referer
  webBenchmark -c 16 -s https://some.website -H 'regid:123' -H 'sign:Random16'
      attach a fixed regid header and a 16 letter random sign header
  webBenchmark -s https://some.website -proto http3
      benchmark over QUIC, for servers that advertise http3 via Alt-Svc
  webBenchmark -s https://some.website -noprobe
      skip the startup protocol probe (it costs one extra request)
  webBenchmark -s https://some.website -raw
      measure the socket instead of the protocol: discard the encrypted stream without
      decrypting it. Half the client CPU, no status codes, no per-request counting
  webBenchmark -c 8 -rcvbuf 262144 -s https://some.website
      low-RAM client: cap the kernel receive buffer per connection (~1MB total instead of
      ~25MB), at the cost of a lower per-connection ceiling on long-RTT links
  webBenchmark -s https://some.website -ramp-window 8
      noisy link: longer measurement windows make the automatic ramp less jittery
  webBenchmark -master 0.0.0.0:8443
      run the master: web console on https://<host>:8443 plus the agent control plane
  webBenchmark -join wb1_xxxxx
      run as an agent and join the cluster with the credential printed by the console

`)
}

// autoConcurrency 判断本次是否进入自动模式。
//
// 默认值就是 0，所以"没写 -c"和"写了 -c 0"是同一个意思：让工具自己去探吞吐上限。
// 只有明确给出正数才按固定并发跑。
func autoConcurrency() bool {
	return *count <= 0
}

// selectedFamily 返回本次要使用的地址族。
//
// 默认强制 IPv4：IPv6 的出网质量普遍参差，经常"能连上但极慢"，
// 而 Go 只要发现 AAAA 就优先用 IPv6 且不会因为慢而回退，
// 于是同一个目标能测出相差几个数量级的结果（实测某 VPS 差约 2000 倍）。
// 作为一个测速工具，默认值必须稳定可解释，所以只有显式 -6 才走 IPv6。
func selectedFamily() network.Family {
	if *forceIPv6 {
		return network.FamilyIPv6
	}
	return network.FamilyIPv4
}

// validateFlags 把明显写错的参数挡在启动阶段，而不是让它们变成静默空转。
func validateFlags() error {
	if *count < 0 {
		return fmt.Errorf("-c must be >= 0, got %d", *count)
	}
	if *randomPostSize < 0 {
		return fmt.Errorf("-rps must be >= 0, got %d", *randomPostSize)
	}
	if *requestTimeout < 0 {
		return fmt.Errorf("-t must be >= 0, got %d", *requestTimeout)
	}
	if *rcvBuf < 0 {
		return fmt.Errorf("-rcvbuf must be >= 0, got %d", *rcvBuf)
	}
	if *rawMode {
		switch strings.ToLower(strings.TrimSpace(*protoFlag)) {
		case "", "http1", "http1.1", "h1":
		default:
			return errors.New("-raw speaks http1 only; drop -proto or pass -proto http1")
		}
	}
	if *rampStep <= 1 || *rampStep > 4 {
		return fmt.Errorf("-ramp-step must be > 1 and <= 4, got %g", *rampStep)
	}
	if *rampGain <= 0 || *rampGain >= 1 {
		return fmt.Errorf("-ramp-gain must be inside (0,1), got %g", *rampGain)
	}
	// 收敛门槛必须比爬坡门槛小，否则"精细收敛"只是把爬坡重放一遍。
	if *rampRefineGain <= 0 || *rampRefineGain >= *rampGain {
		return fmt.Errorf("-ramp-refine-gain must be inside (0,%g), got %g", *rampGain, *rampRefineGain)
	}
	if *rampWindow < 1 {
		return fmt.Errorf("-ramp-window must be >= 1 second, got %d", *rampWindow)
	}
	if *forceIPv4 && *forceIPv6 {
		return errors.New("-4 and -6 are mutually exclusive")
	}
	for _, ip := range customIP {
		if ip == "" {
			return errors.New("-i requires a non-empty address")
		}
		// IPv6 literals contain colons; any non-IP string with a colon looks like host:port.
		if strings.Contains(ip, ":") && net.ParseIP(ip) == nil {
			return fmt.Errorf("-i %q looks like it contains a port, pass the bare ip or hostname and keep the port in -s", ip)
		}
	}
	if *rateLimit != "" {
		if _, err := engine.ParseRateLimit(*rateLimit); err != nil {
			return err
		}
	}
	if *ifaceName != "" {
		if _, err := network.ResolveInterfaceIP(*ifaceName, selectedFamily()); err != nil {
			return err
		}
	}
	if *srcCIDRFlag != "" {
		if _, _, err := net.ParseCIDR(*srcCIDRFlag); err != nil {
			return fmt.Errorf("-src-cidr %q: %w", *srcCIDRFlag, err)
		}
	}
	return nil
}

// resolveTarget 决定压测目标。以前 -s 只有在同时给了 -d 时才会写进 TargetUrl，
// 于是 `webBenchmark -s <url>` 拿到空串，http.NewRequest 全部失败后满核空转。
func resolveTarget() (string, error) {
	if len(*subscribe) > 0 {
		body := engine.Subscribe(*subscribe)
		if body == "" {
			return "", fmt.Errorf("subscribe %s returned no target", *subscribe)
		}
		return pickTarget(body), nil
	}
	if len(*targetInput) == 0 {
		return "", errors.New("no target given, use -s <url> or -sub <url>")
	}
	return pickTarget(*targetInput), nil
}

func pickTarget(raw string) string {
	raw = strings.TrimSpace(raw)
	if !*detectLocation {
		return raw
	}
	if loc := engine.GetHttpLocation(raw); loc != "" {
		return loc
	}
	return raw
}

func validateTarget(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("invalid target %q: %w", raw, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return fmt.Errorf("target %q must start with http:// or https://", raw)
	}
	if u.Host == "" {
		return fmt.Errorf("target %q has no host", raw)
	}
	return nil
}

// distConfig copies the distributed-mode flags into the dist package config.
func distConfig() cluster.Config {
	return cluster.Config{
		Version:       version,
		MasterListen:  *masterListen,
		Agent:         *agentFlag,
		Join:          *joinString,
		MasterURL:     *masterURL,
		JoinToken:     *joinToken,
		CAFingerprint: *caFingerprint,
		CACertFile:    *caCertFile,
		Data:          *distData,
		NodeName:      *nodeName,
		AdminPassword: *distAdminPassword,
		MasterSAN:     *masterSAN,
		JoinTTLMin:    *joinTTLMin,
		AgentBinary:   *agentBinaryPath,
		TargetInput:   *targetInput,
		Subscribe:     *subscribe,
	}
}
