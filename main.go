package main

import (
	"context"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/maintell/webBenchmark/internal/cluster"
	"github.com/maintell/webBenchmark/internal/engine"
	"github.com/maintell/webBenchmark/internal/network"
	"github.com/maintell/webBenchmark/internal/stats"
)

func main() {
	flag.Var(&customIP, "i", "custom ip address for that domain; multiple addresses are picked at random")
	flag.Var(&headers, "H", "custom header, e.g. -H 'sign:Random16'; a Random<N> key or value expands to N random letters")
	flag.Usage = usage
	flag.Parse()

	if *h {
		flag.Usage()
		return
	}

	if err := validateFlags(); err != nil {
		fmt.Fprintf(os.Stderr, "webBenchmark: %v\n", err)
		os.Exit(2)
	}

	// 分布式模式在这里分流：主控与从节点都不需要 -s，也不能落到本机压测分支。
	if err := cluster.ValidateFlags(distConfig()); err != nil {
		fmt.Fprintf(os.Stderr, "webBenchmark: %v\n", err)
		os.Exit(2)
	}
	if *masterListen != "" {
		if err := cluster.RunMasterMode(distConfig()); err != nil {
			fmt.Fprintf(os.Stderr, "webBenchmark: %v\n", err)
			os.Exit(1)
		}
		return
	}
	if cluster.AgentModeRequested(distConfig()) {
		if err := cluster.RunAgentMode(distConfig()); err != nil {
			fmt.Fprintf(os.Stderr, "webBenchmark: %v\n", err)
			os.Exit(1)
		}
		return
	}

	mode, err := engine.ParseProto(*protoFlag)
	if err != nil {
		fmt.Fprintf(os.Stderr, "webBenchmark: %v\n", err)
		os.Exit(2)
	}

	target, err := resolveTarget()
	if err != nil {
		fmt.Fprintf(os.Stderr, "webBenchmark: %v\n", err)
		os.Exit(2)
	}
	if err := validateTarget(target); err != nil {
		fmt.Fprintf(os.Stderr, "webBenchmark: %v\n", err)
		os.Exit(2)
	}
	engine.SetTargetURL(target)

	// 一次普通请求就能回答"这台服务器支持到哪一层协议"，而且不污染压测计数。
	if !*noProbe {
		report, advertisesH3 := engine.ProbeProtocol(target)
		fmt.Fprintf(os.Stderr, "probe: %s\n", report)
		if mode == engine.ProtoHTTP3 && !advertisesH3 {
			// h3 只会通过 Alt-Svc 宣告；没有宣告时 QUIC 多半被挡或没开，
			// 提前说清楚，免得用户只看到一片超时。
			fmt.Fprintln(os.Stderr, "warning: the target does not advertise http3 via Alt-Svc, QUIC is probably blocked or not enabled")
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if len(*subscribe) > 0 {
		go engine.SubscribeLoop(ctx, *subscribe, *detectLocation)
	}
	if len(*targetInput) > 0 && *detectLocation {
		go engine.RefreshLocationLoop(ctx, *targetInput)
	}
	if *xforwardfor || *proxySpoof {
		// 后台预热，绝不放到请求路径上，否则拉取慢时会卡住整个压测。
		go network.PreloadCountryCIDR(*xforwardCountry)
	}

	var rateBytes int64
	if *rateLimit != "" {
		rateBytes, _ = engine.ParseRateLimit(*rateLimit)
	}
	var srcNet *net.IPNet
	if *srcCIDRFlag != "" {
		_, srcNet, _ = net.ParseCIDR(*srcCIDRFlag)
	}

	opts := &engine.Options{
		PostContent:    *postContent,
		RandomPost:     *randomPost,
		RandomSize:     *randomPostSize,
		Referer:        *referer,
		XForwardFor:    *xforwardfor,
		CustomIP:       customIP,
		Headers:        headers,
		NoReuse:        *noReuse,
		Timeout:        time.Duration(*requestTimeout) * time.Second,
		Family:         selectedFamily(),
		ProxySpoof:     *proxySpoof,
		Proto:          mode,
		RecvBuf:        *rcvBuf,
		Raw:            *rawMode,
		RandomQuery:    *randomQuery,
		Iface:          *ifaceName,
		SrcCIDR:        srcNet,
		RateLimiter:    engine.NewByteRateLimiter(rateBytes),
		RampStep:       *rampStep,
		RampMinGain:    *rampGain,
		RampRefineGain: *rampRefineGain,
		RampWindow:     time.Duration(*rampWindow) * time.Second,
		RampNoDuel:     !*rampDuelFlag,
	}
	if opts.Proto != engine.ProtoHTTP1 && !opts.Raw {
		opts.SharedTransport = engine.NewTransport(opts)
		defer opts.SharedTransport.CloseIdleConnections()
	}

	var wg sync.WaitGroup

	display := displayConfig()

	wg.Add(1)
	go func() {
		defer wg.Done()
		stats.ShowStat(ctx, display)
	}()

	if opts.Raw {
		opts.RawBudget = engine.RawEncryptedSize(engine.ProbeContentLength(opts, target, *referer))
		if opts.RawBudget == 0 {
			fmt.Fprintln(os.Stderr, "raw: response size unknown, re-requests are driven by idle time")
		}
	}

	if autoConcurrency() {
		// 没给 -c 就自己找上限：从小并发起步，逐级提升到吞吐不再增长。
		start := engine.AutoStartConcurrency
		if len(customIP) > start {
			start = len(customIP)
		}

		// 自动模式下允许用单键随时微调并发；终端不支持 raw 模式时静默降级。
		if restore, ok := engine.StartKeyReader(ctx, stop, func(factor float64, label string) {
			if ramp := engine.ActiveRamp.Load(); ramp != nil {
				ramp.Adjust(factor, label)
			}
		}); ok {
			engine.SetInteractive(true)
			defer restore()
		}

		wg.Add(1)
		go func() {
			defer wg.Done()
			engine.RunAutoRamp(ctx, opts, &wg, start)
		}()
	} else {
		routines := *count
		if len(customIP) > 0 && routines < len(customIP) {
			routines = len(customIP)
		}
		engine.SetFixedConcurrency(routines)
		worker := engine.RunBenchmark
		if opts.Raw {
			worker = engine.RunRawBenchmark
		}
		for i := 0; i < routines; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				worker(ctx, opts, engine.GetTargetURL)
			}()
		}
	}

	wg.Wait()
	display.Writer.Reset()
}
