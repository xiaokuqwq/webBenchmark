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
	if err := validateDistFlags(); err != nil {
		fmt.Fprintf(os.Stderr, "webBenchmark: %v\n", err)
		os.Exit(2)
	}
	if *masterListen != "" {
		if err := runMasterMode(); err != nil {
			fmt.Fprintf(os.Stderr, "webBenchmark: %v\n", err)
			os.Exit(1)
		}
		return
	}
	if agentModeRequested() {
		if err := runAgentMode(); err != nil {
			fmt.Fprintf(os.Stderr, "webBenchmark: %v\n", err)
			os.Exit(1)
		}
		return
	}

	mode, err := parseProto(*protoFlag)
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
	setTargetURL(target)

	// 一次普通请求就能回答"这台服务器支持到哪一层协议"，而且不污染压测计数。
	if !*noProbe {
		report, advertisesH3 := probeProtocol(target)
		fmt.Fprintf(os.Stderr, "probe: %s\n", report)
		if mode == protoHTTP3 && !advertisesH3 {
			// h3 只会通过 Alt-Svc 宣告；没有宣告时 QUIC 多半被挡或没开，
			// 提前说清楚，免得用户只看到一片超时。
			fmt.Fprintln(os.Stderr, "warning: the target does not advertise http3 via Alt-Svc, QUIC is probably blocked or not enabled")
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if len(*subscribe) > 0 {
		go subscribeLoop(ctx, *subscribe)
	}
	if len(*targetInput) > 0 && *detectLocation {
		go refreshLocationLoop(ctx, *targetInput)
	}
	if *xforwardfor || *proxySpoof {
		// 后台预热，绝不放到请求路径上，否则拉取慢时会卡住整个压测。
		go preloadCountryCIDR(*xforwardCountry)
	}

	var rateBytes int64
	if *rateLimit != "" {
		rateBytes, _ = parseRateLimit(*rateLimit)
	}
	var srcNet *net.IPNet
	if *srcCIDRFlag != "" {
		_, srcNet, _ = net.ParseCIDR(*srcCIDRFlag)
	}

	opts := &benchOptions{
		postContent:    *postContent,
		randomPost:     *randomPost,
		randomSize:     *randomPostSize,
		referer:        *referer,
		xforwardfor:    *xforwardfor,
		customIP:       customIP,
		headers:        headers,
		noReuse:        *noReuse,
		timeout:        time.Duration(*requestTimeout) * time.Second,
		family:         selectedFamily(),
		proxySpoof:     *proxySpoof,
		proto:          mode,
		recvBuf:        *rcvBuf,
		raw:            *rawMode,
		randomQuery:    *randomQuery,
		iface:          *ifaceName,
		srcCIDR:        srcNet,
		rateLimiter:    newByteRateLimiter(rateBytes),
		rampStep:       *rampStep,
		rampMinGain:    *rampGain,
		rampRefineGain: *rampRefineGain,
		rampWindow:     time.Duration(*rampWindow) * time.Second,
		rampNoDuel:     !*rampDuelFlag,
	}
	if opts.proto != protoHTTP1 && !opts.raw {
		opts.sharedTransport = newTransport(opts)
		defer opts.sharedTransport.CloseIdleConnections()
	}

	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		showStat(ctx)
	}()

	if opts.raw {
		opts.rawBudget = rawEncryptedSize(probeContentLength(opts, target, *referer))
		if opts.rawBudget == 0 {
			fmt.Fprintln(os.Stderr, "raw: response size unknown, re-requests are driven by idle time")
		}
	}

	if autoConcurrency() {
		// 没给 -c 就自己找上限：从小并发起步，逐级提升到吞吐不再增长。
		start := autoStartConcurrency
		if len(customIP) > start {
			start = len(customIP)
		}

		// 自动模式下允许用单键随时微调并发；终端不支持 raw 模式时静默降级。
		if restore, ok := startKeyReader(ctx, stop, func(factor float64, label string) {
			if ramp := activeRamp.Load(); ramp != nil {
				ramp.Adjust(factor, label)
			}
		}); ok {
			setInteractive(true)
			defer restore()
		}

		wg.Add(1)
		go func() {
			defer wg.Done()
			runAutoRamp(ctx, opts, &wg, start)
		}()
	} else {
		routines := *count
		if len(customIP) > 0 && routines < len(customIP) {
			routines = len(customIP)
		}
		setFixedConcurrency(routines)
		worker := runBenchmark
		if opts.raw {
			worker = runRawBenchmark
		}
		for i := 0; i < routines; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				worker(ctx, opts, getTargetURL)
			}()
		}
	}

	wg.Wait()
	TerminalWriter.Reset()
}
