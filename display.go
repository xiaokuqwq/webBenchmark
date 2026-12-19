package main

import (
	URL "net/url"
	"os"
	"strings"

	"github.com/maintell/webBenchmark/internal/engine"
	"github.com/maintell/webBenchmark/internal/network"
	"github.com/maintell/webBenchmark/internal/stats"
)

// resolveTargetIPs 返回用于展示的目标地址：指定了 -i 就展示这些 IP，
// 否则对当前目标做一次地址查询，记录类型跟随地址族。
func resolveTargetIPs() string {
	if len(customIP) > 0 {
		return customIP.String()
	}
	u, err := URL.Parse(engine.GetTargetURL())
	if err != nil || u.Hostname() == "" {
		return ""
	}
	return strings.Join(network.Lookup(u.Hostname(), *dnsServer, selectedFamily() == network.FamilyIPv6), ",")
}

// displayConfig wires the status display to flags and engine state.
func displayConfig() stats.Display {
	return stats.Display{
		Writer:    stats.NewTerminalWriter(os.Stdout),
		Spoof:     *proxySpoof,
		Raw:       *rawMode,
		Target:    engine.GetTargetURL,
		TargetIPs: resolveTargetIPs,
		Mode:      engine.StatusMode,
	}
}
