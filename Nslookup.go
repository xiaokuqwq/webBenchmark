package main

import (
	"context"
	"net"
	"time"
)

// nslookup returns resolved IP strings for targetAddress using the selected
// address family and custom DNS server. Uses Go's stdlib pure-Go resolver
// instead of miekg/dns, automatically following CNAMEs without panicking.
func nslookup(targetAddress, server string) []string {
	network := "ip4"
	if selectedFamily() == familyIPv6 {
		network = "ip6"
	}
	return lookupByNetwork(targetAddress, server, network)
}

func lookupByNetwork(targetAddress, server, network string) []string {
	if server == "" {
		server = "8.8.8.8"
	}
	if _, _, err := net.SplitHostPort(server); err != nil {
		server = net.JoinHostPort(server, "53")
	}

	dialer := &net.Dialer{Timeout: 5 * time.Second}
	r := &net.Resolver{
		PreferGo: true,
		Dial: func(ctx context.Context, proto, _ string) (net.Conn, error) {
			return dialer.DialContext(ctx, proto, server)
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ips, err := r.LookupIP(ctx, network, targetAddress)
	if err != nil {
		return nil
	}
	res := make([]string, 0, len(ips))
	for _, ip := range ips {
		if ip != nil {
			res = append(res, ip.String())
		}
	}
	return res
}
