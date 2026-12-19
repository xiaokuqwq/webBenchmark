package main

import (
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"
)

type parsedIPv4CIDR struct {
	base uint32
	mask uint32
}

var (
	cidrMu     sync.RWMutex
	cidrList   []parsedIPv4CIDR
	cidrLoaded bool
)

// preloadCountryCIDR fetches the country IPv4 CIDR list in the background.
// Never blocks the request hot path; falls back to random IPv4 on failure.
func preloadCountryCIDR(country string) {
	list, err := fetchCountryCIDR(country)
	if err != nil {
		fmt.Fprintf(os.Stderr, "cidr preload (%s): %v (falling back to random ipv4)\n", country, err)
		return
	}
	parsed := make([]parsedIPv4CIDR, 0, len(list))
	for _, s := range list {
		if c, ok := parseIPv4CIDRFast(s); ok {
			parsed = append(parsed, c)
		}
	}
	cidrMu.Lock()
	cidrList = parsed
	cidrLoaded = true
	cidrMu.Unlock()
}

func fetchCountryCIDR(country string) ([]string, error) {
	tr := &http.Transport{DisableKeepAlives: true}
	defer tr.CloseIdleConnections()
	client := &http.Client{Timeout: 10 * time.Second, Transport: tr}
	url := fmt.Sprintf("https://www.ipdeny.com/ipblocks/data/countries/%s.zone", country)
	resp, err := client.Get(url)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("unexpected status %d", resp.StatusCode)
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, err
	}
	list := RemoveEmptyItem(strings.Split(strings.TrimSpace(string(body)), "\n"))
	if len(list) == 0 {
		return nil, fmt.Errorf("empty zone file")
	}
	return list, nil
}

// appendRandomForwardedIP appends a random IPv4 string to dst with zero allocations.
func appendRandomForwardedIP(dst []byte) []byte {
	cidrMu.RLock()
	list := cidrList
	cidrMu.RUnlock()

	if len(list) > 0 {
		c := list[rand.IntN(len(list))]
		return appendIPv4(dst, c.base|(rand.Uint32()&^c.mask))
	}
	return appendIPv4(dst, rand.Uint32())
}

// randomForwardedIP returns a random IPv4 address without blocking.
func randomForwardedIP() string {
	var buf [15]byte
	return string(appendRandomForwardedIP(buf[:0]))
}

// parseIPv4CIDRFast parses an IPv4 CIDR string into (base, mask) with zero heap allocations.
func parseIPv4CIDRFast(s string) (parsedIPv4CIDR, bool) {
	slash := strings.IndexByte(s, '/')
	if slash <= 0 || slash >= len(s)-1 {
		return parsedIPv4CIDR{}, false
	}
	// Parse prefix length (0..32)
	prefix := 0
	for i := slash + 1; i < len(s); i++ {
		ch := s[i]
		if ch < '0' || ch > '9' {
			return parsedIPv4CIDR{}, false
		}
		prefix = prefix*10 + int(ch-'0')
		if prefix > 32 {
			return parsedIPv4CIDR{}, false
		}
	}
	// Parse 4 IPv4 octets
	var ip uint32
	octet := 0
	dots := 0
	digits := 0
	for i := 0; i < slash; i++ {
		ch := s[i]
		if ch == '.' {
			if digits == 0 || dots >= 3 {
				return parsedIPv4CIDR{}, false
			}
			ip = (ip << 8) | uint32(octet)
			octet = 0
			digits = 0
			dots++
			continue
		}
		if ch < '0' || ch > '9' {
			return parsedIPv4CIDR{}, false
		}
		octet = octet*10 + int(ch-'0')
		if octet > 255 {
			return parsedIPv4CIDR{}, false
		}
		digits++
	}
	if dots != 3 || digits == 0 {
		return parsedIPv4CIDR{}, false
	}
	ip = (ip << 8) | uint32(octet)

	var mask uint32
	if prefix > 0 {
		mask = ^uint32(0) << (32 - uint(prefix))
	}
	return parsedIPv4CIDR{base: ip & mask, mask: mask}, true
}

// GenerateRandomIPFromCIDR picks a uniform random IPv4 address within cidr.
func GenerateRandomIPFromCIDR(cidr string) (string, error) {
	c, ok := parseIPv4CIDRFast(cidr)
	if !ok {
		return "", fmt.Errorf("invalid cidr %q", cidr)
	}
	var buf [15]byte
	return string(appendIPv4(buf[:0], c.base|(rand.Uint32()&^c.mask))), nil
}

// randomIPFromNet picks a uniform random IPv4 or IPv6 address inside ipNet (fixes #17).
func randomIPFromNet(ipNet *net.IPNet) net.IP {
	if ipNet == nil {
		return nil
	}
	if ip4 := ipNet.IP.To4(); ip4 != nil && len(ipNet.Mask) == net.IPv4len {
		out := make(net.IP, net.IPv4len)
		r := rand.Uint32()
		for i := 0; i < net.IPv4len; i++ {
			out[i] = ip4[i] | (byte(r>>(24-8*i)) &^ ipNet.Mask[i])
		}
		return out
	}
	ip16 := ipNet.IP.To16()
	if ip16 == nil || len(ipNet.Mask) != net.IPv6len {
		return nil
	}
	out := make(net.IP, net.IPv6len)
	hi, lo := rand.Uint64(), rand.Uint64()
	for i := 0; i < 8; i++ {
		out[i] = ip16[i] | (byte(hi>>(56-8*i)) &^ ipNet.Mask[i])
	}
	for i := 0; i < 8; i++ {
		out[8+i] = ip16[8+i] | (byte(lo>>(56-8*i)) &^ ipNet.Mask[8+i])
	}
	return out
}

// RemoveEmptyItem strips empty string elements.
func RemoveEmptyItem(arr []string) []string {
	result := make([]string, 0, len(arr))
	for _, str := range arr {
		if str != "" {
			result = append(result, str)
		}
	}
	return result
}
