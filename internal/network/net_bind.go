package network

import (
	"fmt"
	"net"
	"syscall"
)

// ResolveInterfaceIP returns a usable IP on the named network interface matching family (fixes #18, #20).
func ResolveInterfaceIP(name string, family Family) (net.IP, error) {
	ifi, err := net.InterfaceByName(name)
	if err != nil {
		return nil, fmt.Errorf("interface %q: %w", name, err)
	}
	addrs, err := ifi.Addrs()
	if err != nil {
		return nil, fmt.Errorf("interface %q addrs: %w", name, err)
	}
	var fallback net.IP
	for _, a := range addrs {
		var ip net.IP
		switch v := a.(type) {
		case *net.IPNet:
			ip = v.IP
		case *net.IPAddr:
			ip = v.IP
		}
		if ip == nil {
			continue
		}
		isV4 := ip.To4() != nil
		if family == FamilyIPv4 && !isV4 {
			continue
		}
		if family == FamilyIPv6 && isV4 {
			continue
		}
		if !ip.IsLinkLocalUnicast() && !ip.IsLinkLocalMulticast() {
			return ip, nil
		}
		if fallback == nil {
			fallback = ip
		}
	}
	if fallback != nil {
		return fallback, nil
	}
	return nil, fmt.Errorf("interface %q has no matching %s address", name, family)
}

// makeSocketControl builds a net.Dialer.Control callback applying -rcvbuf, -iface, and -src-cidr freebind.
func makeSocketControl(rcvBuf int, iface string, srcCIDR *net.IPNet) func(network, address string, c syscall.RawConn) error {
	if rcvBuf <= 0 && iface == "" && srcCIDR == nil {
		return nil
	}
	isV6 := srcCIDR != nil && srcCIDR.IP.To4() == nil
	return func(_, _ string, c syscall.RawConn) error {
		var sockErr error
		if err := c.Control(func(fd uintptr) {
			if rcvBuf > 0 {
				if err := setRecvBuf(fd, rcvBuf); err != nil {
					sockErr = err
					return
				}
			}
			if iface != "" {
				// Best-effort SO_BINDTODEVICE; unprivileged users still bind via LocalAddr.
				_ = bindToDevice(fd, iface)
			}
			if srcCIDR != nil {
				_ = enableFreebind(fd, isV6)
			}
		}); err != nil {
			return err
		}
		return sockErr
	}
}
