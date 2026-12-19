//go:build linux

package network

import (
	"golang.org/x/sys/unix"
)

func setRecvBuf(fd uintptr, bytes int) error {
	return unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_RCVBUF, bytes)
}

// bindToDevice binds a socket to a network interface name (requires CAP_NET_RAW or root;
// callers fall back to LocalAddr binding when EPERM is returned).
func bindToDevice(fd uintptr, iface string) error {
	if iface == "" {
		return nil
	}
	return unix.BindToDevice(int(fd), iface)
}

// enableFreebind allows binding a source IP from a routed subnet (e.g. an IPv6 /64)
// without pre-configuring every individual address on the host interface.
func enableFreebind(fd uintptr, isIPv6 bool) error {
	if isIPv6 {
		return unix.SetsockoptInt(int(fd), unix.SOL_IPV6, unix.IPV6_FREEBIND, 1)
	}
	return unix.SetsockoptInt(int(fd), unix.SOL_IP, unix.IP_FREEBIND, 1)
}
