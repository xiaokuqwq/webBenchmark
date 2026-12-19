//go:build !windows && !linux

package network

import "syscall"

func setRecvBuf(fd uintptr, bytes int) error {
	return syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF, bytes)
}

func bindToDevice(fd uintptr, iface string) error {
	return nil
}

func enableFreebind(fd uintptr, isIPv6 bool) error {
	return nil
}
