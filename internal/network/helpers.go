package network

import (
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"
)

type IPArray []string

func (i *IPArray) String() string {
	if i == nil {
		return ""
	}
	return strings.Join(*i, ",")
}

func (i *IPArray) Set(value string) error {
	v := strings.TrimSpace(value)
	if v == "" {
		return fmt.Errorf("empty address")
	}
	*i = append(*i, v)
	return nil
}

// RandIntn is a defensive wrapper around math/rand/v2.IntN (lock-free).
func RandIntn(n int) int {
	if n <= 0 {
		return 0
	}
	return rand.IntN(n)
}

// AppendIPv4 formats a packed uint32 IPv4 address into dst with zero allocations.
func AppendIPv4(dst []byte, v uint32) []byte {
	dst = strconv.AppendUint(dst, uint64(byte(v>>24)), 10)
	dst = append(dst, '.')
	dst = strconv.AppendUint(dst, uint64(byte(v>>16)), 10)
	dst = append(dst, '.')
	dst = strconv.AppendUint(dst, uint64(byte(v>>8)), 10)
	dst = append(dst, '.')
	dst = strconv.AppendUint(dst, uint64(byte(v)), 10)
	return dst
}

func GenerateRandomIPAddress() string {
	var buf [15]byte
	return string(AppendIPv4(buf[:0], rand.Uint32()))
}
