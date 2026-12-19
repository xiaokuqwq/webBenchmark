package network

import (
	"strings"
	"testing"
)

func TestIpArraySet(t *testing.T) {
	var ips IPArray
	if err := ips.Set("   "); err == nil {
		t.Fatal("expected an error for a blank address")
	}
	if err := ips.Set(" 10.0.0.1 "); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := ips.Set("10.0.0.2"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := ips.String(); got != "10.0.0.1,10.0.0.2" {
		t.Fatalf("unexpected join result: %q", got)
	}
}

func TestGenerateRandomIPAddress(t *testing.T) {
	for i := 0; i < 200; i++ {
		ip := GenerateRandomIPAddress()
		parts := strings.Split(ip, ".")
		if len(parts) != 4 {
			t.Fatalf("unexpected ip shape: %q", ip)
		}
	}
}
