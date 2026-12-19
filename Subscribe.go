package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

// Subscribe fetches the target URL from a subscription endpoint with bounded
// timeout, bounded body size, and clean connection teardown.
func Subscribe(subURL string) string {
	tr := &http.Transport{DisableKeepAlives: true}
	defer tr.CloseIdleConnections()
	client := &http.Client{Timeout: 10 * time.Second, Transport: tr}
	resp, err := client.Get(subURL)
	if err != nil {
		fmt.Fprintf(os.Stderr, "subscribe %s: %v\n", subURL, err)
		return ""
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		fmt.Fprintf(os.Stderr, "subscribe %s: %v\n", subURL, err)
		return ""
	}
	return strings.TrimSpace(string(body))
}

func subscribeLoop(ctx context.Context, subURL string) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		next := Subscribe(subURL)
		if next == "" {
			continue
		}
		if *detectLocation {
			if loc := GetHttpLocation(next); loc != "" {
				setTargetURL(loc)
				continue
			}
		}
		setTargetURL(next)
	}
}
