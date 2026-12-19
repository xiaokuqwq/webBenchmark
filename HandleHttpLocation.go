package main

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"time"
)

// GetHttpLocation returns the first redirect Location header for rawURL without following redirects.
func GetHttpLocation(rawURL string) string {
	tr := &http.Transport{DisableKeepAlives: true}
	defer tr.CloseIdleConnections()
	client := &http.Client{
		Timeout:   10 * time.Second,
		Transport: tr,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	resp, err := client.Get(rawURL)
	if err != nil {
		return ""
	}
	io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	resp.Body.Close()

	loc := resp.Header.Get("Location")
	if loc == "" {
		return ""
	}
	return resolveLocation(rawURL, loc)
}

func resolveLocation(base, loc string) string {
	b, err := url.Parse(base)
	if err != nil {
		return loc
	}
	ref, err := url.Parse(loc)
	if err != nil {
		return loc
	}
	return b.ResolveReference(ref).String()
}

func refreshLocationLoop(ctx context.Context, rawURL string) {
	ticker := time.NewTicker(60 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if loc := GetHttpLocation(rawURL); loc != "" {
			setTargetURL(loc)
		} else {
			setTargetURL(rawURL)
		}
	}
}
