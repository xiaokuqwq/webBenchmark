package main

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"sync"

	"golang.org/x/term"
)

// terminalWriter buffers a single TUI frame and redraws in place on TTYs.
// Replaces the unmaintained apoorvam/goterminal package.
type terminalWriter struct {
	mu    sync.Mutex
	out   io.Writer
	buf   bytes.Buffer
	lines int
	isTTY bool
}

func newTerminalWriter(out io.Writer) *terminalWriter {
	isTTY := false
	if f, ok := out.(*os.File); ok {
		isTTY = term.IsTerminal(int(f.Fd()))
	}
	return &terminalWriter{out: out, isTTY: isTTY}
}

func (w *terminalWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

func (w *terminalWriter) Clear() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.isTTY || w.lines == 0 {
		return
	}
	for i := 0; i < w.lines; i++ {
		fmt.Fprint(w.out, "\x1b[1A\x1b[2K\r")
	}
	w.lines = 0
}

func (w *terminalWriter) Print() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	data := w.buf.Bytes()
	if len(data) == 0 {
		return nil
	}
	w.lines = bytes.Count(data, []byte{'\n'})
	_, err := w.out.Write(data)
	w.buf.Reset()
	return err
}

func (w *terminalWriter) Reset() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.buf.Reset()
	w.lines = 0
}
