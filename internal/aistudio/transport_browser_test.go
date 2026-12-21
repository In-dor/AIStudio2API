package aistudio

import (
	"context"
	"errors"
	"fmt"
	"io"
	stdhttp "net/http"
	"net/url"
	"testing"

	fhttp "github.com/Mag1cFall/fhttp"
	"github.com/Mag1cFall/fhttp/http2"
)

func TestIsAbnormalDisruption(t *testing.T) {
	cases := []struct {
		err  error
		want bool
	}{
		{nil, false},
		{io.EOF, false},
		{context.Canceled, false},
		{context.DeadlineExceeded, false},
		{fmt.Errorf("wrap: %w", io.EOF), false},
		{fmt.Errorf("wrap: %w", context.Canceled), false},
		{fmt.Errorf("wrap: %w", context.DeadlineExceeded), false},
		{io.ErrUnexpectedEOF, true},
		{errors.New("http2: client connection lost"), true},
		{errors.New("unexpected EOF"), true},
	}
	for _, tc := range cases {
		if got := isAbnormalDisruption(tc.err); got != tc.want {
			t.Errorf("isAbnormalDisruption(%v) = %v, want %v", tc.err, got, tc.want)
		}
	}
}

type errReadCloser struct {
	err error
}

func (r errReadCloser) Read(p []byte) (int, error) {
	return 0, r.err
}

func (r errReadCloser) Close() error {
	return nil
}

func TestPoolAddress(t *testing.T) {
	if got := poolAddress(nil); got != "" {
		t.Fatalf("poolAddress(nil) = %q, want empty", got)
	}
	cases := []struct {
		raw  string
		want string
	}{
		{"https://alkalimakersuite-pa.clients6.google.com/$rpc/test", "alkalimakersuite-pa.clients6.google.com:443"},
		{"http://example.com/path", "example.com:80"},
		{"https://example.com:8443/path", "example.com:8443"},
	}
	for _, tc := range cases {
		u, err := url.Parse(tc.raw)
		if err != nil {
			t.Fatal(err)
		}
		if got := poolAddress(u); got != tc.want {
			t.Errorf("poolAddress(%q) = %q, want %q", tc.raw, got, tc.want)
		}
	}
}

func TestBrowserResponseBodyAbnormalDisruption(t *testing.T) {
	targetAddr := "alkalimakersuite-pa.clients6.google.com:443"
	otherAddr := "waa-pa.clients6.google.com:443"
	anonKey := poolKey(targetAddr, requestClass{anonymous: true})

	pool := &firefoxConnPool{
		conns: map[string][]*http2.ClientConn{
			targetAddr: nil,
			otherAddr:  nil,
			anonKey:    nil,
		},
		experienced: map[*http2.ClientConn]bool{},
		added:       make(chan struct{}),
	}
	body := &browserResponseBody{
		body:    errReadCloser{err: io.ErrUnexpectedEOF},
		source:  &fhttp.Response{},
		trailer: stdhttp.Header{},
		pool:    pool,
		address: targetAddr,
		class:   requestClass{},
	}
	buf := make([]byte, 16)
	_, err := body.Read(buf)
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("expected ErrUnexpectedEOF, got %v", err)
	}
	pool.mu.Lock()
	_, targetStillPresent := pool.conns[targetAddr]
	_, otherStillPresent := pool.conns[otherAddr]
	_, anonStillPresent := pool.conns[anonKey]
	pool.mu.Unlock()
	if targetStillPresent {
		t.Fatalf("expected target host %q to be retired", targetAddr)
	}
	if !otherStillPresent {
		t.Fatalf("expected unrelated host %q to remain in pool", otherAddr)
	}
	if !anonStillPresent {
		t.Fatalf("expected anonymous class %q to remain in pool", anonKey)
	}

	// Normal EOF should not retire any host key
	pool = &firefoxConnPool{
		conns: map[string][]*http2.ClientConn{
			targetAddr: nil,
			otherAddr:  nil,
		},
		experienced: map[*http2.ClientConn]bool{},
		added:       make(chan struct{}),
	}
	body = &browserResponseBody{
		body:    errReadCloser{err: io.EOF},
		source:  &fhttp.Response{},
		trailer: stdhttp.Header{},
		pool:    pool,
		address: targetAddr,
		class:   requestClass{},
	}
	_, err = body.Read(buf)
	if !errors.Is(err, io.EOF) {
		t.Fatalf("expected EOF, got %v", err)
	}
	pool.mu.Lock()
	connsLen := len(pool.conns)
	pool.mu.Unlock()
	if connsLen != 2 {
		t.Fatalf("expected pool to retain all connections on EOF, but connsLen=%d", connsLen)
	}

	// Anonymous class abnormal disruption should retire only the anonymous key, preserving credentialed connections
	pool = &firefoxConnPool{
		conns: map[string][]*http2.ClientConn{
			targetAddr: nil,
			otherAddr:  nil,
			anonKey:    nil,
		},
		experienced: map[*http2.ClientConn]bool{},
		added:       make(chan struct{}),
	}
	body = &browserResponseBody{
		body:    errReadCloser{err: io.ErrUnexpectedEOF},
		source:  &fhttp.Response{},
		trailer: stdhttp.Header{},
		pool:    pool,
		address: targetAddr,
		class:   requestClass{anonymous: true},
	}
	_, err = body.Read(buf)
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("expected ErrUnexpectedEOF for anonymous read, got %v", err)
	}
	pool.mu.Lock()
	_, targetStillPresent = pool.conns[targetAddr]
	_, otherStillPresent = pool.conns[otherAddr]
	_, anonStillPresent = pool.conns[anonKey]
	pool.mu.Unlock()
	if !targetStillPresent {
		t.Fatalf("expected credentialed host %q to remain when anonymous class retires", targetAddr)
	}
	if !otherStillPresent {
		t.Fatalf("expected unrelated host %q to remain when anonymous class retires", otherAddr)
	}
	if anonStillPresent {
		t.Fatalf("expected anonymous key %q to be retired", anonKey)
	}

	// context.Canceled 与 context.DeadlineExceeded 不应触发 pool.retire，连接池应保持完整
	for _, cancelErr := range []error{
		context.Canceled,
		fmt.Errorf("stream canceled: %w", context.Canceled),
		context.DeadlineExceeded,
		fmt.Errorf("stream timeout: %w", context.DeadlineExceeded),
	} {
		pool = &firefoxConnPool{
			conns: map[string][]*http2.ClientConn{
				targetAddr: nil,
				otherAddr:  nil,
				anonKey:    nil,
			},
			experienced: map[*http2.ClientConn]bool{},
			added:       make(chan struct{}),
		}
		body = &browserResponseBody{
			body:    errReadCloser{err: cancelErr},
			source:  &fhttp.Response{},
			trailer: stdhttp.Header{},
			pool:    pool,
			address: targetAddr,
			class:   requestClass{},
		}
		_, err = body.Read(buf)
		if !errors.Is(err, cancelErr) {
			t.Fatalf("expected %v, got %v", cancelErr, err)
		}
		pool.mu.Lock()
		_, targetStillPresent = pool.conns[targetAddr]
		_, otherStillPresent = pool.conns[otherAddr]
		_, anonStillPresent = pool.conns[anonKey]
		pool.mu.Unlock()
		if !targetStillPresent || !otherStillPresent || !anonStillPresent {
			t.Fatalf("err %v should NOT retire any pool key (target=%v other=%v anon=%v)", cancelErr, targetStillPresent, otherStillPresent, anonStillPresent)
		}
	}
}

func TestBrowserResponseBodySyncTrailerNilSource(t *testing.T) {
	body := &browserResponseBody{
		body:    errReadCloser{err: io.EOF},
		source:  nil,
		trailer: stdhttp.Header{"X-Old": {"keep"}},
	}
	buf := make([]byte, 8)
	if _, err := body.Read(buf); !errors.Is(err, io.EOF) {
		t.Fatalf("expected io.EOF, got %v", err)
	}
	if err := body.Close(); err != nil {
		t.Fatalf("unexpected Close error: %v", err)
	}
	body.syncTrailer()
	if got := body.trailer.Get("X-Old"); got != "keep" {
		t.Fatalf("expected trailer to remain untouched when source is nil, got %q", got)
	}
}
