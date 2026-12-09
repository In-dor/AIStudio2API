package aistudio

import (
	"context"
	"errors"
	"fmt"
	"io"
	stdhttp "net/http"
	"net/url"
	"reflect"
	"testing"
	"time"

	fhttp "github.com/Mag1cFall/fhttp"
	"github.com/Mag1cFall/fhttp/http2"
	tls "github.com/bogdanfinn/utls"
)

// TestBrowserRoundTripperFirefoxHTTP2 验证浏览器传输使用 Firefox 159 的 HTTP/2 帧参数、ClientHello 标识、按请求类别的 HEADERS 优先级与 PING 保活
func TestBrowserRoundTripperFirefoxHTTP2(t *testing.T) {
	roundTripper, err := newBrowserRoundTripper("")
	if err != nil {
		t.Fatal(err)
	}
	transport := roundTripper.(*browserRoundTripper).transport
	if transport.ReadIdleTimeout != 58*time.Second || transport.PingTimeout != 8*time.Second {
		t.Fatalf("PING 阈值=%s 超时=%s，应为 58s 与 8s", transport.ReadIdleTimeout, transport.PingTimeout)
	}
	settings := map[http2.SettingID]uint32{http2.SettingHeaderTableSize: 65536, http2.SettingEnablePush: 0, http2.SettingInitialWindowSize: 131072, http2.SettingMaxFrameSize: 16384}
	order := []http2.SettingID{http2.SettingHeaderTableSize, http2.SettingEnablePush, http2.SettingInitialWindowSize, http2.SettingMaxFrameSize}
	if !reflect.DeepEqual(transport.Settings, settings) || !reflect.DeepEqual(transport.SettingsOrder, order) {
		t.Fatalf("SETTINGS=%v 顺序=%v，应为 Firefox 159 的 %v 顺序 %v", transport.Settings, transport.SettingsOrder, settings, order)
	}
	if transport.ConnectionFlow != 12517377 || transport.StreamWindowUpdate != 12451840 || transport.WindowUpdateThreshold != 4<<20 || transport.InitialStreamID != 3 {
		t.Fatalf("连接窗口=%d 流窗口增量=%d 补窗阈值=%d 首个流=%d，应为 Firefox 159 的 12517377、12451840、4 MiB 与 3", transport.ConnectionFlow, transport.StreamWindowUpdate, transport.WindowUpdateThreshold, transport.InitialStreamID)
	}
	if !reflect.DeepEqual(transport.PseudoHeaderOrder, []string{":method", ":path", ":authority", ":scheme"}) {
		t.Fatalf("伪头顺序=%v，应为 Firefox 159 的 m,p,a,s", transport.PseudoHeaderOrder)
	}
	hello := firefox159ClientHello(0)
	if hello.Client != "Firefox" || hello.Version != "159" {
		t.Fatalf("ClientHello 标识=%s/%s，应为 Firefox/159", hello.Client, hello.Version)
	}
	spec0, err := hello.SpecFactory()
	if err != nil {
		t.Fatalf("firefox159ClientHello(0) SpecFactory: %v", err)
	}
	hasTicket0, hasPSK0 := false, false
	for _, ext := range spec0.Extensions {
		switch ext.(type) {
		case *tls.SessionTicketExtension:
			hasTicket0 = true
		case *tls.UtlsPreSharedKeyExtension:
			hasPSK0 = true
		}
	}
	if !hasTicket0 || hasPSK0 {
		t.Fatalf("psk=0 扩展异常: hasTicket=%v hasPSK=%v", hasTicket0, hasPSK0)
	}
	specPSK, err := firefox159ClientHello(64).SpecFactory()
	if err != nil {
		t.Fatalf("firefox159ClientHello(64) SpecFactory: %v", err)
	}
	hasTicketPSK, hasPSK := false, false
	for _, ext := range specPSK.Extensions {
		switch ext.(type) {
		case *tls.SessionTicketExtension:
			hasTicketPSK = true
		case *tls.UtlsPreSharedKeyExtension:
			hasPSK = true
		}
	}
	if hasTicketPSK || !hasPSK {
		t.Fatalf("psk>0 扩展异常: hasTicket=%v hasPSK=%v", hasTicketPSK, hasPSK)
	}
	for _, item := range []struct {
		dest     string
		priority string
		weight   uint8
	}{{"document", "u=0, i", 41}, {"empty", "u=0", 41}, {"empty", "", 21}, {"script", "", 21}, {"image", "u=5, i", 11}} {
		header := fhttp.Header{"Sec-Fetch-Dest": {item.dest}}
		if item.priority != "" {
			header.Set("Priority", item.priority)
		}
		if got := firefoxStreamPriority(header); got != (http2.PriorityParam{Weight: item.weight}) {
			t.Fatalf("Sec-Fetch-Dest=%s Priority=%q 的头部优先级=%+v，Firefox 159 的权重字节为 %d", item.dest, item.priority, got, item.weight)
		}
	}
}

// TestOrderedHeaderNamesRotateCookies 验证 accounts.google.com 带 Pragma 请求使用 rotateCookiesHeaderOrder（referer 在 content-type 之前），其他主机保持 noStoreFetchHeaderOrder
func TestOrderedHeaderNamesRotateCookies(t *testing.T) {
	headers := fhttp.Header{
		"User-Agent":      {"Mozilla/5.0"},
		"Accept":          {"*/*"},
		"Accept-Language": {"en-US,en;q=0.9"},
		"Accept-Encoding": {"gzip, deflate, br, zstd"},
		"Referer":         {"https://accounts.google.com/RotateCookiesPage"},
		"Content-Type":    {"application/json"},
		"Content-Length":  {"12"},
		"Origin":          {"https://accounts.google.com"},
		"Cookie":          {"SID=abc"},
		"Sec-Fetch-Dest":  {"empty"},
		"Sec-Fetch-Mode":  {"cors"},
		"Sec-Fetch-Site":  {"same-origin"},
		"Priority":        {"u=4"},
		"Pragma":          {"no-cache"},
		"Cache-Control":   {"no-cache"},
		"Te":              {"trailers"},
	}

	gotRotate := orderedHeaderNames(headers, "accounts.google.com")
	if !reflect.DeepEqual(gotRotate, rotateCookiesHeaderOrder) {
		t.Fatalf("accounts.google.com Pragma 头顺序 = %v，应为 rotateCookiesHeaderOrder %v", gotRotate, rotateCookiesHeaderOrder)
	}

	gotOther := orderedHeaderNames(headers, "alkalimakersuite-pa.clients6.google.com")
	if !reflect.DeepEqual(gotOther, noStoreFetchHeaderOrder) {
		t.Fatalf("非 accounts.google.com Pragma 头顺序 = %v，应为 noStoreFetchHeaderOrder %v", gotOther, noStoreFetchHeaderOrder)
	}
}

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
