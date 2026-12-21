package camoufoxnative

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestSanitizeBrowseURL(t *testing.T) {
	cases := []struct {
		raw  string
		want string
		ok   bool
	}{
		{raw: "https://aistudio.google.com/library", want: "https://aistudio.google.com/library", ok: true},
		{raw: "http://example.com/foo?a=1", want: "http://example.com/foo?a=1", ok: true},
		{raw: "  aistudio.google.com/prompts/new_chat  ", want: "https://aistudio.google.com/prompts/new_chat", ok: true},
		{raw: "google.com", want: "https://google.com", ok: true},
		{raw: "example.com:8443/path", want: "https://example.com:8443/path", ok: true},
		{raw: "HTTPS://MyAccount.Google.com/", want: "https://MyAccount.Google.com/", ok: true},
		{raw: "javascript:alert(1)", ok: false},
		{raw: "JavaScript:void(0)", ok: false},
		{raw: "file:///etc/passwd", ok: false},
		{raw: "file:/etc/passwd", ok: false},
		{raw: "about:config", ok: false},
		{raw: "about:blank", ok: false},
		{raw: "data:text/html,<script>alert(1)</script>", ok: false},
		{raw: "chrome://settings", ok: false},
		{raw: "ftp://example.com/file", ok: false},
		{raw: "ws://localhost:8080", ok: false},
		{raw: "//evil.com/path", ok: false},
		{raw: "https://", ok: false},
		{raw: "http://", ok: false},
		{raw: "", ok: false},
		{raw: "   ", ok: false},
		{raw: "not a valid url", ok: false},
	}
	for _, tc := range cases {
		got, ok := sanitizeBrowseURL(tc.raw)
		if ok != tc.ok || got != tc.want {
			t.Errorf("sanitizeBrowseURL(%q) = (%q, %v), want (%q, %v)", tc.raw, got, ok, tc.want, tc.ok)
		}
	}
}

func TestResolveBrowseStartURL(t *testing.T) {
	cases := []struct {
		raw      string
		authUser int
		want     string
	}{
		{raw: "", authUser: 0, want: "https://aistudio.google.com/prompts/new_chat"},
		{raw: "", authUser: 2, want: "https://aistudio.google.com/u/2/prompts/new_chat"},
		{raw: "/library", authUser: 0, want: "https://aistudio.google.com/library"},
		{raw: "/library", authUser: 2, want: "https://aistudio.google.com/u/2/library"},
		{raw: "/verify-account", authUser: 1, want: "https://aistudio.google.com/u/1/verify-account"},
		{raw: "/u/3/library", authUser: 2, want: "https://aistudio.google.com/u/3/library"},
		{raw: "https://aistudio.google.com/library", authUser: 2, want: "https://aistudio.google.com/u/2/library"},
		{raw: "https://myaccount.google.com/permissions", authUser: 2, want: "https://myaccount.google.com/permissions"},
		{raw: "javascript:alert(1)", authUser: 0, want: "https://aistudio.google.com/prompts/new_chat"},
		{raw: "//evil.com", authUser: 1, want: "https://aistudio.google.com/u/1/prompts/new_chat"},
	}
	for _, tc := range cases {
		if got := resolveBrowseStartURL(tc.raw, tc.authUser); got != tc.want {
			t.Errorf("resolveBrowseStartURL(%q, %d) = %q, want %q", tc.raw, tc.authUser, got, tc.want)
		}
	}
}

func TestLiveViewLaunchFlagsInvariants(t *testing.T) {
	opts := Options{
		StorageStatePath: "/tmp/account/storage-state.json",
		Headless:         true,
		SharedBrowser:    true,
		liveView:         true,
	}
	if chromeSystemAccess(opts) {
		t.Fatal("chromeSystemAccess must be false for interactive LiveView sessions")
	}
	if canShareBrowser(opts) {
		t.Fatal("canShareBrowser must be false for interactive LiveView sessions")
	}
}

type recordedBiDiCommand struct {
	Method string
	Params map[string]any
}

type mockBiDiServer struct {
	server  *httptest.Server
	mu      sync.Mutex
	conn    *websocket.Conn
	writeMu sync.Mutex
	cmds    []recordedBiDiCommand
	cmdCh   chan recordedBiDiCommand
}

func newMockBiDiServer(t *testing.T) *mockBiDiServer {
	t.Helper()
	mock := &mockBiDiServer{
		cmdCh: make(chan recordedBiDiCommand, 64),
	}
	upgrader := websocket.Upgrader{}
	mock.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		mock.mu.Lock()
		mock.conn = conn
		mock.mu.Unlock()
		defer conn.Close()
		for {
			var req map[string]any
			if err := conn.ReadJSON(&req); err != nil {
				return
			}
			method, _ := req["method"].(string)
			params, _ := req["params"].(map[string]any)
			rec := recordedBiDiCommand{Method: method, Params: params}
			mock.mu.Lock()
			mock.cmds = append(mock.cmds, rec)
			mock.mu.Unlock()
			select {
			case mock.cmdCh <- rec:
			default:
			}
			result := map[string]any{}
			if method == "browsingContext.captureScreenshot" {
				// Return tiny invalid/minimal failure so frame loop stays quiet during control tests
				mock.writeJSON(map[string]any{"type": "error", "id": req["id"], "error": "unsupported", "message": "skip"})
				continue
			}
			mock.writeJSON(map[string]any{"type": "success", "id": req["id"], "result": result})
		}
	}))
	t.Cleanup(mock.server.Close)
	return mock
}

func (m *mockBiDiServer) wsURL() string {
	return "ws" + strings.TrimPrefix(m.server.URL, "http")
}

func (m *mockBiDiServer) writeJSON(payload any) {
	m.mu.Lock()
	conn := m.conn
	m.mu.Unlock()
	if conn == nil {
		return
	}
	m.writeMu.Lock()
	defer m.writeMu.Unlock()
	_ = conn.WriteJSON(payload)
}

func (m *mockBiDiServer) emitEvent(method string, params map[string]any) {
	m.writeJSON(map[string]any{
		"type":   "event",
		"method": method,
		"params": params,
	})
}

func (m *mockBiDiServer) waitCommand(t *testing.T, wantMethod string) recordedBiDiCommand {
	t.Helper()
	deadline := time.After(3 * time.Second)
	for {
		select {
		case cmd := <-m.cmdCh:
			if cmd.Method == wantMethod {
				return cmd
			}
		case <-deadline:
			t.Fatalf("timed out waiting for BiDi command %q", wantMethod)
		}
	}
}

func (m *mockBiDiServer) recordedMethods() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	methods := make([]string, len(m.cmds))
	for i, c := range m.cmds {
		methods[i] = c.Method
	}
	return methods
}

func readViewerMessagesUntil(t *testing.T, conn *websocket.Conn, match func(map[string]any) bool) map[string]any {
	t.Helper()
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	defer func() { _ = conn.SetReadDeadline(time.Time{}) }()
	for {
		msgType, data, err := conn.ReadMessage()
		if err != nil {
			t.Fatalf("read viewer WS message: %v", err)
		}
		if msgType != websocket.TextMessage {
			continue
		}
		var payload map[string]any
		if err := json.Unmarshal(data, &payload); err != nil {
			t.Fatalf("unmarshal viewer message: %v", err)
		}
		if match(payload) {
			return payload
		}
	}
}

func TestLiveViewTabsControlAndBroadcast(t *testing.T) {
	bidi := newMockBiDiServer(t)
	bidiConn, _, err := websocket.DefaultDialer.Dial(bidi.wsURL(), nil)
	if err != nil {
		t.Fatalf("dial mock BiDi: %v", err)
	}
	defer bidiConn.Close()
	client := newBiDiClient(bidiConn, nil)

	view := NewLiveView()
	view.SetBrowsing()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stopView, err := view.attach(ctx, client, "tab-1")
	if err != nil {
		t.Fatalf("attach LiveView: %v", err)
	}
	defer stopView()
	bidi.waitCommand(t, "session.subscribe")

	// Start LiveView WS endpoint
	upgrader := websocket.Upgrader{}
	viewerSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		_ = view.Serve(r.Context(), conn)
	}))
	defer viewerSrv.Close()
	viewerURL := "ws" + strings.TrimPrefix(viewerSrv.URL, "http")

	v1, _, err := websocket.DefaultDialer.Dial(viewerURL, nil)
	if err != nil {
		t.Fatalf("dial viewer 1: %v", err)
	}
	defer v1.Close()

	// Expect status="browsing" and initial tabs message
	statusMsg := readViewerMessagesUntil(t, v1, func(m map[string]any) bool { return m["type"] == "status" })
	if statusMsg["status"] != liveViewBrowsing {
		t.Fatalf("initial status = %v, want %q", statusMsg["status"], liveViewBrowsing)
	}
	tabsMsg := readViewerMessagesUntil(t, v1, func(m map[string]any) bool { return m["type"] == "tabs" })
	if tabsMsg["active"] != "tab-1" {
		t.Fatalf("initial tabs active = %v, want tab-1", tabsMsg["active"])
	}

	// Child iframe contextCreated must be ignored
	bidi.emitEvent("browsingContext.contextCreated", map[string]any{
		"context": "iframe-1",
		"parent":  "tab-1",
		"url":     "https://accounts.google.com/iframe",
	})
	// Top-level popup contextCreated must auto-focus tab-2 and broadcast tabs
	bidi.emitEvent("browsingContext.contextCreated", map[string]any{
		"context": "tab-2",
		"parent":  nil,
		"url":     "https://accounts.google.com/o/oauth2/v2/auth",
	})
	tabsMsg = readViewerMessagesUntil(t, v1, func(m map[string]any) bool {
		return m["type"] == "tabs" && m["active"] == "tab-2"
	})
	rawTabs, _ := tabsMsg["tabs"].([]any)
	if len(rawTabs) != 2 {
		t.Fatalf("tabs count = %d, want 2 (iframe must be excluded): %+v", len(rawTabs), rawTabs)
	}

	// Manual switch to tab-1
	if err := v1.WriteJSON(map[string]any{"type": "tab", "action": "select", "context": "tab-1"}); err != nil {
		t.Fatalf("send tab select: %v", err)
	}
	actCmd := bidi.waitCommand(t, "browsingContext.activate")
	if actCmd.Params["context"] != "tab-1" {
		t.Fatalf("activate context = %v, want tab-1", actCmd.Params["context"])
	}
	readViewerMessagesUntil(t, v1, func(m map[string]any) bool {
		return m["type"] == "tabs" && m["active"] == "tab-1"
	})

	// Navigate: blocked schemes ignored, bare domain normalized to https://
	_ = v1.WriteJSON(map[string]any{"type": "navigate", "url": "javascript:alert(1)"})
	_ = v1.WriteJSON(map[string]any{"type": "navigate", "url": "file:///etc/passwd"})
	_ = v1.WriteJSON(map[string]any{"type": "navigate", "url": "aistudio.google.com/library"})
	navCmd := bidi.waitCommand(t, "browsingContext.navigate")
	if navCmd.Params["context"] != "tab-1" || navCmd.Params["url"] != "https://aistudio.google.com/library" || navCmd.Params["wait"] != "none" {
		t.Fatalf("unexpected navigate params: %+v", navCmd.Params)
	}

	// History commands: back, forward, reload
	_ = v1.WriteJSON(map[string]any{"type": "history", "action": "back"})
	backCmd := bidi.waitCommand(t, "browsingContext.traverseHistory")
	if backCmd.Params["context"] != "tab-1" || backCmd.Params["delta"] != float64(-1) {
		t.Fatalf("unexpected back params: %+v", backCmd.Params)
	}
	_ = v1.WriteJSON(map[string]any{"type": "history", "action": "forward"})
	fwdCmd := bidi.waitCommand(t, "browsingContext.traverseHistory")
	if fwdCmd.Params["context"] != "tab-1" || fwdCmd.Params["delta"] != float64(1) {
		t.Fatalf("unexpected forward params: %+v", fwdCmd.Params)
	}
	_ = v1.WriteJSON(map[string]any{"type": "history", "action": "reload"})
	reloadCmd := bidi.waitCommand(t, "browsingContext.reload")
	if reloadCmd.Params["context"] != "tab-1" || reloadCmd.Params["wait"] != "none" {
		t.Fatalf("unexpected reload params: %+v", reloadCmd.Params)
	}

	// Close tab-2 (allowed, >1 tabs)
	_ = v1.WriteJSON(map[string]any{"type": "tab", "action": "close", "context": "tab-2"})
	closeCmd := bidi.waitCommand(t, "browsingContext.close")
	if closeCmd.Params["context"] != "tab-2" {
		t.Fatalf("close context = %v, want tab-2", closeCmd.Params["context"])
	}
	tabsMsg = readViewerMessagesUntil(t, v1, func(m map[string]any) bool {
		if m["type"] != "tabs" {
			return false
		}
		list, _ := m["tabs"].([]any)
		return len(list) == 1
	})
	if tabsMsg["active"] != "tab-1" {
		t.Fatalf("active after closing tab-2 = %v, want tab-1", tabsMsg["active"])
	}

	// Attempt to close sole remaining tab-1: must be blocked!
	_ = v1.WriteJSON(map[string]any{"type": "tab", "action": "close", "context": "tab-1"})
	// Send a sentinel history reload so we know runInputs processed the blocked close already
	_ = v1.WriteJSON(map[string]any{"type": "history", "action": "reload"})
	bidi.waitCommand(t, "browsingContext.reload")
	if got := view.activeContext(); got != "tab-1" {
		t.Fatalf("activeContext after blocked sole-tab close = %q, want tab-1", got)
	}
	closeCount := 0
	for _, m := range bidi.recordedMethods() {
		if m == "browsingContext.close" {
			closeCount++
		}
	}
	if closeCount != 1 {
		t.Fatalf("browsingContext.close call count = %d, want 1 (sole tab close must be ignored)", closeCount)
	}

	// Test contextDestroyed snapping active back when active tab closes
	bidi.emitEvent("browsingContext.contextCreated", map[string]any{"context": "tab-3", "parent": nil, "url": "https://example.com"})
	readViewerMessagesUntil(t, v1, func(m map[string]any) bool { return m["type"] == "tabs" && m["active"] == "tab-3" })
	bidi.emitEvent("browsingContext.contextDestroyed", map[string]any{"context": "tab-3"})
	readViewerMessagesUntil(t, v1, func(m map[string]any) bool { return m["type"] == "tabs" && m["active"] == "tab-1" })

	// Disconnect viewer 1 and verify presence tracking
	_ = v1.Close()
	deadline := time.Now().Add(2 * time.Second)
	for view.HasViewer() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if view.HasViewer() {
		t.Fatal("expected HasViewer() == false after viewer disconnect")
	}
	if !view.HasHadViewer() {
		t.Fatal("expected HasHadViewer() == true after viewer connected")
	}
	if view.ViewerDisconnectedSince().IsZero() {
		t.Fatal("expected non-zero ViewerDisconnectedSince() after disconnect")
	}

	// Reconnect viewer 2 and verify immediate tabs broadcast + finish signal
	v2, _, err := websocket.DefaultDialer.Dial(viewerURL, nil)
	if err != nil {
		t.Fatalf("dial viewer 2: %v", err)
	}
	defer v2.Close()
	readViewerMessagesUntil(t, v2, func(m map[string]any) bool { return m["type"] == "tabs" && m["active"] == "tab-1" })
	if !view.HasViewer() || !view.ViewerDisconnectedSince().IsZero() {
		t.Fatal("expected HasViewer() == true and zero disconnectedAt after viewer reconnect")
	}

	// Send finish over WS and verify FinishCh closes cleanly & RequestFinish is idempotent
	select {
	case <-view.FinishCh():
		t.Fatal("FinishCh closed prematurely")
	default:
	}
	if err := v2.WriteJSON(map[string]any{"type": "finish"}); err != nil {
		t.Fatalf("send finish: %v", err)
	}
	select {
	case <-view.FinishCh():
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for FinishCh to close after WS finish")
	}
	view.RequestFinish() // idempotent second call must not panic

	// Verify none of the blocked URLs ever reached browsingContext.navigate
	bidi.mu.Lock()
	defer bidi.mu.Unlock()
	for _, cmd := range bidi.cmds {
		if cmd.Method == "browsingContext.navigate" {
			u, _ := cmd.Params["url"].(string)
			if !slices.Contains([]string{"https://aistudio.google.com/library"}, u) {
				t.Fatalf("unexpected navigate URL sent to BiDi: %q", u)
			}
		}
	}
}
