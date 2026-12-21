package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Mag1cFall/AIStudio2API/internal/camoufoxnative"
)

type browseStubAdmin struct {
	AdminService
	mu       sync.Mutex
	accounts []AdminAccount
	started  chan browseCall
}

type browseCall struct {
	ctx      context.Context
	id       string
	startURL string
	view     *camoufoxnative.LiveView
	finishCh <-chan struct{}
	done     chan browseOutcome
}

type browseOutcome struct {
	finished bool
	canceled bool
}

func (a *browseStubAdmin) Accounts(context.Context) ([]AdminAccount, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]AdminAccount(nil), a.accounts...), nil
}

func (a *browseStubAdmin) OpenAccountBrowser(ctx context.Context, id string, startURL string, view *camoufoxnative.LiveView) (AdminAccount, error) {
	finishCh := TaskFinishChannel(ctx)
	done := make(chan browseOutcome, 1)
	a.started <- browseCall{
		ctx:      ctx,
		id:       id,
		startURL: startURL,
		view:     view,
		finishCh: finishCh,
		done:     done,
	}
	select {
	case <-finishCh:
		done <- browseOutcome{finished: true}
		return AdminAccount{ID: id, Label: id, State: "ready", Drive: "granted"}, nil
	case <-ctx.Done():
		done <- browseOutcome{canceled: true}
		return AdminAccount{}, ctx.Err()
	}
}

func browseTestSession(t *testing.T, handler http.Handler) *http.Cookie {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1:2048/api/auth/login", strings.NewReader(`{"username":"admin","password":"secret"}`))
	req.RemoteAddr = "203.0.113.10:12345"
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	cookies := rec.Result().Cookies()
	if rec.Code != http.StatusOK || len(cookies) == 0 {
		t.Fatalf("admin login failed: status=%d body=%s", rec.Code, rec.Body.String())
	}
	return cookies[0]
}

func TestBrowseAccountAndFinishEndpoints(t *testing.T) {
	admin := &browseStubAdmin{
		started: make(chan browseCall, 4),
	}
	handler := NewHandler(nil, Config{
		Admin:            admin,
		AdminAuthEnabled: true,
		AdminUsername:    "admin",
		AdminPassword:    "secret",
	})
	sessionCookie := browseTestSession(t, handler)
	doReq := func(method, path, body string) *httptest.ResponseRecorder {
		var reader *strings.Reader
		if body != "" {
			reader = strings.NewReader(body)
		} else {
			reader = strings.NewReader("")
		}
		req := httptest.NewRequest(method, "http://127.0.0.1:2048"+path, reader)
		req.RemoteAddr = "203.0.113.10:12345"
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		req.AddCookie(sessionCookie)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}

	// 1. Start browse session with explicit view & start URL (remote IP so LiveView is acquired)
	rec := doReq(http.MethodPost, "/api/accounts/alice@example.com/browser", `{"view":"view-abc","url":"/library"}`)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("POST /browser status = %d, body = %s", rec.Code, rec.Body.String())
	}
	var startResp struct {
		Task AccountTask `json:"task"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &startResp); err != nil {
		t.Fatalf("decode start response: %v", err)
	}
	if startResp.Task.ID == "" || startResp.Task.Kind != "browse" || startResp.Task.View != "view-abc" {
		t.Fatalf("unexpected task: %+v", startResp.Task)
	}
	if len(startResp.Task.Items) != 1 || startResp.Task.Items[0].Label != "alice@example.com" {
		t.Fatalf("unexpected task items: %+v", startResp.Task.Items)
	}

	var call browseCall
	select {
	case call = <-admin.started:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for OpenAccountBrowser call")
	}
	if call.id != "alice@example.com" || call.startURL != "/library" || call.view == nil || call.finishCh == nil {
		t.Fatalf("unexpected OpenAccountBrowser args: id=%q url=%q view=%v finishCh=%v", call.id, call.startURL, call.view != nil, call.finishCh != nil)
	}

	// 2. Finish unknown task returns 404 task_not_found
	nfRec := doReq(http.MethodPost, "/api/accounts/tasks/does-not-exist/finish", "")
	if nfRec.Code != http.StatusNotFound || !strings.Contains(nfRec.Body.String(), `"task_not_found"`) {
		t.Fatalf("finish unknown task: status=%d body=%s", nfRec.Code, nfRec.Body.String())
	}

	// 3. Finish active browse task returns 204, signals both finishCh and LiveView.FinishCh, and transitions task to done
	finRec := doReq(http.MethodPost, "/api/accounts/tasks/"+startResp.Task.ID+"/finish", "")
	if finRec.Code != http.StatusNoContent {
		t.Fatalf("POST /tasks/{id}/finish status = %d, body = %s", finRec.Code, finRec.Body.String())
	}
	select {
	case outcome := <-call.done:
		if !outcome.finished || outcome.canceled {
			t.Fatalf("expected finished outcome, got %+v", outcome)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for browse finish")
	}
	select {
	case <-call.view.FinishCh():
	default:
		t.Fatal("expected LiveView.FinishCh() to be closed on REST finish")
	}

	// Poll GET /api/accounts/tasks until task reaches done
	deadline := time.Now().Add(2 * time.Second)
	reachedDone := false
	for time.Now().Before(deadline) {
		listRec := doReq(http.MethodGet, "/api/accounts/tasks", "")
		var listed struct {
			Tasks []AccountTask `json:"tasks"`
		}
		if err := json.Unmarshal(listRec.Body.Bytes(), &listed); err == nil {
			for _, task := range listed.Tasks {
				if task.ID == startResp.Task.ID && task.State == "done" && len(task.Items) == 1 && task.Items[0].State == "done" {
					reachedDone = true
					break
				}
			}
		}
		if reachedDone {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !reachedDone {
		t.Fatal("expected browse task to remain listed with state=done after finish")
	}

	// 4. Empty body + cancel via DELETE /api/accounts/tasks/{id} cancels ctx without closing finishCh
	rec2 := doReq(http.MethodPost, "/api/accounts/bob@example.com/browser", "")
	if rec2.Code != http.StatusAccepted {
		t.Fatalf("POST /browser (empty body) status = %d, body = %s", rec2.Code, rec2.Body.String())
	}
	var resp2 struct {
		Task AccountTask `json:"task"`
	}
	if err := json.Unmarshal(rec2.Body.Bytes(), &resp2); err != nil {
		t.Fatalf("decode second start response: %v", err)
	}
	var call2 browseCall
	select {
	case call2 = <-admin.started:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for second OpenAccountBrowser call")
	}
	if call2.startURL != "" {
		t.Fatalf("empty body startURL = %q, want empty", call2.startURL)
	}
	delRec := doReq(http.MethodDelete, "/api/accounts/tasks/"+resp2.Task.ID, "")
	if delRec.Code != http.StatusNoContent {
		t.Fatalf("DELETE /tasks/{id} status = %d", delRec.Code)
	}
	select {
	case outcome := <-call2.done:
		if !outcome.canceled || outcome.finished {
			t.Fatalf("expected canceled outcome on DELETE, got %+v", outcome)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for cancel outcome")
	}
}

func TestAdminAccountDriveJSONSerialization(t *testing.T) {
	admin := &browseStubAdmin{
		accounts: []AdminAccount{
			{ID: "granted@example.com", Label: "granted@example.com", State: "ready", Drive: "granted", Models: []string{}, CallableModels: []string{}},
			{ID: "denied@example.com", Label: "denied@example.com", State: "ready", Drive: "denied", Models: []string{}, CallableModels: []string{}},
			{ID: "unknown@example.com", Label: "unknown@example.com", State: "ready", Drive: "", Models: []string{}, CallableModels: []string{}},
		},
	}
	handler := NewHandler(nil, Config{Admin: admin})
	req := httptest.NewRequest(http.MethodGet, "http://127.0.0.1:2048/api/accounts", nil)
	req.RemoteAddr = "127.0.0.1:12345"
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/accounts status = %d body = %s", rec.Code, rec.Body.String())
	}
	var payload struct {
		Accounts []map[string]any `json:"accounts"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
		t.Fatalf("unmarshal accounts response: %v", err)
	}
	if len(payload.Accounts) != 3 {
		t.Fatalf("accounts len = %d, want 3", len(payload.Accounts))
	}
	if got := payload.Accounts[0]["drive"]; got != "granted" {
		t.Fatalf("accounts[0].drive = %v, want granted", got)
	}
	if got := payload.Accounts[1]["drive"]; got != "denied" {
		t.Fatalf("accounts[1].drive = %v, want denied", got)
	}
	if _, exists := payload.Accounts[2]["drive"]; exists {
		t.Fatalf("accounts[2].drive should be omitted when empty, got %v", payload.Accounts[2]["drive"])
	}
}
