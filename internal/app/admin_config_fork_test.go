package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Mag1cFall/AIStudio2API/internal/aistudio"
	"github.com/Mag1cFall/AIStudio2API/internal/config"
)

// TestAdminConfigIgnoreThoughtSignatureImmediate 验证修改 IgnoreThoughtSignature / StripThoughtSignatures 双向同步立即生效且不需要重启生成服务
func TestAdminConfigIgnoreThoughtSignatureImmediate(t *testing.T) {
	path := filepath.Join(t.TempDir(), ".env")
	cfg := config.Default()
	if err := cfg.Save(path); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pool := aistudio.NewAccountPool(nil, 1)
	client := aistudio.NewClient(aistudio.ClientOptions{})
	pooled := aistudio.NewPooledService(pool, client)
	pooled.SetIgnoreThoughtSignature(cfg.IgnoreThoughtSignature)
	service := &trackedService{pool: pool, pooled: pooled, service: pooled}
	requests := newRequestRegistry()
	defer requests.close()
	admin := &runtimeAdmin{configPath: path, requests: requests, pool: pool, service: service}
	manager := &runtimeManager{
		activeManagement: cfg,
		current:          &runtimeGeneration{service: &stubStateService{state: "RUNNING"}, config: cfg},
	}

	value, err := admin.RuntimeConfig(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !value.IgnoreThoughtSignature || !value.StripThoughtSignatures {
		t.Fatalf("default ignore_thought_signature=%v strip_thought_signatures=%v, want both true", value.IgnoreThoughtSignature, value.StripThoughtSignatures)
	}

	value.IgnoreThoughtSignature = false
	updated, err := admin.UpdateRuntimeConfig(ctx, value)
	if err != nil {
		t.Fatal(err)
	}
	decorated := manager.decorateRuntimeConfig(updated, cfg)
	if decorated.ServiceRestartRequired {
		t.Fatalf("ServiceRestartRequired = true after changing IgnoreThoughtSignature, want false")
	}
	if decorated.ManagementRestartRequired {
		t.Fatalf("ManagementRestartRequired = true after changing IgnoreThoughtSignature, want false")
	}
	if updated.IgnoreThoughtSignature || updated.StripThoughtSignatures {
		t.Fatalf("updated ignore=%v strip=%v, want both false", updated.IgnoreThoughtSignature, updated.StripThoughtSignatures)
	}
	if pooled.IgnoreThoughtSignatureEnabled() {
		t.Fatalf("pooled IgnoreThoughtSignatureEnabled() = true, want immediate false")
	}
	if saved, err := config.Load(path); err != nil {
		t.Fatal(err)
	} else {
		service.ApplyHotConfig(saved)
		if pooled.IgnoreThoughtSignatureEnabled() {
			t.Fatalf("pooled IgnoreThoughtSignatureEnabled() = true after ApplyHotConfig(false), want false")
		}
	}

	// 验证经由 StripThoughtSignatures 双向回切为 true 同样免重启且立即生效
	value = updated
	value.StripThoughtSignatures = true
	updated, err = admin.UpdateRuntimeConfig(ctx, value)
	if err != nil {
		t.Fatal(err)
	}
	decorated = manager.decorateRuntimeConfig(updated, cfg)
	if decorated.ServiceRestartRequired {
		t.Fatalf("ServiceRestartRequired = true after re-enabling via StripThoughtSignatures, want false")
	}
	if !updated.IgnoreThoughtSignature || !updated.StripThoughtSignatures {
		t.Fatalf("updated ignore=%v strip=%v, want both true", updated.IgnoreThoughtSignature, updated.StripThoughtSignatures)
	}
	if !pooled.IgnoreThoughtSignatureEnabled() {
		t.Fatalf("pooled IgnoreThoughtSignatureEnabled() = false, want immediate true")
	}
	if saved, err := config.Load(path); err != nil {
		t.Fatal(err)
	} else {
		service.ApplyHotConfig(saved)
		if !pooled.IgnoreThoughtSignatureEnabled() {
			t.Fatalf("pooled IgnoreThoughtSignatureEnabled() = false after ApplyHotConfig(true), want true")
		}
	}
}

type stubDriveRPCTransport struct {
	rpcCalls    atomic.Int32
	uploadCalls atomic.Int32
	mu          sync.Mutex
	lastToken   string
	lastFolder  string
	fn          func(context.Context, aistudio.RPCRequest) (*aistudio.RPCResponse, error)
}

func (s *stubDriveRPCTransport) Do(ctx context.Context, req aistudio.RPCRequest) (*aistudio.RPCResponse, error) {
	s.rpcCalls.Add(1)
	return s.fn(ctx, req)
}

func (s *stubDriveRPCTransport) UploadDrive(_ context.Context, _ string, token string, req aistudio.UploadRequest) (aistudio.FileRef, error) {
	n := s.uploadCalls.Add(1)
	s.mu.Lock()
	s.lastToken = token
	s.lastFolder = req.Folder
	s.mu.Unlock()
	return aistudio.FileRef{ID: fmt.Sprintf("drive-file-%d", n), MIME: req.MIME, Name: req.Name}, nil
}

func (s *stubDriveRPCTransport) DownloadDrive(_ context.Context, _, _, _ string) (aistudio.MediaStream, error) {
	return aistudio.MediaStream{}, nil
}

func (s *stubDriveRPCTransport) DeleteDrive(_ context.Context, _, _, _ string) error {
	return nil
}

func (s *stubDriveRPCTransport) lastDriveAuth() (string, string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastToken, s.lastFolder
}

// TestRestoreAccountInvalidatesDriveCache 验证手动恢复账户为就绪时会清除 DriveDenied 与客户端 Drive token/folder 缓存并重新发起 RPC，且保留其他账户与自身已有的 DriveGranted
func TestRestoreAccountInvalidatesDriveCache(t *testing.T) {
	var nilTracked *trackedService
	nilTracked.InvalidateDriveCache("user@example.com")
	(&trackedService{}).InvalidateDriveCache("user@example.com")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	userDir := t.TempDir()
	otherDir := t.TempDir()
	account := &aistudio.Account{
		ID:          "user@example.com",
		Directory:   userDir,
		StoragePath: filepath.Join(userDir, "storage-state.json"),
		RuntimePath: filepath.Join(userDir, "runtime-state.json"),
		Config:      aistudio.DefaultAccountConfig("user@example.com"),
		State:       aistudio.AccountReady,
		Models:      []aistudio.Model{{ID: "gemini-flash-latest", Methods: []string{"generateContent"}}},
	}
	other := &aistudio.Account{
		ID:          "other@example.com",
		Directory:   otherDir,
		StoragePath: filepath.Join(otherDir, "storage-state.json"),
		RuntimePath: filepath.Join(otherDir, "runtime-state.json"),
		Config:      aistudio.DefaultAccountConfig("other@example.com"),
		State:       aistudio.AccountReady,
		Models:      []aistudio.Model{{ID: "gemini-flash-latest", Methods: []string{"generateContent"}}},
	}
	pool := aistudio.NewAccountPool([]*aistudio.Account{account, other}, 1)
	store := aistudio.NewAccountStore(userDir, otherDir)
	var deny atomic.Bool
	tokenReturned := make(chan struct{})
	var tokenOnce sync.Once
	var authMu sync.Mutex
	currentToken := "drive-token-1"
	currentFolder := "app-folder-1"
	transport := &stubDriveRPCTransport{
		fn: func(_ context.Context, req aistudio.RPCRequest) (*aistudio.RPCResponse, error) {
			if deny.Load() {
				if req.Method == "GenerateAccessToken" {
					defer tokenOnce.Do(func() { close(tokenReturned) })
					return &aistudio.RPCResponse{
						StatusCode: http.StatusOK,
						Header:     http.Header{"Content-Type": {aistudio.JSONProtobufContentType}},
						Body:       io.NopCloser(strings.NewReader(`["drive-token-deny"]`)),
					}, nil
				}
				// 等待并发 GenerateAccessToken 完成后再返回失败，避免游离 flight 协程在调用返回后滞后自增计数
				<-tokenReturned
				return nil, &aistudio.RPCError{
					Method:     req.Method,
					StatusCode: http.StatusUnauthorized,
					Code:       16,
					Message:    "OAuth error: unauthorized_client.",
				}
			}
			authMu.Lock()
			token, folder := currentToken, currentFolder
			authMu.Unlock()
			payload := fmt.Sprintf("[%q]", token)
			if req.Method == "GetAppFolder" {
				payload = fmt.Sprintf("[%q]", folder)
			}
			return &aistudio.RPCResponse{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": {aistudio.JSONProtobufContentType}},
				Body:       io.NopCloser(strings.NewReader(payload)),
			}, nil
		},
	}
	client := aistudio.NewClient(aistudio.ClientOptions{Transport: transport})
	pooled := aistudio.NewPooledService(pool, client)
	requests := newRequestRegistry()
	defer requests.close()
	service := newTrackedService(ctx, pooled, pool, requests, nil, time.Minute)
	admin := newRuntimeAdmin(ctx, pool, store, service, requests, nil, nil, config.Default())

	makeVideoContents := func(payload string) []aistudio.Content {
		return []aistudio.Content{{
			Role:  aistudio.RoleUser,
			Parts: []aistudio.Part{{InlineData: aistudio.NewBlob("video/mp4", []byte(payload))}},
		}}
	}
	acquireLeaseFor := func(accountID string) *aistudio.AccountLease {
		t.Helper()
		lease, err := pool.AcquireFor(ctx, aistudio.AccountSelection{
			AccountID: accountID,
			ModelID:   "gemini-flash-latest",
			Method:    "generateContent",
		})
		if err != nil {
			t.Fatalf("AcquireFor(%s) failed: %v", accountID, err)
		}
		return lease
	}
	readPersistedDrive := func(runtimePath string) aistudio.DriveAccess {
		t.Helper()
		raw, err := os.ReadFile(runtimePath)
		if os.IsNotExist(err) {
			return ""
		}
		if err != nil {
			t.Fatalf("ReadFile(%s) failed: %v", runtimePath, err)
		}
		var persisted struct {
			Drive aistudio.DriveAccess `json:"drive"`
		}
		if err := json.Unmarshal(raw, &persisted); err != nil {
			t.Fatalf("Unmarshal(%s) failed: %v", runtimePath, err)
		}
		return persisted.Drive
	}

	// 0. 先让另一账户 other 上传成功以持久化 DriveGranted，验证恢复 account 不会误清其他账户的 DriveGranted
	otherLease := acquireLeaseFor(other.ID)
	_, otherCopies, err := pooled.UploadInlineMediaToLease(ctx, otherLease, makeVideoContents("video-other"), nil, true)
	if err != nil {
		t.Fatalf("seed upload on other account failed: %v", err)
	}
	if otherCopies != nil {
		_ = otherCopies.Cleanup()
	}
	if err := otherLease.Release(); err != nil {
		t.Fatalf("otherLease.Release failed: %v", err)
	}
	if got := readPersistedDrive(other.RuntimePath); got != aistudio.DriveGranted {
		t.Fatalf("other persisted drive = %q, want %q", got, aistudio.DriveGranted)
	}

	// 1. 首次上传触发 GetAppFolder 401 unauthorized_client，持久化写入 DriveDenied
	callsBeforeFirst := transport.rpcCalls.Load()
	deny.Store(true)
	lease := acquireLeaseFor(account.ID)
	var driveRequired *aistudio.InlineMediaDriveRequiredError
	if _, _, err := pooled.UploadInlineMediaToLease(ctx, lease, makeVideoContents("video-1"), nil, true); !errors.As(err, &driveRequired) {
		t.Fatalf("first UploadInlineMediaToLease err = %v, want InlineMediaDriveRequiredError", err)
	}
	callsAfterFirst := transport.rpcCalls.Load()
	if callsAfterFirst <= callsBeforeFirst {
		t.Fatalf("expected Drive RPC calls on first attempt, before=%d after=%d", callsBeforeFirst, callsAfterFirst)
	}
	if got := readPersistedDrive(account.RuntimePath); got != aistudio.DriveDenied {
		t.Fatalf("account persisted drive after unauthorized_client = %q, want %q", got, aistudio.DriveDenied)
	}

	// 2. 恢复前第二次上传命中持久化的 DriveDenied，不再请求上游 RPC
	if _, _, err := pooled.UploadInlineMediaToLease(ctx, lease, makeVideoContents("video-1"), nil, true); !errors.As(err, &driveRequired) {
		t.Fatalf("second UploadInlineMediaToLease err = %v, want cached InlineMediaDriveRequiredError", err)
	}
	if got := transport.rpcCalls.Load(); got != callsAfterFirst {
		t.Fatalf("rpc calls on cached DriveDenied attempt = %d, want %d", got, callsAfterFirst)
	}
	if err := lease.Release(); err != nil {
		t.Fatalf("lease.Release failed: %v", err)
	}

	// 3. 恢复账户为就绪后清除 account 的 DriveDenied（保留 other 的 DriveGranted），再次上传重新请求 RPC 并写入 DriveGranted 与 token/folder 缓存
	deny.Store(false)
	if _, err := admin.SetAccountState(ctx, account.ID, string(aistudio.AccountReady)); err != nil {
		t.Fatalf("SetAccountState(ready) #1 failed: %v", err)
	}
	if got := readPersistedDrive(account.RuntimePath); got != "" {
		t.Fatalf("account persisted drive after restore #1 = %q, want empty", got)
	}
	if got := readPersistedDrive(other.RuntimePath); got != aistudio.DriveGranted {
		t.Fatalf("other persisted drive after restoring account = %q, want %q", got, aistudio.DriveGranted)
	}
	lease = acquireLeaseFor(account.ID)
	_, copies, err := pooled.UploadInlineMediaToLease(ctx, lease, makeVideoContents("video-1"), nil, true)
	if err != nil {
		t.Fatalf("UploadInlineMediaToLease after restore #1 failed: %v", err)
	}
	if copies != nil {
		_ = copies.Cleanup()
	}
	callsAfterRestore1 := transport.rpcCalls.Load()
	if callsAfterRestore1 < callsAfterFirst+2 {
		t.Fatalf("rpc calls after restore #1 = %d, want >= %d", callsAfterRestore1, callsAfterFirst+2)
	}
	if tok, folder := transport.lastDriveAuth(); tok != "drive-token-1" || folder != "app-folder-1" {
		t.Fatalf("drive auth after restore #1 = (%q, %q), want (drive-token-1, app-folder-1)", tok, folder)
	}
	if got := readPersistedDrive(account.RuntimePath); got != aistudio.DriveGranted {
		t.Fatalf("account persisted drive after successful upload = %q, want %q", got, aistudio.DriveGranted)
	}

	// 4. 未再次恢复前上传新附件，命中客户端 Drive token/folder 缓存，不新增上游 RPC
	_, copies, err = pooled.UploadInlineMediaToLease(ctx, lease, makeVideoContents("video-2"), nil, true)
	if err != nil {
		t.Fatalf("UploadInlineMediaToLease with cached token/folder failed: %v", err)
	}
	if copies != nil {
		_ = copies.Cleanup()
	}
	if got := transport.rpcCalls.Load(); got != callsAfterRestore1 {
		t.Fatalf("rpc calls with cached token/folder = %d, want %d", got, callsAfterRestore1)
	}
	if err := lease.Release(); err != nil {
		t.Fatalf("lease.Release #2 failed: %v", err)
	}

	// 5. 再次恢复账户为就绪，联动清除客户端 Drive token/folder 缓存并重新拉取，同时保留 account 与 other 的 DriveGranted
	authMu.Lock()
	currentToken = "drive-token-2"
	currentFolder = "app-folder-2"
	authMu.Unlock()
	if _, err := admin.SetAccountState(ctx, account.ID, string(aistudio.AccountReady)); err != nil {
		t.Fatalf("SetAccountState(ready) #2 failed: %v", err)
	}
	if got := readPersistedDrive(account.RuntimePath); got != aistudio.DriveGranted {
		t.Fatalf("account persisted drive after restore #2 = %q, want %q (must preserve DriveGranted)", got, aistudio.DriveGranted)
	}
	if got := readPersistedDrive(other.RuntimePath); got != aistudio.DriveGranted {
		t.Fatalf("other persisted drive after restore #2 = %q, want %q", got, aistudio.DriveGranted)
	}
	lease = acquireLeaseFor(account.ID)
	_, copies, err = pooled.UploadInlineMediaToLease(ctx, lease, makeVideoContents("video-3"), nil, true)
	if err != nil {
		t.Fatalf("UploadInlineMediaToLease after restore #2 failed: %v", err)
	}
	if copies != nil {
		_ = copies.Cleanup()
	}
	if err := lease.Release(); err != nil {
		t.Fatalf("lease.Release #3 failed: %v", err)
	}
	if got := transport.rpcCalls.Load(); got < callsAfterRestore1+2 {
		t.Fatalf("rpc calls after restore #2 = %d, want >= %d", got, callsAfterRestore1+2)
	}
	if tok, folder := transport.lastDriveAuth(); tok != "drive-token-2" || folder != "app-folder-2" {
		t.Fatalf("drive auth after restore #2 = (%q, %q), want (drive-token-2, app-folder-2)", tok, folder)
	}
}

// TestAcquireWarmLeasePreferredStandbyAndWarmSticky 验证分层粘性在冷备唤醒与温热 pendingProof 过滤中的行为
func TestAcquireWarmLeasePreferredStandbyAndWarmSticky(t *testing.T) {
	model := aistudio.Model{ID: "gemini-2.5-flash", Methods: []string{"generateContent"}}
	accCached := &aistudio.Account{ID: "acc-cached", Config: aistudio.DefaultAccountConfig("acc-cached"), State: aistudio.AccountReady, Models: []aistudio.Model{model}}
	accWarm := &aistudio.Account{ID: "acc-warm", Config: aistudio.DefaultAccountConfig("acc-warm"), State: aistudio.AccountReady, Models: []aistudio.Model{model}}
	pool := aistudio.NewAccountPool([]*aistudio.Account{accCached, accWarm}, 2)

	// 1. 大附件强粘性 (PreferIdlePage=false)：缓存号处于冷态 StandbyReady 而无缓存号在 WarmAvailable 时，应优先唤醒缓存号
	largeSel := aistudio.AccountSelection{
		ModelID:             "gemini-2.5-flash",
		Method:              "generateContent",
		PreferredAccountIDs: []string{"acc-cached"},
		PreferIdlePage:      false,
	}
	if got := preferredStandbyAccount(largeSel, []string{"acc-cached"}, []string{"acc-warm"}, false, true); got != "acc-cached" {
		t.Fatalf("preferredStandbyAccount(large cold cached) = %q, want acc-cached", got)
	}
	// 无 Worker 扩容/驱逐名额时不死锁，返回空以退回热可用账户
	if got := preferredStandbyAccount(largeSel, []string{"acc-cached"}, []string{"acc-warm"}, false, false); got != "" {
		t.Fatalf("preferredStandbyAccount(no capacity) = %q, want empty", got)
	}
	// 缓存号已在 warmAvailable 时不需要冷唤醒
	if got := preferredStandbyAccount(largeSel, nil, []string{"acc-warm", "acc-cached"}, false, true); got != "" {
		t.Fatalf("preferredStandbyAccount(cached already warm) = %q, want empty", got)
	}

	// 2. 小附件弹性 (PreferIdlePage=true)：缓存号冷态时不触发冷唤醒，直接走 warmAvailable
	smallSel := largeSel
	smallSel.PreferIdlePage = true
	if got := preferredStandbyAccount(smallSel, []string{"acc-cached"}, []string{"acc-warm"}, false, true); got != "" {
		t.Fatalf("preferredStandbyAccount(small cold cached) = %q, want empty", got)
	}

	// 3. 当 acc-cached 在 warmAvailable 中且正在等待 proof（active==1, pendingProofs==1）时：
	//    大附件强粘性 (PreferIdlePage=false) hasWarmPreferred 必须返回 true，不被 WithoutPendingProofs 跳过；
	//    小附件弹性 (PreferIdlePage=true) hasWarmPreferred 必须返回 false，立即退让给空闲的 acc-warm。
	lease, err := pool.AcquireFor(context.Background(), aistudio.AccountSelection{
		ModelID:   "gemini-2.5-flash",
		Method:    "generateContent",
		AccountID: "acc-cached",
	})
	if err != nil {
		t.Fatalf("AcquireFor(acc-cached) failed: %v", err)
	}
	defer func() { _ = lease.Release() }()

	warmAvailable := []string{"acc-warm", "acc-cached"}
	if !hasWarmPreferred(pool, largeSel, warmAvailable) {
		t.Fatal("hasWarmPreferred(large, busy cached) = false, want true")
	}
	if hasWarmPreferred(pool, smallSel, warmAvailable) {
		t.Fatal("hasWarmPreferred(small, busy cached) = true, want false")
	}
}

type stubPageReadyService struct {
	*aistudio.PooledService
	onUpload   func()
	onGenerate func()
}

func (s *stubPageReadyService) UploadInlineMediaToLease(_ context.Context, _ *aistudio.AccountLease, contents []aistudio.Content, copies *aistudio.TemporaryFileCopies, _ bool) ([]aistudio.Content, *aistudio.TemporaryFileCopies, error) {
	if s.onUpload != nil {
		s.onUpload()
	}
	return contents, copies, nil
}

func (s *stubPageReadyService) Generate(_ context.Context, _ aistudio.GenerateRequest) (<-chan aistudio.Event, error) {
	if s.onGenerate != nil {
		s.onGenerate()
	}
	ch := make(chan aistudio.Event, 2)
	ch <- aistudio.Event{Kind: aistudio.EventText, Text: "ok"}
	ch <- aistudio.Event{Kind: aistudio.EventFinish, FinishReason: "stop"}
	close(ch)
	return ch, nil
}

// TestRunAttemptUploadDoneWaitsForPageReadyStartup 验证 pageReadyLeaseKey 冷启租约在附件上传完成后、awaitStartup 结束前不会提前关闭 uploadDone，
// 防止对冲定时器误将剩余 WAA 启动时间计入首字超时；同时验证 awaitStartup 失败时 defer 兜底仍会关闭 uploadDone。
func TestRunAttemptUploadDoneWaitsForPageReadyStartup(t *testing.T) {
	ctx := context.Background()
	acc := &aistudio.Account{
		ID:     "acc-page-ready@example.com",
		Config: aistudio.DefaultAccountConfig("acc-page-ready@example.com"),
		State:  aistudio.AccountReady,
		Models: []aistudio.Model{{ID: "gemini-2.5-flash", Methods: []string{"generateContent"}}},
	}
	pool := aistudio.NewAccountPool([]*aistudio.Account{acc}, 2)
	workers := &accountWorkerManager{}
	requests := newRequestRegistry()
	defer requests.close()

	// 子场景 1: 正常冷启 — 上传已完成但 awaitStartup 仍阻塞时，uploadDone 必须保持未关闭，直到 startup 结束
	uploaded := make(chan struct{})
	generated := make(chan struct{})
	stubSvc := &stubPageReadyService{
		onUpload:   func() { close(uploaded) },
		onGenerate: func() { close(generated) },
	}
	service := newTrackedService(ctx, stubSvc, pool, requests, workers, time.Minute)
	lease, err := pool.AcquireFor(ctx, aistudio.AccountSelection{AccountID: acc.ID, ModelID: "gemini-2.5-flash", Method: "generateContent"})
	if err != nil {
		t.Fatalf("AcquireFor failed: %v", err)
	}
	defer func() { _ = lease.Release() }()

	releaseStartup := make(chan struct{})
	starting := startWorker(ctx, true, func(startCtx context.Context) error {
		if onReady, ok := startCtx.Value(workerPageReadyKey{}).(func()); ok {
			onReady()
		}
		<-releaseStartup
		return nil
	})
	if starting.finished() {
		t.Fatal("expected startWorker(early=true) to return before full WAA startup completes")
	}
	workers.holdStartup(lease, starting)

	attempt := &generateAttempt{
		lease:        lease,
		accountLabel: acc.Config.Label,
		startedAt:    time.Now(),
		activity:     &upstreamActivity{},
		done:         make(chan struct{}),
		uploadDone:   make(chan struct{}),
	}
	req := aistudio.GenerateRequest{
		ID:    "req-page-ready-1",
		Model: "gemini-2.5-flash",
		Contents: []aistudio.Content{{
			Role:  aistudio.RoleUser,
			Parts: []aistudio.Part{{InlineData: aistudio.NewBlob("image/png", []byte("png-bytes"))}},
		}},
	}
	go func() {
		defer close(attempt.done)
		service.runAttempt(ctx, req, "", "gemini-2.5-flash", "", attempt)
	}()

	select {
	case <-uploaded:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for UploadInlineMediaToLease")
	}

	// 附件上传已经结束，但 awaitStartup 尚未放行：uploadDone 绝对不能提前关闭，也不能进入 Generate
	select {
	case <-attempt.uploadDone:
		t.Fatal("uploadDone closed before workers.awaitStartup completed")
	case <-generated:
		t.Fatal("Generate called before workers.awaitStartup completed")
	case <-time.After(40 * time.Millisecond):
	}

	close(releaseStartup)
	select {
	case <-attempt.uploadDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for uploadDone after startup released")
	}
	select {
	case <-attempt.done:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for attempt.done")
	}
	if attempt.err != nil {
		t.Fatalf("attempt.err = %v, want nil", attempt.err)
	}

	// 子场景 2: awaitStartup 失败时，defer closeUploadDone() 兜底关闭 uploadDone，避免对冲等待泄露
	lease2, err := pool.AcquireFor(ctx, aistudio.AccountSelection{AccountID: acc.ID, ModelID: "gemini-2.5-flash", Method: "generateContent"})
	if err != nil {
		t.Fatalf("AcquireFor(2) failed: %v", err)
	}
	defer func() { _ = lease2.Release() }()
	startupErr := errors.New("waa startup failed")
	releaseStartup2 := make(chan struct{})
	starting2 := startWorker(ctx, true, func(startCtx context.Context) error {
		if onReady, ok := startCtx.Value(workerPageReadyKey{}).(func()); ok {
			onReady()
		}
		<-releaseStartup2
		return startupErr
	})
	workers.holdStartup(lease2, starting2)
	attempt2 := &generateAttempt{
		lease:        lease2,
		accountLabel: acc.Config.Label,
		startedAt:    time.Now(),
		activity:     &upstreamActivity{},
		done:         make(chan struct{}),
		uploadDone:   make(chan struct{}),
	}
	req2 := aistudio.GenerateRequest{
		ID:       "req-page-ready-2",
		Model:    "gemini-2.5-flash",
		Contents: []aistudio.Content{{Role: aistudio.RoleUser, Parts: []aistudio.Part{{Text: "hello"}}}},
	}
	go func() {
		defer close(attempt2.done)
		service.runAttempt(ctx, req2, "", "gemini-2.5-flash", "", attempt2)
	}()

	select {
	case <-attempt2.uploadDone:
		t.Fatal("uploadDone closed before failing awaitStartup finished")
	case <-time.After(30 * time.Millisecond):
	}
	close(releaseStartup2)
	select {
	case <-attempt2.uploadDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for defer closeUploadDone on startup failure")
	}
	select {
	case <-attempt2.done:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for attempt2.done")
	}
	if !errors.Is(attempt2.err, startupErr) {
		t.Fatalf("attempt2.err = %v, want %v", attempt2.err, startupErr)
	}
}

// TestRoundRobinInlineMediaStickySelection 验证轮询模式下仍保留内联附件缓存粘性，以 15 MiB (DirectInlineMediaMaxBytes) 与视频为分界设置 PreferIdlePage，
// 并正确设置 PreferDrive、RequireDrive（>200 MiB、copyFiles=true）与 RequireInteractionDrive
func TestRoundRobinInlineMediaStickySelection(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	model := aistudio.Model{ID: "gemini-2.5-flash", Methods: []string{"generateContent"}}
	interactionModel := aistudio.Model{
		ID:           "gemini-3.0-pro",
		Methods:      []string{"generateContent"},
		Capabilities: map[string]bool{"interaction_model": true},
	}
	models := []aistudio.Model{model, interactionModel}
	dirCached := t.TempDir()
	dirOther := t.TempDir()
	accCached := &aistudio.Account{
		ID:          "acc-cached@example.com",
		Directory:   dirCached,
		StoragePath: filepath.Join(dirCached, "storage-state.json"),
		RuntimePath: filepath.Join(dirCached, "runtime-state.json"),
		Config:      aistudio.DefaultAccountConfig("acc-cached@example.com"),
		State:       aistudio.AccountReady,
		Models:      models,
	}
	accOther := &aistudio.Account{
		ID:          "acc-other@example.com",
		Directory:   dirOther,
		StoragePath: filepath.Join(dirOther, "storage-state.json"),
		RuntimePath: filepath.Join(dirOther, "runtime-state.json"),
		Config:      aistudio.DefaultAccountConfig("acc-other@example.com"),
		State:       aistudio.AccountReady,
		Models:      models,
	}
	pool := aistudio.NewAccountPool([]*aistudio.Account{accOther, accCached}, 2)
	pool.SetRoutingStrategy("round-robin")

	transport := &stubDriveRPCTransport{
		fn: func(_ context.Context, req aistudio.RPCRequest) (*aistudio.RPCResponse, error) {
			payload := `["token"]`
			if req.Method == "GetAppFolder" {
				payload = `["folder"]`
			}
			return &aistudio.RPCResponse{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": {aistudio.JSONProtobufContentType}},
				Body:       io.NopCloser(strings.NewReader(payload)),
			}, nil
		},
	}
	client := aistudio.NewClient(aistudio.ClientOptions{Transport: transport})
	pooled := aistudio.NewPooledService(pool, client)
	requests := newRequestRegistry()
	defer requests.close()
	service := newTrackedService(ctx, pooled, pool, requests, nil, time.Minute)

	smallPDF := []aistudio.Content{{
		Role:  aistudio.RoleUser,
		Parts: []aistudio.Part{{InlineData: aistudio.NewBlob("application/pdf", []byte("small-pdf-payload"))}},
	}}
	smallImg := []aistudio.Content{{
		Role:  aistudio.RoleUser,
		Parts: []aistudio.Part{{InlineData: aistudio.NewBlob("image/png", []byte("small-png-payload"))}},
	}}
	boundaryPayload := make([]byte, aistudio.DirectInlineMediaMaxBytes)
	boundaryPayload[0] = 0x25
	boundaryPDF := []aistudio.Content{{
		Role:  aistudio.RoleUser,
		Parts: []aistudio.Part{{InlineData: aistudio.NewBlob("application/pdf", boundaryPayload)}},
	}}
	largePayload := make([]byte, aistudio.DirectInlineMediaMaxBytes+1)
	largePayload[0] = 0x89
	largeBlob := aistudio.NewBlob("image/png", largePayload)
	largeImg := []aistudio.Content{{
		Role:  aistudio.RoleUser,
		Parts: []aistudio.Part{{InlineData: largeBlob}},
	}}
	overLimitParts := make([]aistudio.Part, 14) // 14 * (15 MiB + 1) = 210 MiB + 14 B > 200 MiB
	for i := range overLimitParts {
		overLimitParts[i] = aistudio.Part{InlineData: largeBlob}
	}
	overLimitImg := []aistudio.Content{{
		Role:  aistudio.RoleUser,
		Parts: overLimitParts,
	}}
	smallVideo := []aistudio.Content{{
		Role:  aistudio.RoleUser,
		Parts: []aistudio.Part{{InlineData: aistudio.NewBlob("video/mp4", []byte("small-video-payload"))}},
	}}

	// 通过真实上传绑定把四类测试附件登记到 accCached 缓存中
	lease, err := pool.AcquireFor(ctx, aistudio.AccountSelection{
		AccountID: accCached.ID,
		ModelID:   model.ID,
		Method:    "generateContent",
	})
	if err != nil {
		t.Fatalf("AcquireFor(accCached) failed: %v", err)
	}
	for _, seed := range []struct {
		name       string
		contents   []aistudio.Content
		keepImages bool
	}{
		{"smallPDF", smallPDF, true},
		{"boundaryPDF", boundaryPDF, true},
		{"largeImg", largeImg, false},
		{"smallVideo", smallVideo, true},
	} {
		if _, copies, err := pooled.UploadInlineMediaToLease(ctx, lease, seed.contents, nil, seed.keepImages); err != nil {
			t.Fatalf("seed upload %s failed: %v", seed.name, err)
		} else if copies != nil {
			_ = copies.Cleanup()
		}
	}
	if err := lease.Release(); err != nil {
		t.Fatalf("lease.Release failed: %v", err)
	}

	if aistudio.DirectInlineMediaMaxBytes != 15<<20 {
		t.Fatalf("DirectInlineMediaMaxBytes = %d, want %d (15 MiB)", aistudio.DirectInlineMediaMaxBytes, int64(15<<20))
	}

	cases := []struct {
		name                        string
		contents                    []aistudio.Content
		wantPreferIdlePage          bool
		wantPreferDrive             bool
		wantRequireDrive            bool
		wantRequireInteractionDrive bool
		wantDriveRequired           bool
	}{
		{
			name:               "small non-video (<=15MiB) keeps elastic stickiness in round-robin",
			contents:           smallPDF,
			wantPreferIdlePage: true,
			wantPreferDrive:    false,
		},
		{
			name:               "exact 15MiB boundary non-video keeps elastic stickiness in round-robin",
			contents:           boundaryPDF,
			wantPreferIdlePage: true,
			wantPreferDrive:    false,
		},
		{
			name:               "large non-video (>15MiB, <=200MiB) enforces strong stickiness and PreferDrive",
			contents:           largeImg,
			wantPreferIdlePage: false,
			wantPreferDrive:    true,
		},
		{
			name:               "small video (<15MiB) enforces strong stickiness and PreferDrive",
			contents:           smallVideo,
			wantPreferIdlePage: false,
			wantPreferDrive:    true,
		},
		{
			name:               "over 200MiB non-video requires Drive and returns driveRequired error",
			contents:           overLimitImg,
			wantPreferIdlePage: false,
			wantPreferDrive:    true,
			wantRequireDrive:   true,
			wantDriveRequired:  true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, totalBytes := inlineMediaInput(tc.contents)
			video := hasInlineVideo(tc.contents)
			sel := aistudio.AccountSelection{ModelID: model.ID, Method: "generateContent"}
			driveRequired := service.applyInlineMediaSelection(ctx, &sel, tc.contents, model.ID, false, true, false, video, totalBytes)
			if !reflect.DeepEqual(sel.PreferredAccountIDs, []string{accCached.ID}) {
				t.Fatalf("PreferredAccountIDs = %v, want [%s]", sel.PreferredAccountIDs, accCached.ID)
			}
			if sel.PreferIdlePage != tc.wantPreferIdlePage {
				t.Fatalf("PreferIdlePage = %v, want %v", sel.PreferIdlePage, tc.wantPreferIdlePage)
			}
			if sel.PreferDrive != tc.wantPreferDrive {
				t.Fatalf("PreferDrive = %v, want %v", sel.PreferDrive, tc.wantPreferDrive)
			}
			if sel.RequireDrive != tc.wantRequireDrive || sel.RequireInteractionDrive != tc.wantRequireInteractionDrive {
				t.Fatalf("RequireDrive=%v RequireInteractionDrive=%v, want (%v, %v)", sel.RequireDrive, sel.RequireInteractionDrive, tc.wantRequireDrive, tc.wantRequireInteractionDrive)
			}
			if (driveRequired != nil) != tc.wantDriveRequired {
				t.Fatalf("driveRequired = %v, want non-nil=%v", driveRequired, tc.wantDriveRequired)
			}
			if driveRequired != nil && driveRequired.InlineUnsupported {
				t.Fatalf("non-interaction >200MiB driveRequired.InlineUnsupported = true, want false")
			}
		})
	}

	// copyFiles=true 时强制设置 RequireDrive，即使非 unbound 或小附件
	_, smallPDFBytes := inlineMediaInput(smallPDF)
	copySel := aistudio.AccountSelection{ModelID: model.ID, Method: "generateContent"}
	if got := service.applyInlineMediaSelection(ctx, &copySel, smallPDF, model.ID, false, false, true, false, smallPDFBytes); got != nil {
		t.Fatalf("copyFiles=true with unbound=false returned driveRequired = %v, want nil", got)
	}
	if !copySel.RequireDrive || copySel.RequireInteractionDrive || copySel.PreferDrive {
		t.Fatalf("copyFiles=true selection = %+v, want RequireDrive=true RequireInteractionDrive=false PreferDrive=false", copySel)
	}

	// Interaction 模型携带非图片小附件时设置 RequireInteractionDrive 且返回 InlineUnsupported 错误，不误设 RequireDrive
	interPDFSel := aistudio.AccountSelection{ModelID: interactionModel.ID, Method: "generateContent"}
	interDriveErr := service.applyInlineMediaSelection(ctx, &interPDFSel, smallPDF, interactionModel.ID, false, true, false, false, smallPDFBytes)
	if interDriveErr == nil || !interDriveErr.InlineUnsupported {
		t.Fatalf("interaction model smallPDF driveRequired = %+v, want non-nil with InlineUnsupported=true", interDriveErr)
	}
	if interPDFSel.RequireDrive || !interPDFSel.RequireInteractionDrive || !interPDFSel.PreferIdlePage {
		t.Fatalf("interaction model smallPDF selection = %+v, want RequireDrive=false RequireInteractionDrive=true PreferIdlePage=true", interPDFSel)
	}
	if !reflect.DeepEqual(interPDFSel.PreferredAccountIDs, []string{accCached.ID}) {
		t.Fatalf("interaction model smallPDF PreferredAccountIDs = %v, want [%s]", interPDFSel.PreferredAccountIDs, accCached.ID)
	}

	// Interaction 模型仅携带内联图片时不要求 Drive
	_, smallImgBytes := inlineMediaInput(smallImg)
	interImgSel := aistudio.AccountSelection{ModelID: interactionModel.ID, Method: "generateContent"}
	if got := service.applyInlineMediaSelection(ctx, &interImgSel, smallImg, interactionModel.ID, false, true, false, false, smallImgBytes); got != nil {
		t.Fatalf("interaction model smallImg driveRequired = %v, want nil", got)
	}
	if interImgSel.RequireDrive || interImgSel.RequireInteractionDrive || interImgSel.PreferDrive {
		t.Fatalf("interaction model smallImg selection = %+v, want no Drive requirement", interImgSel)
	}

	// Build 通道不启用 Drive 内联附件粘性与 Drive 约束
	buildSel := aistudio.AccountSelection{ModelID: model.ID, Method: "generateContent", Channel: aistudio.ChannelBuild}
	_, largeBytes := inlineMediaInput(largeImg)
	if got := service.applyInlineMediaSelection(ctx, &buildSel, largeImg, model.ID, false, true, false, false, largeBytes); got != nil {
		t.Fatalf("ChannelBuild returned driveRequired = %v, want nil", got)
	}
	if len(buildSel.PreferredAccountIDs) != 0 || buildSel.PreferDrive || buildSel.RequireDrive || buildSel.RequireInteractionDrive {
		t.Fatalf("ChannelBuild selection = %+v, want empty PreferredAccountIDs and no Drive flags", buildSel)
	}
}
