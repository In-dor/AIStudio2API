package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Mag1cFall/AIStudio2API/internal/aistudio"
	"github.com/Mag1cFall/AIStudio2API/internal/camoufoxnative"
	"github.com/Mag1cFall/AIStudio2API/internal/config"
)

type stubStateService struct {
	managedService
	state string
}

func (s *stubStateService) State() string { return s.state }

// TestAdminConfig 验证凭据保存、密码保留、热加载键不触发重启与仅必要键触发重启标记
func TestAdminConfig(t *testing.T) {
	path := filepath.Join(t.TempDir(), ".env")
	cfg := config.Default()
	cfg.AdminAuthEnabled = true
	cfg.AdminUsername = "operator"
	cfg.AdminPassword = "test-password"
	if err := cfg.Save(path); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pool := aistudio.NewAccountPool(nil, 1)
	requests := newRequestRegistry()
	admin := &runtimeAdmin{configPath: path, requests: requests, pool: pool, service: &trackedService{pool: pool}}
	value, err := admin.RuntimeConfig(ctx)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "test-password") || !value.AdminPasswordSet || !value.BuildNativeNonstream {
		t.Fatalf("config=%s", raw)
	}
	if value.AccountSwitchInterval != config.AccountSwitchIntervalOff || value.MaxQuotaSwitches != config.MaxQuotaSwitchesOff {
		t.Fatalf("default switch policy = interval:%q quota:%q", value.AccountSwitchInterval, value.MaxQuotaSwitches)
	}
	value.Proxy = "http://127.0.0.1:1234"
	value.AutoStart = true
	value.AccountSwitchInterval = "5"
	value.MaxQuotaSwitches = "1"
	if _, err := admin.UpdateRuntimeConfig(ctx, value); err != nil {
		t.Fatal(err)
	}
	saved, err := config.Load(path)
	if err != nil || saved.AdminPassword != cfg.AdminPassword {
		t.Fatalf("password changed: %v", err)
	}
	if !saved.AutoStart || saved.AccountSwitchInterval != "5" || saved.MaxQuotaSwitches != "1" {
		t.Fatalf("saved fields mismatch: auto_start=%v interval=%q quota=%q", saved.AutoStart, saved.AccountSwitchInterval, saved.MaxQuotaSwitches)
	}
	stateSvc := &stubStateService{state: "RUNNING"}
	requests.start(aistudio.GenerateRequest{ID: "req-active", Model: "gemini-flash-latest"}, func() {})
	manager := &runtimeManager{
		activeManagement: cfg,
		requests:         requests,
		current:          &runtimeGeneration{service: stateSvc, config: cfg},
	}
	password := "new-test-password"
	value.AdminPassword = &password
	value.APIKey = "new-hot-api-key"
	value.BuildNativeNonstream = false
	value.YouTubeLinks = false
	value.StripThoughtSignatures = true
	value.ContinuationRewrite = false
	value.ContinuationPrompt = "custom prompt"
	value.RequestTimeout = "90s"
	value.InitTimeout = "45s"
	value.FirstEventTimeout = "30"
	value.FirstEventHedge = "10"
	value.FirstEventHedgeModels = "gemini-2.5-pro"
	value.UpstreamChannels = []string{"playground", "build"}
	value.DiscoverHiddenModels = true
	value, err = admin.UpdateRuntimeConfig(ctx, value)
	if err != nil {
		t.Fatal(err)
	}
	decorated := manager.decorateRuntimeConfig(value, cfg)
	if decorated.ManagementRestartRequired || decorated.ServiceRestartRequired || decorated.AdminPassword != nil || decorated.ActiveRequests != 1 {
		t.Fatalf("hot reload fields should not require restart and should report active_requests=1: %+v", decorated)
	}
	// 仅修改监听地址或预览监听地址才触发管理进程重启
	value.ListenAddr = "127.0.0.1:2999"
	decorated = manager.decorateRuntimeConfig(value, cfg)
	if !decorated.ManagementRestartRequired {
		t.Fatalf("listen_addr change should require management restart: %+v", decorated)
	}
	value.ListenAddr = cfg.ListenAddr
	value.PreviewListenAddr = "127.0.0.1:3050"
	decorated = manager.decorateRuntimeConfig(value, cfg)
	if !decorated.ManagementRestartRequired {
		t.Fatalf("preview_listen_addr change should require management restart: %+v", decorated)
	}
	value.PreviewListenAddr = cfg.PreviewListenAddr
	// 修改 WAA_BACKEND / AISTUDIO_AUTH_STATES 仅在生成服务运行时触发重启标记，已停止时不触发
	value.WAABackend = config.WAABackendCamoufox
	stateSvc.state = "STOPPED"
	if got := manager.decorateRuntimeConfig(value, cfg); got.ServiceRestartRequired {
		t.Fatalf("stopped service should not require restart: %+v", got)
	}
	stateSvc.state = "RUNNING"
	if got := manager.decorateRuntimeConfig(value, cfg); !got.ServiceRestartRequired {
		t.Fatalf("running service should require restart on WAA_BACKEND change: %+v", got)
	}
	value.WAABackend = cfg.WAABackend
	value.AuthStates = "auth-other"
	if got := manager.decorateRuntimeConfig(value, cfg); !got.ServiceRestartRequired {
		t.Fatalf("running service should require restart on AISTUDIO_AUTH_STATES change: %+v", got)
	}
	value.AuthStates = cfg.AuthStates
	// 非法换号间隔与额度换号上限返回 400
	badInterval := value
	badInterval.AccountSwitchInterval = "0"
	if _, err := admin.UpdateRuntimeConfig(ctx, badInterval); err == nil {
		t.Fatal("ACCOUNT_SWITCH_INTERVAL=0 should be rejected")
	}
	badQuota := value
	badQuota.MaxQuotaSwitches = "-1"
	if _, err := admin.UpdateRuntimeConfig(ctx, badQuota); err == nil {
		t.Fatal("MAX_QUOTA_SWITCHES=-1 should be rejected")
	}
	value.AdminPassword = new(string)
	_, err = admin.UpdateRuntimeConfig(ctx, value)
	var status interface{ HTTPStatus() int }
	if !errors.As(err, &status) || status.HTTPStatus() != http.StatusBadRequest {
		t.Fatalf("empty enabled password error = %v", err)
	}
	value.AdminAuthEnabled = false
	if _, err := admin.UpdateRuntimeConfig(ctx, value); err != nil {
		t.Fatal(err)
	}
}

// TestAdminConfigIgnoreThoughtSignatureImmediate 验证修改 IgnoreThoughtSignature 立即生效且不需要重启生成服务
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

	value = updated
	value.IgnoreThoughtSignature = true
	updated, err = admin.UpdateRuntimeConfig(ctx, value)
	if err != nil {
		t.Fatal(err)
	}
	decorated = manager.decorateRuntimeConfig(updated, cfg)
	if decorated.ServiceRestartRequired {
		t.Fatalf("ServiceRestartRequired = true after re-enabling IgnoreThoughtSignature, want false")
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

// TestRestoreAccountInvalidatesDriveCache 验证手动恢复账户为就绪时会联动清除 AccountPool.driveUnavailable 负缓存与客户端 Drive token/folder 缓存，且空服务不 panic
func TestRestoreAccountInvalidatesDriveCache(t *testing.T) {
	var nilTracked *trackedService
	nilTracked.InvalidateDriveCache("user@example.com")
	(&trackedService{}).InvalidateDriveCache("user@example.com")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	dir := t.TempDir()
	account := &aistudio.Account{
		ID:          "user@example.com",
		Directory:   dir,
		StoragePath: filepath.Join(dir, "storage-state.json"),
		RuntimePath: filepath.Join(dir, "runtime-state.json"),
		Config:      aistudio.DefaultAccountConfig("user@example.com"),
		State:       aistudio.AccountReady,
		Models:      []aistudio.Model{{ID: "gemini-flash-latest", Methods: []string{"generateContent"}}},
	}
	pool := aistudio.NewAccountPool([]*aistudio.Account{account}, 1)
	store := aistudio.NewAccountStore(dir)
	var deny atomic.Bool
	deny.Store(true)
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
	acquireLease := func() *aistudio.AccountLease {
		t.Helper()
		lease, err := pool.AcquireFor(ctx, aistudio.AccountSelection{
			AccountID: account.ID,
			ModelID:   "gemini-flash-latest",
			Method:    "generateContent",
		})
		if err != nil {
			t.Fatalf("AcquireFor failed: %v", err)
		}
		return lease
	}

	// 1. 首次上传触发 Drive unauthorized_client，写入 AccountPool.driveUnavailable 负缓存
	lease := acquireLease()
	var driveRequired *aistudio.InlineMediaDriveRequiredError
	if _, _, err := pooled.UploadInlineMediaToLease(ctx, lease, makeVideoContents("video-1"), nil, true); !errors.As(err, &driveRequired) {
		t.Fatalf("first UploadInlineMediaToLease err = %v, want InlineMediaDriveRequiredError", err)
	}
	callsAfterFirst := transport.rpcCalls.Load()
	if callsAfterFirst == 0 {
		t.Fatal("expected at least 1 Drive RPC call on first attempt")
	}

	// 2. 恢复前第二次上传应命中 AccountPool.driveUnavailable，不再请求上游 RPC
	if _, _, err := pooled.UploadInlineMediaToLease(ctx, lease, makeVideoContents("video-1"), nil, true); !errors.As(err, &driveRequired) {
		t.Fatalf("second UploadInlineMediaToLease err = %v, want cached InlineMediaDriveRequiredError", err)
	}
	if got := transport.rpcCalls.Load(); got != callsAfterFirst {
		t.Fatalf("rpc calls on cached driveUnavailable attempt = %d, want %d", got, callsAfterFirst)
	}
	if err := lease.Release(); err != nil {
		t.Fatalf("lease.Release failed: %v", err)
	}

	// 3. 恢复账户为就绪后清除 AccountPool.driveUnavailable，再次上传命中上游 RPC 并写入 token/folder 缓存
	deny.Store(false)
	if _, err := admin.SetAccountState(ctx, account.ID, string(aistudio.AccountReady)); err != nil {
		t.Fatalf("SetAccountState(ready) #1 failed: %v", err)
	}
	lease = acquireLease()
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

	// 5. 再次恢复账户为就绪，联动清除客户端 Drive token/folder 缓存并重新拉取
	authMu.Lock()
	currentToken = "drive-token-2"
	currentFolder = "app-folder-2"
	authMu.Unlock()
	if _, err := admin.SetAccountState(ctx, account.ID, string(aistudio.AccountReady)); err != nil {
		t.Fatalf("SetAccountState(ready) #2 failed: %v", err)
	}
	lease = acquireLease()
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

// TestAdminConfigHotKeysAndIgnoreThoughtSignatureCombined 验证新增 4 个热配置（BUILD_CHAT_MODELS / HIDE_MODELS / GENERATE_CONTENT_ACCOUNTS / SILLYTAVERN_API_KEYS）与 IGNORE_THOUGHT_SIGNATURE 组合保存无需重启且热更新立即生效
func TestAdminConfigHotKeysAndIgnoreThoughtSignatureCombined(t *testing.T) {
	path := filepath.Join(t.TempDir(), ".env")
	cfg := config.Default()
	cfg.ProxyAPIKey = "sk-alpha,sk-beta"
	if err := cfg.Save(path); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	acc := &aistudio.Account{
		ID:     "acc-1@example.com",
		Config: aistudio.DefaultAccountConfig("acc-1@example.com"),
		State:  aistudio.AccountReady,
		Models: []aistudio.Model{
			{ID: "gemini-2.5-pro", Methods: []string{"generateContent"}},
			{ID: "gemini-2.5-flash-build", Methods: []string{"generateContent"}, Capabilities: map[string]bool{"assistant_route": true}},
		},
	}
	pool := aistudio.NewAccountPool([]*aistudio.Account{acc}, 1)
	client := aistudio.NewClient(aistudio.ClientOptions{})
	pooled := aistudio.NewPooledService(pool, client)
	requests := newRequestRegistry()
	defer requests.close()
	service := newTrackedService(ctx, pooled, pool, requests, nil, time.Minute)
	service.pooled = pooled
	service.ApplyHotConfig(cfg)
	admin := newRuntimeAdmin(ctx, pool, nil, service, requests, nil, nil, cfg)
	admin.configPath = path
	manager := &runtimeManager{
		activeManagement: cfg,
		requests:         requests,
		current:          &runtimeGeneration{service: &stubStateService{state: "RUNNING"}, config: cfg},
	}

	value, err := admin.RuntimeConfig(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !value.BuildChatModels || !value.IgnoreThoughtSignature || !value.StripThoughtSignatures {
		t.Fatalf("unexpected defaults: build_chat_models=%v ignore=%v strip=%v", value.BuildChatModels, value.IgnoreThoughtSignature, value.StripThoughtSignatures)
	}

	value.BuildChatModels = false
	value.HideModels = "gemini-2.5-pro"
	value.GenerateContentAccounts = "acc-1@example.com"
	value.SillyTavernAPIKeys = "sk-alpha"
	value.IgnoreThoughtSignature = false

	updated, err := admin.UpdateRuntimeConfig(ctx, value)
	if err != nil {
		t.Fatalf("UpdateRuntimeConfig failed: %v", err)
	}
	decorated := manager.decorateRuntimeConfig(updated, cfg)
	if decorated.ServiceRestartRequired || decorated.ManagementRestartRequired {
		t.Fatalf("saving 4 new hot keys + IgnoreThoughtSignature should not require restart: %+v", decorated)
	}
	if updated.BuildChatModels || updated.HideModels != "gemini-2.5-pro" ||
		updated.GenerateContentAccounts != "acc-1@example.com" || updated.SillyTavernAPIKeys != "sk-alpha" ||
		updated.IgnoreThoughtSignature || updated.StripThoughtSignatures {
		t.Fatalf("unexpected updated DTO: %+v", updated)
	}

	saved, err := config.Load(path)
	if err != nil {
		t.Fatalf("config.Load failed: %v", err)
	}
	if saved.BuildChatModels || saved.HideModels != "gemini-2.5-pro" ||
		saved.GenerateContentAccounts != "acc-1@example.com" || saved.SillyTavernAPIKeys != "sk-alpha" ||
		saved.IgnoreThoughtSignature || saved.StripThoughtSignatures {
		t.Fatalf("unexpected saved config: %+v", saved)
	}
	service.ApplyHotConfig(saved)
	if pooled.IgnoreThoughtSignatureEnabled() {
		t.Fatal("pooled IgnoreThoughtSignatureEnabled() = true, want false")
	}
	if err := service.modelUnavailable("gemini-2.5-pro"); err == nil {
		t.Fatal("expected hidden model gemini-2.5-pro to be rejected after hot reload")
	}
	if err := service.modelUnavailable("gemini-2.5-flash-build"); err == nil {
		t.Fatal("expected -build chat model to be rejected when BUILD_CHAT_MODELS=false")
	}
	settings := requestSettingsOf(saved)
	if !settings.sillyTavern(aistudio.ContextWithAPIKey(ctx, "sk-alpha")) {
		t.Fatal("expected sk-alpha to match SillyTavernAPIKeys")
	}
	if settings.sillyTavern(aistudio.ContextWithAPIKey(ctx, "sk-beta")) {
		t.Fatal("expected sk-beta not to match SillyTavernAPIKeys")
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

// TestAdminConfigBuildChatProtocolAndIgnoreThoughtSignatureHotReload 验证 BUILD_CHAT_PROTOCOL 与 IGNORE_THOUGHT_SIGNATURE 联合热更新免重启、双向同步与校验拒绝
func TestAdminConfigBuildChatProtocolAndIgnoreThoughtSignatureHotReload(t *testing.T) {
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
	requests := newRequestRegistry()
	defer requests.close()
	service := newTrackedService(ctx, pooled, pool, requests, nil, time.Minute)
	service.pooled = pooled
	service.ApplyHotConfig(cfg)
	admin := newRuntimeAdmin(ctx, pool, nil, service, requests, nil, nil, cfg)
	admin.configPath = path
	manager := &runtimeManager{
		activeManagement: cfg,
		requests:         requests,
		current:          &runtimeGeneration{service: &stubStateService{state: "RUNNING"}, config: cfg},
	}

	value, err := admin.RuntimeConfig(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if value.BuildChatProtocol != config.BuildChatProtocolAuto {
		t.Fatalf("default BuildChatProtocol=%q want %q", value.BuildChatProtocol, config.BuildChatProtocolAuto)
	}
	if !value.IgnoreThoughtSignature || !value.StripThoughtSignatures {
		t.Fatalf("default thought sig flags ignore=%v strip=%v want true", value.IgnoreThoughtSignature, value.StripThoughtSignatures)
	}

	// 同时修改 BuildChatProtocol=agency 与 IgnoreThoughtSignature=false，必须免重启并落盘往返一致
	value.BuildChatProtocol = config.BuildChatProtocolAgency
	value.IgnoreThoughtSignature = false
	updated, err := admin.UpdateRuntimeConfig(ctx, value)
	if err != nil {
		t.Fatalf("UpdateRuntimeConfig failed: %v", err)
	}
	decorated := manager.decorateRuntimeConfig(updated, cfg)
	if decorated.ServiceRestartRequired || decorated.ManagementRestartRequired {
		t.Fatalf("changing BuildChatProtocol + IgnoreThoughtSignature should not require restart: %+v", decorated)
	}
	if updated.BuildChatProtocol != config.BuildChatProtocolAgency || updated.IgnoreThoughtSignature || updated.StripThoughtSignatures {
		t.Fatalf("unexpected updated DTO: protocol=%q ignore=%v strip=%v", updated.BuildChatProtocol, updated.IgnoreThoughtSignature, updated.StripThoughtSignatures)
	}
	saved, err := config.Load(path)
	if err != nil {
		t.Fatalf("config.Load failed: %v", err)
	}
	if saved.BuildChatProtocol != config.BuildChatProtocolAgency || saved.IgnoreThoughtSignature || saved.StripThoughtSignatures {
		t.Fatalf("unexpected saved config: protocol=%q ignore=%v strip=%v", saved.BuildChatProtocol, saved.IgnoreThoughtSignature, saved.StripThoughtSignatures)
	}
	service.ApplyHotConfig(saved)
	if pooled.IgnoreThoughtSignatureEnabled() {
		t.Fatal("pooled IgnoreThoughtSignatureEnabled() = true, want false")
	}

	// 空 BuildChatProtocol 保留原保存值，同时支持通过 StripThoughtSignatures 双向回切 true
	keepProto := updated
	keepProto.BuildChatProtocol = ""
	keepProto.StripThoughtSignatures = true
	updated2, err := admin.UpdateRuntimeConfig(ctx, keepProto)
	if err != nil {
		t.Fatalf("UpdateRuntimeConfig(keep protocol) failed: %v", err)
	}
	if updated2.BuildChatProtocol != config.BuildChatProtocolAgency || !updated2.IgnoreThoughtSignature || !updated2.StripThoughtSignatures {
		t.Fatalf("expected kept agency protocol and synced true flags, got protocol=%q ignore=%v strip=%v", updated2.BuildChatProtocol, updated2.IgnoreThoughtSignature, updated2.StripThoughtSignatures)
	}
	if !pooled.IgnoreThoughtSignatureEnabled() {
		t.Fatal("pooled IgnoreThoughtSignatureEnabled() = false, want true")
	}

	// 非法 BuildChatProtocol 必须拒绝保存
	invalid := updated2
	invalid.BuildChatProtocol = "bogus"
	if _, err := admin.UpdateRuntimeConfig(ctx, invalid); err == nil {
		t.Fatal("expected invalid BuildChatProtocol to fail validation")
	}
}

// TestAdminConfigBuildChatAccountsAndIgnoreThoughtSignatureHotReload 验证 BUILD_CHAT_ACCOUNTS 与 IGNORE_THOUGHT_SIGNATURE 联合热更新免重启、落盘往返与号池选号即时隔离
func TestAdminConfigBuildChatAccountsAndIgnoreThoughtSignatureHotReload(t *testing.T) {
	path := filepath.Join(t.TempDir(), ".env")
	cfg := config.Default()
	if err := cfg.Save(path); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	models := []aistudio.Model{
		{ID: "gemini-2.5-flash", Methods: []string{"generateContent"}},
		{ID: "gemini-2.5-flash-build", Methods: []string{"generateContent"}},
	}
	accBuild := &aistudio.Account{
		ID:     "acc-build",
		Config: aistudio.AccountConfig{Label: "acc-build", Enabled: true},
		State:  aistudio.AccountReady,
		Models: models,
	}
	accNormal := &aistudio.Account{
		ID:     "acc-normal",
		Config: aistudio.AccountConfig{Label: "acc-normal", Enabled: true},
		State:  aistudio.AccountReady,
		Models: models,
	}
	pool := aistudio.NewAccountPool([]*aistudio.Account{accBuild, accNormal}, 2)
	client := aistudio.NewClient(aistudio.ClientOptions{})
	pooled := aistudio.NewPooledService(pool, client)
	requests := newRequestRegistry()
	defer requests.close()
	service := newTrackedService(ctx, pooled, pool, requests, nil, time.Minute)
	service.pooled = pooled
	service.ApplyHotConfig(cfg)
	admin := newRuntimeAdmin(ctx, pool, nil, service, requests, nil, nil, cfg)
	admin.configPath = path
	manager := &runtimeManager{
		activeManagement: cfg,
		requests:         requests,
		current:          &runtimeGeneration{service: &stubStateService{state: "RUNNING"}, config: cfg},
	}

	value, err := admin.RuntimeConfig(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if value.BuildChatAccounts != "" || !value.IgnoreThoughtSignature || !value.StripThoughtSignatures {
		t.Fatalf("unexpected defaults: build_chat_accounts=%q ignore=%v strip=%v", value.BuildChatAccounts, value.IgnoreThoughtSignature, value.StripThoughtSignatures)
	}

	// 同时更新 BuildChatAccounts 与 IgnoreThoughtSignature=false：免重启、双字段同步且号池隔离即时生效
	value.BuildChatAccounts = "acc-build"
	value.IgnoreThoughtSignature = false
	updated, err := admin.UpdateRuntimeConfig(ctx, value)
	if err != nil {
		t.Fatalf("UpdateRuntimeConfig failed: %v", err)
	}
	decorated := manager.decorateRuntimeConfig(updated, cfg)
	if decorated.ServiceRestartRequired || decorated.ManagementRestartRequired {
		t.Fatalf("changing BuildChatAccounts + IgnoreThoughtSignature should not require restart: %+v", decorated)
	}
	if updated.BuildChatAccounts != "acc-build" || updated.IgnoreThoughtSignature || updated.StripThoughtSignatures {
		t.Fatalf("unexpected updated DTO: build_chat_accounts=%q ignore=%v strip=%v", updated.BuildChatAccounts, updated.IgnoreThoughtSignature, updated.StripThoughtSignatures)
	}
	saved, err := config.Load(path)
	if err != nil {
		t.Fatalf("config.Load failed: %v", err)
	}
	if saved.BuildChatAccounts != "acc-build" || saved.IgnoreThoughtSignature || saved.StripThoughtSignatures {
		t.Fatalf("unexpected saved config: build_chat_accounts=%q ignore=%v strip=%v", saved.BuildChatAccounts, saved.IgnoreThoughtSignature, saved.StripThoughtSignatures)
	}
	service.ApplyHotConfig(saved)
	if pooled.IgnoreThoughtSignatureEnabled() {
		t.Fatal("pooled IgnoreThoughtSignatureEnabled() = true, want false")
	}
	buildScope := pool.ScopedSelection(ctx, aistudio.AccountSelection{ModelID: "gemini-2.5-flash-build"})
	if !reflect.DeepEqual(buildScope.AllowedAccountIDs, []string{"acc-build"}) {
		t.Fatalf("build model AllowedAccountIDs = %v, want [acc-build]", buildScope.AllowedAccountIDs)
	}
	normalScope := pool.ScopedSelection(ctx, aistudio.AccountSelection{ModelID: "gemini-2.5-flash"})
	if !reflect.DeepEqual(normalScope.AllowedAccountIDs, []string{"acc-normal"}) {
		t.Fatalf("normal model AllowedAccountIDs = %v, want [acc-normal]", normalScope.AllowedAccountIDs)
	}

	// 关闭 BuildChatModels 并经 StripThoughtSignatures=true 双向回切：撤销 -build 隔离并恢复默认签名清理
	next := updated
	next.BuildChatModels = false
	next.StripThoughtSignatures = true
	updated2, err := admin.UpdateRuntimeConfig(ctx, next)
	if err != nil {
		t.Fatalf("UpdateRuntimeConfig(2) failed: %v", err)
	}
	if !updated2.IgnoreThoughtSignature || !updated2.StripThoughtSignatures || updated2.BuildChatModels {
		t.Fatalf("unexpected updated2: build_chat_models=%v ignore=%v strip=%v", updated2.BuildChatModels, updated2.IgnoreThoughtSignature, updated2.StripThoughtSignatures)
	}
	saved2, err := config.Load(path)
	if err != nil {
		t.Fatalf("config.Load(2) failed: %v", err)
	}
	service.ApplyHotConfig(saved2)
	if !pooled.IgnoreThoughtSignatureEnabled() {
		t.Fatal("pooled IgnoreThoughtSignatureEnabled() = false, want true")
	}
	normalScope2 := pool.ScopedSelection(ctx, aistudio.AccountSelection{ModelID: "gemini-2.5-flash"})
	if normalScope2.AllowedAccountIDs != nil {
		t.Fatalf("expected unrestricted normal model scope when BuildChatModels=false, got %v", normalScope2.AllowedAccountIDs)
	}
}

// TestCamoufoxAdvancedAdminConfigAndOptions 核对 Camoufox 高级设置的管理端保存、重启标记、无图形环境回退与 Worker 选项传递
func TestCamoufoxAdvancedAdminConfigAndOptions(t *testing.T) {
	path := filepath.Join(t.TempDir(), ".env")
	cfg := config.Default()
	cfg.WAABackend = config.WAABackendCamoufox
	if err := cfg.Save(path); err != nil {
		t.Fatal(err)
	}
	origHasDisplay := camoufoxHasDisplay
	t.Cleanup(func() { camoufoxHasDisplay = origHasDisplay })
	camoufoxHasDisplay = func() bool { return false }

	ctx := context.Background()
	pool := aistudio.NewAccountPool(nil, 1)
	requests := newRequestRegistry()
	admin := &runtimeAdmin{configPath: path, requests: requests, pool: pool, service: &trackedService{pool: pool}}

	value, err := admin.RuntimeConfig(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if value.CamoufoxHeaded || value.CamoufoxBrowserMode != config.CamoufoxBrowserModeIsolated || value.CamoufoxDisplayAvailable {
		t.Fatalf("initial value = %+v", value)
	}

	// 非法浏览器实例方式返回 400
	bad := value
	bad.CamoufoxBrowserMode = "invalid"
	if _, err := admin.UpdateRuntimeConfig(ctx, bad); err == nil {
		t.Fatal("invalid CAMOUFOX_BROWSER_MODE should fail")
	}

	// 保存非默认值并核对生成服务重启标记
	value.CamoufoxHeaded = true
	value.CamoufoxBrowserMode = config.CamoufoxBrowserModeShared
	updated, err := admin.UpdateRuntimeConfig(ctx, value)
	if err != nil {
		t.Fatal(err)
	}
	if !updated.CamoufoxHeaded || updated.CamoufoxBrowserMode != config.CamoufoxBrowserModeShared {
		t.Fatalf("updated = %+v", updated)
	}

	stateSvc := &stubStateService{state: "RUNNING"}
	manager := &runtimeManager{
		activeManagement: cfg,
		requests:         requests,
		current:          &runtimeGeneration{service: stateSvc, config: cfg},
	}
	if got := manager.decorateRuntimeConfig(updated, cfg); !got.ServiceRestartRequired {
		t.Fatalf("camoufox running service should require restart on camoufox advanced change: %+v", got)
	}
	// SpiderMonkey 后端运行时不因 Camoufox 高级设置要求重启
	smCfg := config.Default()
	smUpdated := updated
	smUpdated.WAABackend = config.WAABackendSpiderMonkey
	if got := manager.decorateRuntimeConfig(smUpdated, smCfg); got.ServiceRestartRequired {
		t.Fatalf("spidermonkey running service should not require restart: %+v", got)
	}

	// 核对 effectiveCamoufoxOptions 全部组合
	headed, shared, fallback := effectiveCamoufoxOptions(config.Config{
		WAABackend:          config.WAABackendCamoufox,
		CamoufoxHeaded:      true,
		CamoufoxBrowserMode: config.CamoufoxBrowserModeShared,
	}, true)
	if !headed || shared || fallback {
		t.Fatalf("headed with display = (%v, %v, %v), want (true, false, false)", headed, shared, fallback)
	}
	headed, shared, fallback = effectiveCamoufoxOptions(config.Config{
		WAABackend:          config.WAABackendCamoufox,
		CamoufoxHeaded:      true,
		CamoufoxBrowserMode: config.CamoufoxBrowserModeShared,
	}, false)
	if headed || !shared || !fallback {
		t.Fatalf("headed without display = (%v, %v, %v), want (false, true, true)", headed, shared, fallback)
	}
	headed, shared, fallback = effectiveCamoufoxOptions(config.Config{
		WAABackend:          config.WAABackendCamoufox,
		CamoufoxHeaded:      false,
		CamoufoxBrowserMode: config.CamoufoxBrowserModeShared,
	}, true)
	if headed || !shared || fallback {
		t.Fatalf("headless shared = (%v, %v, %v), want (false, true, false)", headed, shared, fallback)
	}
	for _, hasDisplay := range []bool{true, false} {
		headed, shared, fallback = effectiveCamoufoxOptions(config.Config{
			WAABackend:          config.WAABackendSpiderMonkey,
			CamoufoxHeaded:      true,
			CamoufoxBrowserMode: config.CamoufoxBrowserModeShared,
		}, hasDisplay)
		if headed || shared || fallback {
			t.Fatalf("spidermonkey with headed (hasDisplay=%v) = (%v, %v, %v), want (false, false, false)", hasDisplay, headed, shared, fallback)
		}
	}

	// 核对 SetCamoufoxOptions 与 workerConfigFor 传递 Headless 与 SharedBrowser
	acct := &aistudio.Account{ID: "a@example.com", StoragePath: filepath.Join(t.TempDir(), "state.json")}
	wmHeaded := &accountWorkerManager{camoufox: camoufoxWorkerPath, accounts: map[string]*accountWorker{
		acct.ID: {id: acct.ID, config: camoufoxnative.Options{Headless: true, SharedBrowser: true}},
	}}
	wmHeaded.SetCamoufoxOptions(true, false)
	if wmHeaded.accounts[acct.ID].config.Headless || wmHeaded.accounts[acct.ID].config.SharedBrowser {
		t.Fatalf("existing account config after SetCamoufoxOptions(true, false) = %+v, want Headless=false SharedBrowser=false", wmHeaded.accounts[acct.ID].config)
	}
	if opts := wmHeaded.workerConfigFor(acct, aistudio.AccountConfig{}); opts.Headless || opts.SharedBrowser {
		t.Fatalf("headed worker opts = %+v, want Headless=false SharedBrowser=false", opts)
	}
	wmHeadless := &accountWorkerManager{camoufox: camoufoxWorkerPath, accounts: map[string]*accountWorker{
		acct.ID: {id: acct.ID, config: camoufoxnative.Options{Headless: false, SharedBrowser: false}},
	}}
	wmHeadless.SetCamoufoxOptions(false, true)
	if !wmHeadless.accounts[acct.ID].config.Headless || !wmHeadless.accounts[acct.ID].config.SharedBrowser {
		t.Fatalf("existing account config after SetCamoufoxOptions(false, true) = %+v, want Headless=true SharedBrowser=true", wmHeadless.accounts[acct.ID].config)
	}
	if opts := wmHeadless.workerConfigFor(acct, aistudio.AccountConfig{}); !opts.Headless || !opts.SharedBrowser {
		t.Fatalf("headless shared worker opts = %+v, want Headless=true SharedBrowser=true", opts)
	}
}

// TestRoundRobinInlineMediaStickySelection 验证轮询模式下仍保留内联附件缓存粘性，并以 15 MiB (DirectInlineMediaMaxBytes) 与视频为分界设置 PreferIdlePage
func TestRoundRobinInlineMediaStickySelection(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	model := aistudio.Model{ID: "gemini-2.5-flash", Methods: []string{"generateContent"}}
	dirCached := t.TempDir()
	dirOther := t.TempDir()
	accCached := &aistudio.Account{
		ID:          "acc-cached@example.com",
		Directory:   dirCached,
		StoragePath: filepath.Join(dirCached, "storage-state.json"),
		RuntimePath: filepath.Join(dirCached, "runtime-state.json"),
		Config:      aistudio.DefaultAccountConfig("acc-cached@example.com"),
		State:       aistudio.AccountReady,
		Models:      []aistudio.Model{model},
	}
	accOther := &aistudio.Account{
		ID:          "acc-other@example.com",
		Directory:   dirOther,
		StoragePath: filepath.Join(dirOther, "storage-state.json"),
		RuntimePath: filepath.Join(dirOther, "runtime-state.json"),
		Config:      aistudio.DefaultAccountConfig("acc-other@example.com"),
		State:       aistudio.AccountReady,
		Models:      []aistudio.Model{model},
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
	boundaryPayload := make([]byte, aistudio.DirectInlineMediaMaxBytes)
	boundaryPayload[0] = 0x25
	boundaryPDF := []aistudio.Content{{
		Role:  aistudio.RoleUser,
		Parts: []aistudio.Part{{InlineData: aistudio.NewBlob("application/pdf", boundaryPayload)}},
	}}
	largePayload := make([]byte, aistudio.DirectInlineMediaMaxBytes+1)
	largePayload[0] = 0x89
	largeImg := []aistudio.Content{{
		Role:  aistudio.RoleUser,
		Parts: []aistudio.Part{{InlineData: aistudio.NewBlob("image/png", largePayload)}},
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
		name               string
		contents           []aistudio.Content
		wantPreferIdlePage bool
		wantPreferDrive    bool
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
			name:               "large non-video (>15MiB) enforces strong stickiness and PreferDrive",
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
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, totalBytes := inlineMediaInput(tc.contents)
			video := hasInlineVideo(tc.contents)
			sel := aistudio.AccountSelection{ModelID: model.ID, Method: "generateContent"}
			prefersDrive := service.applyInlineMediaSelection(ctx, &sel, tc.contents, model.ID, false, true, video, totalBytes)
			if !reflect.DeepEqual(sel.PreferredAccountIDs, []string{accCached.ID}) {
				t.Fatalf("PreferredAccountIDs = %v, want [%s]", sel.PreferredAccountIDs, accCached.ID)
			}
			if sel.PreferIdlePage != tc.wantPreferIdlePage {
				t.Fatalf("PreferIdlePage = %v, want %v", sel.PreferIdlePage, tc.wantPreferIdlePage)
			}
			if prefersDrive != tc.wantPreferDrive || sel.PreferDrive != tc.wantPreferDrive {
				t.Fatalf("prefersDrive=%v sel.PreferDrive=%v, want %v", prefersDrive, sel.PreferDrive, tc.wantPreferDrive)
			}
		})
	}

	// Build 通道不启用 Drive 内联附件粘性与 PreferDrive
	buildSel := aistudio.AccountSelection{ModelID: model.ID, Method: "generateContent", Channel: aistudio.ChannelBuild}
	_, largeBytes := inlineMediaInput(largeImg)
	if service.applyInlineMediaSelection(ctx, &buildSel, largeImg, model.ID, false, true, false, largeBytes) {
		t.Fatal("ChannelBuild should not set prefersDrive")
	}
	if len(buildSel.PreferredAccountIDs) != 0 || buildSel.PreferDrive {
		t.Fatalf("ChannelBuild selection = %+v, want empty PreferredAccountIDs and PreferDrive=false", buildSel)
	}
}
