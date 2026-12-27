package aistudio

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Mag1cFall/AIStudio2API/internal/camoufoxnative"
)

func jsonProtoOK(body string) *RPCResponse {
	return &RPCResponse{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{JSONProtobufContentType}},
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

func newTestReadyAccount(id string, modelIDs ...string) *Account {
	if len(modelIDs) == 0 {
		modelIDs = []string{"gemini-2.5-flash"}
	}
	models := make([]Model, 0, len(modelIDs))
	for _, m := range modelIDs {
		models = append(models, Model{ID: m, Methods: []string{"generateContent"}})
	}
	return &Account{
		ID:      id,
		Config:  AccountConfig{Enabled: true},
		State:   AccountReady,
		Models:  models,
		runtime: accountRuntimeState{Resources: make(map[string]ResourceBinding)},
	}
}

func newTestDriveRPC(token, folder string, onCall func(RPCRequest) (*RPCResponse, error)) *testRPCTransport {
	return &testRPCTransport{
		handler: func(req RPCRequest) (*RPCResponse, error) {
			if onCall != nil {
				if resp, err := onCall(req); resp != nil || err != nil {
					return resp, err
				}
			}
			switch req.Method {
			case "GenerateAccessToken":
				return jsonProtoOK(fmt.Sprintf("[%q]", token)), nil
			case "GetAppFolder":
				return jsonProtoOK(fmt.Sprintf("[%q]", folder)), nil
			default:
				return jsonProtoOK(`["ok"]`), nil
			}
		},
	}
}

// TestStickyRoutingForInlineMedia 测试内联附件键提取、InlineMediaAccounts 按字节/命中数排序、账户状态与精确过期过滤、空 allowed 切片过滤及分层 PreferIdlePage 调度
func TestStickyRoutingForInlineMedia(t *testing.T) {
	img1Data := []byte("image-data-1")
	img2Data := []byte("image-data-2-much-longer-payload")

	contents := []Content{
		{
			Parts: []Part{
				{Text: "hello"},
				{InlineData: &Blob{MIME: "image/png", Data: img1Data}, DisplayName: "img1.png"},
				{File: &FileRef{ID: "file-1"}},
			},
		},
		{
			Parts: []Part{
				// 重复项应被去重
				{InlineData: &Blob{MIME: "image/png", Data: img1Data}, DisplayName: "img1.png"},
				{InlineData: &Blob{MIME: "image/jpeg", Data: img2Data}, DisplayName: "img2.jpg"},
				{InlineData: nil},
				{InlineData: &Blob{MIME: "", Data: []byte("empty")}},
			},
		},
	}

	key1 := inlineMediaKeyOf(contents[0].Parts[1])
	key1Dup := inlineMediaKeyOf(contents[1].Parts[0])
	key2 := inlineMediaKeyOf(contents[1].Parts[1])
	if key1 != key1Dup {
		t.Fatalf("expected identical keys for duplicate inline part: %+v != %+v", key1, key1Dup)
	}
	if key1.name != "img1.png" || key1.mime != "image/png" {
		t.Errorf("unexpected key1: %+v", key1)
	}
	if key2.name != "img2.jpg" || key2.mime != "image/jpeg" {
		t.Errorf("unexpected key2: %+v", key2)
	}

	makeBinding := func(key inlineMediaKey, usedAt time.Time) ResourceBinding {
		return ResourceBinding{
			Kind:        "inline-media",
			Name:        key.name,
			MIME:        key.mime,
			SHA256:      key.sha256,
			DisplayName: key.name,
			CreatedAt:   usedAt,
			UsedAt:      usedAt,
		}
	}

	// 测试调度池按命中字节数降序排序与分层 PreferIdlePage 路由
	now := time.Now().UTC()
	acc1 := newTestReadyAccount("acc-1")
	acc2 := newTestReadyAccount("acc-2")
	acc3 := newTestReadyAccount("acc-3")

	// acc2 缓存了 img1 (较短)
	acc2.runtime.Resources["drive-img-1"] = makeBinding(key1, now)
	// acc3 缓存了 img1 和 img2 (总字节数最高，命中数也最高)
	acc3.runtime.Resources["drive-img-1-b"] = makeBinding(key1, now)
	acc3.runtime.Resources["drive-img-2-b"] = makeBinding(key2, now)

	// 单账户并发设为 2，便于验证账号忙（active==1 无空闲页）时的分层 PreferIdlePage 行为
	pool := NewAccountPool([]*Account{acc1, acc2, acc3}, 2)
	pool.SetRoutingStrategy("round-robin")

	// 1. 验证 InlineMediaAccounts 按总命中字节降序排列及 allowed 过滤（含空非 nil 切片）
	preferred := pool.InlineMediaAccounts(contents, nil)
	if len(preferred) != 2 || preferred[0] != "acc-3" || preferred[1] != "acc-2" {
		t.Fatalf("InlineMediaAccounts(all) = %v, want [acc-3 acc-2]", preferred)
	}
	filtered := pool.InlineMediaAccounts(contents, []string{"acc-1", "acc-2"})
	if len(filtered) != 1 || filtered[0] != "acc-2" {
		t.Fatalf("InlineMediaAccounts(allowed=[acc-1 acc-2]) = %v, want [acc-2]", filtered)
	}
	if emptyAllowed := pool.InlineMediaAccounts(contents, []string{}); emptyAllowed != nil {
		t.Fatalf("InlineMediaAccounts(allowed=[]) = %v, want nil", emptyAllowed)
	}

	ctx := context.Background()
	acquireAccount := func(sel AccountSelection) string {
		lease, err := pool.AcquireFor(ctx, sel)
		if err != nil {
			t.Fatalf("AcquireFor failed for selection %+v: %v", sel, err)
		}
		accountID := lease.Account().ID
		if err := lease.Release(); err != nil {
			t.Fatalf("lease.Release failed: %v", err)
		}
		return accountID
	}

	// 2. 验证空载时（<= 15 MiB PreferIdlePage=true）命中缓存账户 acc-3，即使 acc-3 刚刚被使用过
	smallSelection := AccountSelection{
		ModelID:             "gemini-2.5-flash",
		Method:              "generateContent",
		PreferredAccountIDs: preferred,
		PreferIdlePage:      true,
	}
	normalSelection := AccountSelection{
		ModelID: "gemini-2.5-flash",
		Method:  "generateContent",
	}
	for i := 0; i < 4; i++ {
		_ = acquireAccount(normalSelection)
		if picked := acquireAccount(smallSelection); picked != "acc-3" {
			t.Fatalf("idle small request %d: expected acc-3, got %s", i, picked)
		}
	}

	// 3. 分层验证：让 acc-3 占用 1 个槽位（无空闲页），acc-1 与 acc-2 空闲
	busyLease3, err := pool.AcquireFor(ctx, AccountSelection{ModelID: "gemini-2.5-flash", Method: "generateContent", AccountID: "acc-3"})
	if err != nil {
		t.Fatalf("AcquireFor(acc-3) failed: %v", err)
	}
	defer func() { _ = busyLease3.Release() }()

	// 3a. <= 15 MiB (PreferIdlePage=true)：acc-3 无空闲页时退让给下一个空闲缓存号 acc-2；若 acc-2 也忙则退让给无缓存空闲号 acc-1
	if !pool.HasPreferredIdlePage(smallSelection, []string{"acc-1", "acc-2", "acc-3"}) {
		t.Fatalf("expected HasPreferredIdlePage true while acc-2 is idle")
	}
	if picked := acquireAccount(smallSelection); picked != "acc-2" {
		t.Fatalf("small media with acc-3 busy should yield to idle cached acc-2, got %s", picked)
	}
	busyLease2, err := pool.AcquireFor(ctx, AccountSelection{ModelID: "gemini-2.5-flash", Method: "generateContent", AccountID: "acc-2"})
	if err != nil {
		t.Fatalf("AcquireFor(acc-2) failed: %v", err)
	}
	defer func() { _ = busyLease2.Release() }()

	if pool.HasPreferredIdlePage(smallSelection, []string{"acc-1", "acc-2", "acc-3"}) {
		t.Fatalf("expected HasPreferredIdlePage false when both acc-3 and acc-2 are busy")
	}
	if picked := acquireAccount(smallSelection); picked != "acc-1" {
		t.Fatalf("small media (<=15MiB) with all cached accounts busy should yield to idle acc-1, got %s", picked)
	}

	// 3b. > 15 MiB / 视频 (PreferIdlePage=false)：即便 acc-3 已占用 1 个槽位且 acc-1 空闲，仍强粘性命中 acc-3 防重传大文件
	largeSelection := AccountSelection{
		ModelID:             "gemini-2.5-flash",
		Method:              "generateContent",
		PreferredAccountIDs: preferred,
		PreferIdlePage:      false,
	}
	for i := 0; i < 4; i++ {
		if picked := acquireAccount(largeSelection); picked != "acc-3" {
			t.Fatalf("large media (>15MiB) request %d: expected strong sticky acc-3 even when busy, got %s", i, picked)
		}
	}

	// 4. 验证按字节数优先于附件数：acc-2 仅命中 img2 (32B)，acc-3 仅命中 img1 (12B) 时，acc-2 排在 acc-3 前面
	delete(acc2.runtime.Resources, "drive-img-1")
	acc2.runtime.Resources["drive-img-2-only"] = makeBinding(key2, now)
	delete(acc3.runtime.Resources, "drive-img-2-b")
	byBytes := pool.InlineMediaAccounts(contents, nil)
	if len(byBytes) != 2 || byBytes[0] != "acc-2" || byBytes[1] != "acc-3" {
		t.Fatalf("InlineMediaAccounts(by bytes) = %v, want [acc-2 acc-3]", byBytes)
	}

	// 5. 验证停用/受限/需重登账户与精确 inlineMediaIdle 边界过期绑定均被过滤
	t.Run("skips ineligible account states and exact inlineMediaIdle expiry", func(t *testing.T) {
		fresh := now.Add(-10 * time.Minute)
		expired := now.Add(-inlineMediaIdle)

		disabledAcc := &Account{
			ID: "acc-disabled", Config: AccountConfig{Enabled: false}, State: AccountReady,
			runtime: accountRuntimeState{Resources: map[string]ResourceBinding{"f-d1": makeBinding(key1, fresh), "f-d2": makeBinding(key2, fresh)}},
		}
		restrictedAcc := &Account{
			ID: "acc-restricted", Config: AccountConfig{Enabled: true}, State: AccountRestricted,
			runtime: accountRuntimeState{Resources: map[string]ResourceBinding{"f-r1": makeBinding(key1, fresh), "f-r2": makeBinding(key2, fresh)}},
		}
		authRequiredAcc := &Account{
			ID: "acc-auth-required", Config: AccountConfig{Enabled: true}, State: AccountAuthRequired,
			runtime: accountRuntimeState{Resources: map[string]ResourceBinding{"f-a1": makeBinding(key1, fresh), "f-a2": makeBinding(key2, fresh)}},
		}
		expiredAcc := &Account{
			ID: "acc-expired", Config: AccountConfig{Enabled: true}, State: AccountReady,
			runtime: accountRuntimeState{Resources: map[string]ResourceBinding{"f-e1": makeBinding(key1, expired), "f-e2": makeBinding(key2, expired)}},
		}
		readyFreshAcc := &Account{
			ID: "acc-ready-fresh", Config: AccountConfig{Enabled: true}, State: AccountReady,
			runtime: accountRuntimeState{Resources: map[string]ResourceBinding{"f-ok1": makeBinding(key1, fresh)}},
		}

		ineligibleOnly := NewAccountPool([]*Account{disabledAcc, restrictedAcc, authRequiredAcc, expiredAcc}, 2)
		if got := ineligibleOnly.InlineMediaAccounts(contents, nil); len(got) != 0 {
			t.Fatalf("InlineMediaAccounts(ineligible/expired) = %v, want empty", got)
		}

		mixed := NewAccountPool([]*Account{disabledAcc, restrictedAcc, authRequiredAcc, expiredAcc, readyFreshAcc}, 2)
		if got := mixed.InlineMediaAccounts(contents, nil); len(got) != 1 || got[0] != readyFreshAcc.ID {
			t.Fatalf("InlineMediaAccounts(mixed) = %v, want [%s]", got, readyFreshAcc.ID)
		}
		if got := mixed.InlineMediaAccounts(contents, []string{disabledAcc.ID}); len(got) != 0 {
			t.Fatalf("InlineMediaAccounts(allowed=[disabled]) = %v, want empty", got)
		}
		if got := mixed.InlineMediaAccounts(contents, []string{}); got != nil {
			t.Fatalf("InlineMediaAccounts(allowed=[]) = %v, want nil", got)
		}
	})
}

type testRPCTransport struct {
	mu         sync.Mutex
	callCounts map[string]int
	handler    func(RPCRequest) (*RPCResponse, error)
}

func (m *testRPCTransport) Do(ctx context.Context, req RPCRequest) (*RPCResponse, error) {
	m.mu.Lock()
	if m.callCounts == nil {
		m.callCounts = make(map[string]int)
	}
	m.callCounts[req.Method]++
	m.mu.Unlock()
	if m.handler != nil {
		return m.handler(req)
	}
	return &RPCResponse{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(`["mock"]`))}, nil
}

type stubPageCatalogErrorProvider struct {
	err error
}

func (p stubPageCatalogErrorProvider) PageCatalog(_ context.Context, _ string, _ bool) (camoufoxnative.PageCatalog, error) {
	return camoufoxnative.PageCatalog{}, p.err
}

// TestClientDriveCachingAndNoAuthMemoization 测试 fetchDriveTokenFor/fetchAppFolderFor 正负缓存、AccountPool.driveFull authGeneration 失效、持久化 DriveDenied/DriveGranted 与服务/号池清理入口及 GetAppFolder 401 短路恢复
func TestClientDriveCachingAndNoAuthMemoization(t *testing.T) {
	ctx := context.Background()

	transport := newTestDriveRPC("mock-access-token-xyz", "app-folder-id-123", nil)
	acc := newTestReadyAccount("valid-user")
	pool := NewAccountPool([]*Account{acc}, 2)
	catalogErr := errors.New("stub-catalog-stop")
	client := NewClient(ClientOptions{
		Transport: transport,
		Pages:     stubPageCatalogErrorProvider{err: catalogErr},
	})
	service := NewPooledService(pool, client)

	// 1. 测试 fetchDriveTokenFor / fetchAppFolderFor 正缓存（按 account 与 authGen 命中）
	for i := range 2 {
		token, err := client.fetchDriveTokenFor(ctx, acc.ID, acc, acc.authGeneration)
		if err != nil || token != "mock-access-token-xyz" {
			t.Fatalf("fetchDriveTokenFor #%d failed: token=%s err=%v", i+1, token, err)
		}
		folder, err := client.fetchAppFolderFor(ctx, acc.ID, acc, acc.authGeneration, nil)
		if err != nil || folder != "app-folder-id-123" {
			t.Fatalf("fetchAppFolderFor #%d failed: folder=%s err=%v", i+1, folder, err)
		}
	}
	transport.mu.Lock()
	generateCalls, folderCalls := transport.callCounts["GenerateAccessToken"], transport.callCounts["GetAppFolder"]
	transport.mu.Unlock()
	if generateCalls != 1 || folderCalls != 1 {
		t.Errorf("expected 1 GenerateAccessToken and 1 GetAppFolder call, got token=%d folder=%d", generateCalls, folderCalls)
	}

	// 2. 测试 PooledService.InvalidateDriveCache 同时清理 client 缓存与持久化 DriveDenied，但保留 DriveGranted
	pool.recordDriveAccess(acc, DriveDenied)
	if unavail, quota := pool.driveUnavailableState(acc.ID, acc, time.Now()); !unavail || quota {
		t.Fatalf("driveUnavailableState before invalidate = (%v,%v), want (true,false)", unavail, quota)
	}
	service.InvalidateDriveCache(acc.ID)
	if unavail, _ := pool.driveUnavailableState(acc.ID, acc, time.Now()); unavail {
		t.Errorf("expected InvalidateDriveCache to clear DriveDenied")
	}
	pool.mu.Lock()
	driveAfterInvalidate := acc.runtime.Drive
	pool.mu.Unlock()
	if driveAfterInvalidate != "" {
		t.Errorf("expected InvalidateDriveCache to reset DriveDenied to empty, got %q", driveAfterInvalidate)
	}
	if _, err := client.fetchDriveTokenFor(ctx, acc.ID, acc, acc.authGeneration); err != nil {
		t.Fatalf("fetchDriveTokenFor after invalidate failed: %v", err)
	}
	if _, err := client.fetchAppFolderFor(ctx, acc.ID, acc, acc.authGeneration, nil); err != nil {
		t.Fatalf("fetchAppFolderFor after invalidate failed: %v", err)
	}
	transport.mu.Lock()
	generateCallsAfterInvalidate, folderCallsAfterInvalidate := transport.callCounts["GenerateAccessToken"], transport.callCounts["GetAppFolder"]
	transport.mu.Unlock()
	if generateCallsAfterInvalidate != 2 || folderCallsAfterInvalidate != 2 {
		t.Errorf("expected 2 token & folder calls after invalidate, got token=%d folder=%d", generateCallsAfterInvalidate, folderCallsAfterInvalidate)
	}
	pool.recordDriveAccess(acc, DriveGranted)
	service.InvalidateDriveCache(acc.ID)
	pool.mu.Lock()
	grantedAfterInvalidate := acc.runtime.Drive
	pool.mu.Unlock()
	if grantedAfterInvalidate != DriveGranted {
		t.Errorf("expected InvalidateDriveCache to preserve DriveGranted, got %q", grantedAfterInvalidate)
	}

	// 3. 测试内存 markDriveFull 跟踪 authGeneration 并在代次变更或 TTL 到期后失效（含 DriveFull()）；持久化 DriveDenied 不随 authGeneration++ 失效
	pool.markDriveFull(acc)
	if !pool.DriveFull() {
		t.Fatalf("expected DriveFull() true after markDriveFull")
	}
	if unavail, quota := pool.driveUnavailableState(acc.ID, acc, time.Now()); !unavail || !quota {
		t.Fatalf("driveUnavailableState(full) = (%v,%v), want (true,true)", unavail, quota)
	}
	pool.mu.Lock()
	acc.authGeneration++
	pool.mu.Unlock()
	if pool.DriveFull() {
		t.Errorf("expected authGeneration bump to invalidate DriveFull()")
	}
	if unavail, _ := pool.driveUnavailableState(acc.ID, acc, time.Now()); unavail {
		t.Errorf("expected authGeneration bump to invalidate prior driveFull mark")
	}
	pool.markDriveFull(acc)
	if unavail, quota := pool.driveUnavailableState(acc.ID, acc, time.Now()); !unavail || !quota {
		t.Fatalf("driveUnavailableState(quota) = (%v,%v), want (true,true)", unavail, quota)
	}
	if unavail, _ := pool.driveUnavailableState(acc.ID, acc, time.Now().Add(driveQuotaFullTTL+time.Second)); unavail {
		t.Errorf("expected driveUnavailableState to expire after driveQuotaFullTTL")
	}
	pool.recordDriveAccess(acc, DriveDenied)
	pool.mu.Lock()
	acc.authGeneration++
	pool.mu.Unlock()
	if unavail, quota := pool.driveUnavailableState(acc.ID, acc, time.Now()); !unavail || quota {
		t.Errorf("expected persistent DriveDenied to survive authGeneration bump, got (%v,%v)", unavail, quota)
	}

	// 4. 测试 ClearAccountState、RefreshAccountModels、RefreshAccountState(wait=false/true) 与 VerifyAccount 清理 driveFull / DriveDenied，且不抹掉 DriveGranted
	pool.recordDriveAccess(acc, DriveDenied)
	pool.markDriveFull(acc)
	if err := pool.ClearAccountState(acc.ID); err != nil {
		t.Fatalf("ClearAccountState failed: %v", err)
	}
	if unavail, _ := pool.driveUnavailableState(acc.ID, acc, time.Now()); unavail {
		t.Errorf("expected ClearAccountState to clear driveFull and DriveDenied")
	}
	pool.mu.Lock()
	driveAfterClear := acc.runtime.Drive
	pool.mu.Unlock()
	if driveAfterClear != "" {
		t.Errorf("expected ClearAccountState to reset DriveDenied to empty, got %q", driveAfterClear)
	}
	pool.recordDriveAccess(acc, DriveGranted)
	pool.markDriveFull(acc)
	if err := pool.ClearAccountState(acc.ID); err != nil {
		t.Fatalf("ClearAccountState(DriveGranted) failed: %v", err)
	}
	if unavail, _ := pool.driveUnavailableState(acc.ID, acc, time.Now()); unavail {
		t.Errorf("expected ClearAccountState to clear driveFull even when DriveGranted")
	}
	pool.mu.Lock()
	grantedAfterClear := acc.runtime.Drive
	pool.mu.Unlock()
	if grantedAfterClear != DriveGranted {
		t.Errorf("expected ClearAccountState to preserve DriveGranted, got %q", grantedAfterClear)
	}

	pool.recordDriveAccess(acc, DriveDenied)
	if _, err := service.RefreshAccountModels(ctx, acc.ID, false); !errors.Is(err, catalogErr) {
		t.Fatalf("RefreshAccountModels err = %v, want %v", err, catalogErr)
	}
	if unavail, _ := pool.driveUnavailableState(acc.ID, acc, time.Now()); unavail {
		t.Errorf("expected RefreshAccountModels to clear DriveDenied")
	}

	pool.recordDriveAccess(acc, DriveDenied)
	if _, err := service.RefreshAccountState(ctx, acc.ID, false); !errors.Is(err, catalogErr) {
		t.Fatalf("RefreshAccountState(wait=false) err = %v, want %v", err, catalogErr)
	}
	if unavail, _ := pool.driveUnavailableState(acc.ID, acc, time.Now()); !unavail {
		t.Errorf("expected RefreshAccountState(wait=false) to preserve DriveDenied")
	}
	if _, err := service.RefreshAccountState(ctx, acc.ID, true); !errors.Is(err, catalogErr) {
		t.Fatalf("RefreshAccountState(wait=true) err = %v, want %v", err, catalogErr)
	}
	if unavail, _ := pool.driveUnavailableState(acc.ID, acc, time.Now()); unavail {
		t.Errorf("expected RefreshAccountState(wait=true) to clear DriveDenied")
	}

	pool.markDriveFull(acc)
	pool.recordDriveAccess(acc, DriveDenied)
	if err := service.VerifyAccount(ctx, acc.ID); !errors.Is(err, catalogErr) {
		t.Fatalf("VerifyAccount err = %v, want %v", err, catalogErr)
	}
	if unavail, _ := pool.driveUnavailableState(acc.ID, acc, time.Now()); unavail {
		t.Errorf("expected VerifyAccount to clear driveFull and DriveDenied")
	}

	// 5. 端到端验证 GetAppFolder 401 unauthorized_client 写入持久化 DriveDenied 并短路，经 InvalidateDriveCache 清除后恢复正常上传并写入正缓存与 DriveGranted
	t.Run("GetAppFolder unauthorized_client negative cache and recovery", func(t *testing.T) {
		var rpcCalls atomic.Int32
		var deny atomic.Bool
		deny.Store(true)

		base := newTestDriveRPC("token-123", "folder-123", func(req RPCRequest) (*RPCResponse, error) {
			rpcCalls.Add(1)
			if deny.Load() && (req.Method == "GetAppFolder" || req.Method == "GenerateAccessToken") {
				return nil, &RPCError{
					Method:     req.Method,
					StatusCode: http.StatusUnauthorized,
					Code:       16,
					Message:    "OAuth error: unauthorized_client.",
				}
			}
			return nil, nil
		})
		driveTr := &testDriveRPCTransport{testRPCTransport: base}
		noAuthAcc := newTestReadyAccount("acc-drive-noauth")
		noAuthPool := NewAccountPool([]*Account{noAuthAcc}, 2)
		noAuthClient := NewClient(ClientOptions{Transport: driveTr})
		noAuthSvc := NewPooledService(noAuthPool, noAuthClient)

		lease, err := noAuthPool.AcquireFor(ctx, AccountSelection{AccountID: noAuthAcc.ID, anyState: true})
		if err != nil {
			t.Fatalf("AcquireFor failed: %v", err)
		}
		defer func() { _ = lease.Release() }()

		video := []Content{{Role: RoleUser, Parts: []Part{{InlineData: NewBlob("video/mp4", []byte("vid-noauth-1")), DisplayName: "v1.mp4"}}}}

		// 预置 authGen=0 的 token，使首次探测只发 GetAppFolder 单路请求，避免并发 token 游离 flight 干扰计数
		noAuthClient.storeDriveTokenFor(noAuthAcc.ID, noAuthAcc, 0, "tok-pre", time.Now())

		// 首次上传因 GetAppFolder 401 写入持久化 DriveDenied 并回退内联
		rew1, c1, err := noAuthSvc.UploadInlineMediaToLease(ctx, lease, video, nil, false)
		if err != nil || rew1[0].Parts[0].InlineData == nil || rew1[0].Parts[0].File != nil {
			t.Fatalf("first upload fallback failed: err=%v part=%+v", err, rew1)
		}
		_ = c1.Cleanup()
		if unavail, quota := noAuthPool.driveUnavailableState(noAuthAcc.ID, noAuthAcc, time.Now()); !unavail || quota {
			t.Fatalf("driveUnavailableState = (%v,%v), want (true,false)", unavail, quota)
		}
		callsAfterFirst := rpcCalls.Load()
		if callsAfterFirst != 1 {
			t.Fatalf("expected 1 GetAppFolder RPC call, got %d", callsAfterFirst)
		}

		// 第二次调用命中持久化 DriveDenied 短路，零额外 RPC
		rew2, c2, err := noAuthSvc.UploadInlineMediaToLease(ctx, lease, video, nil, false)
		if err != nil || rew2[0].Parts[0].InlineData == nil {
			t.Fatalf("cached noauth fallback failed: err=%v", err)
		}
		_ = c2.Cleanup()
		if rpcCalls.Load() != callsAfterFirst {
			t.Fatalf("negative cache missed: rpcCalls=%d want %d", rpcCalls.Load(), callsAfterFirst)
		}

		// DriveDenied 跨越 authGeneration++，经 InvalidateDriveCache 清除后恢复上传并写入正缓存与 DriveGranted
		deny.Store(false)
		noAuthPool.mu.Lock()
		noAuthAcc.authGeneration++
		newGen := noAuthAcc.authGeneration
		noAuthPool.mu.Unlock()
		if unavail, quota := noAuthPool.driveUnavailableState(noAuthAcc.ID, noAuthAcc, time.Now()); !unavail || quota {
			t.Fatalf("expected persistent DriveDenied to survive authGeneration bump, got (%v,%v)", unavail, quota)
		}
		noAuthSvc.InvalidateDriveCache(noAuthAcc.ID)
		lease2, err := noAuthPool.AcquireFor(ctx, AccountSelection{AccountID: noAuthAcc.ID, anyState: true})
		if err != nil {
			t.Fatalf("AcquireFor(lease2) failed: %v", err)
		}
		defer func() { _ = lease2.Release() }()

		rew3, c3, err := noAuthSvc.UploadInlineMediaToLease(ctx, lease2, video, nil, false)
		if err != nil || rew3[0].Parts[0].File == nil {
			t.Fatalf("upload after InvalidateDriveCache failed: err=%v part=%+v", err, rew3)
		}
		_ = c3.Cleanup()
		if tok := noAuthClient.cachedDriveTokenFor(noAuthAcc.ID, noAuthAcc, newGen); tok != "token-123" {
			t.Fatalf("cached token = %q, want token-123", tok)
		}
		if fld := noAuthClient.cachedAppFolderFor(noAuthAcc.ID, noAuthAcc, newGen); fld != "folder-123" {
			t.Fatalf("cached appFolder = %q, want folder-123", fld)
		}
		callsAfterSuccess := rpcCalls.Load()
		if tok, err := noAuthClient.fetchDriveTokenFor(ctx, noAuthAcc.ID, noAuthAcc, newGen); err != nil || tok != "token-123" {
			t.Fatalf("cached fetchDriveTokenFor = (%q,%v)", tok, err)
		}
		if fld, err := noAuthClient.fetchAppFolderFor(ctx, noAuthAcc.ID, noAuthAcc, newGen, nil); err != nil || fld != "folder-123" {
			t.Fatalf("cached fetchAppFolderFor = (%q,%v)", fld, err)
		}
		if rpcCalls.Load() != callsAfterSuccess {
			t.Fatalf("positive cache missed: rpcCalls=%d want %d", rpcCalls.Load(), callsAfterSuccess)
		}
		noAuthPool.mu.Lock()
		driveState := noAuthAcc.runtime.Drive
		noAuthPool.mu.Unlock()
		if driveState != DriveGranted {
			t.Fatalf("expected DriveGranted after successful Drive upload, got %q", driveState)
		}
	})
}

// TestCanDirectInlineMediaThreshold 测试 15 MiB 阈值与视频排除在 canAsyncInlineDriveUpload、RequestNeedsSyncDriveUpload 与 RequestPrefersDrive 上的一致性
func TestCanDirectInlineMediaThreshold(t *testing.T) {
	// 1. canAsyncInlineDriveUpload
	if canAsyncInlineDriveUpload(nil, 0) {
		t.Errorf("expected false for nil jobs")
	}
	if canAsyncInlineDriveUpload([]inlineMediaUploadJob{}, 0) {
		t.Errorf("expected false for empty jobs")
	}
	smallImg := []inlineMediaUploadJob{{blob: &Blob{MIME: "image/png", Data: make([]byte, 1<<20)}}}
	if !canAsyncInlineDriveUpload(smallImg, 1<<20) {
		t.Errorf("expected true for 1 MiB image")
	}
	exactImg := []inlineMediaUploadJob{{blob: &Blob{MIME: "image/jpeg", Data: make([]byte, DirectInlineMediaMaxBytes)}}}
	if !canAsyncInlineDriveUpload(exactImg, DirectInlineMediaMaxBytes) {
		t.Errorf("expected true for exact 15 MiB image")
	}
	exactPDF := []inlineMediaUploadJob{{blob: &Blob{MIME: "application/pdf", Data: make([]byte, DirectInlineMediaMaxBytes)}}}
	if !canAsyncInlineDriveUpload(exactPDF, DirectInlineMediaMaxBytes) {
		t.Errorf("expected true for exact 15 MiB PDF")
	}
	overLimit := []inlineMediaUploadJob{{blob: &Blob{MIME: "image/jpeg", Data: make([]byte, DirectInlineMediaMaxBytes+1)}}}
	if canAsyncInlineDriveUpload(overLimit, DirectInlineMediaMaxBytes+1) {
		t.Errorf("expected false for 15 MiB + 1 byte image")
	}
	multiOK := []inlineMediaUploadJob{
		{blob: &Blob{MIME: "image/png", Data: make([]byte, 10<<20)}},
		{blob: &Blob{MIME: "application/pdf", Data: make([]byte, 5<<20)}},
	}
	if !canAsyncInlineDriveUpload(multiOK, 15<<20) {
		t.Errorf("expected true for 10 MiB + 5 MiB = 15 MiB batch")
	}
	if canAsyncInlineDriveUpload(multiOK, (15<<20)+1) {
		t.Errorf("expected false when pendingBytes > 15 MiB")
	}
	// 视频即便很小也不走直接内联加后台上传
	for _, mimeType := range []string{"video/mp4", "VIDEO/WEBM"} {
		videoJob := []inlineMediaUploadJob{{blob: &Blob{MIME: mimeType, Data: make([]byte, 100<<10)}}}
		if canAsyncInlineDriveUpload(videoJob, 100<<10) {
			t.Errorf("expected false for %s", mimeType)
		}
	}
	mixedVideo := []inlineMediaUploadJob{
		{blob: &Blob{MIME: "image/png", Data: make([]byte, 1<<20)}},
		{blob: &Blob{MIME: "video/mp4", Data: make([]byte, 1<<10)}},
	}
	if canAsyncInlineDriveUpload(mixedVideo, (1<<20)+(1<<10)) {
		t.Errorf("expected false when any job is video")
	}

	// 2. RequestNeedsSyncDriveUpload（严格对齐 canAsyncInlineDriveUpload，含同内容去重）
	if RequestNeedsSyncDriveUpload([]Content{{Role: RoleUser, Parts: []Part{{Text: "hello"}}}}, false) {
		t.Errorf("text-only should not need sync Drive upload")
	}
	img10m := NewBlob("image/png", make([]byte, 10<<20))
	pdf5m := NewBlob("application/pdf", make([]byte, 5<<20))
	pdf1b := NewBlob("application/pdf", []byte("x"))
	smallVid := NewBlob("video/mp4", []byte("mp4-bytes"))
	img16m := NewBlob("image/png", make([]byte, 16<<20))

	// 重复的 10 MiB 图片去重后仍 <= 15 MiB
	dup10m := []Content{{Role: RoleUser, Parts: []Part{
		{InlineData: img10m, DisplayName: "same.png"},
		{InlineData: img10m, DisplayName: "same.png"},
	}}}
	if RequestNeedsSyncDriveUpload(dup10m, false) {
		t.Errorf("deduplicated 10 MiB image should not need sync Drive upload")
	}
	// 10 MiB + 5 MiB = 15 MiB 边界不需同步上传；再加 1 字节超过 15 MiB 需要同步上传
	exact15mContents := []Content{{Role: RoleUser, Parts: []Part{
		{InlineData: img10m, DisplayName: "a.png"},
		{InlineData: pdf5m, DisplayName: "b.pdf"},
	}}}
	if RequestNeedsSyncDriveUpload(exact15mContents, false) {
		t.Errorf("exact 15 MiB batch should not need sync Drive upload")
	}
	over15mContents := []Content{{Role: RoleUser, Parts: []Part{
		{InlineData: img10m, DisplayName: "a.png"},
		{InlineData: pdf5m, DisplayName: "b.pdf"},
		{InlineData: pdf1b, DisplayName: "c.pdf"},
	}}}
	if !RequestNeedsSyncDriveUpload(over15mContents, false) {
		t.Errorf("15 MiB + 1 byte batch should need sync Drive upload")
	}
	// 视频无论多小都需要同步上传
	vidContents := []Content{{Role: RoleUser, Parts: []Part{{InlineData: smallVid, DisplayName: "clip.mp4"}}}}
	if !RequestNeedsSyncDriveUpload(vidContents, false) || !RequestNeedsSyncDriveUpload(vidContents, true) {
		t.Errorf("video should always need sync Drive upload")
	}
	// keepImages=true 跳过 interactionInline 可内联图片及模型轮音频，其余非内联附件立即需要同步上传
	bigImgContents := []Content{{Role: RoleUser, Parts: []Part{{InlineData: img16m, DisplayName: "big.png"}}}}
	if !RequestNeedsSyncDriveUpload(bigImgContents, false) {
		t.Errorf("16 MiB image with keepImages=false should need sync Drive upload")
	}
	if RequestNeedsSyncDriveUpload(bigImgContents, true) {
		t.Errorf("image/png with keepImages=true should be skipped by interactionInline")
	}
	assistantAudioContents := []Content{{Role: RoleAssistant, Parts: []Part{{InlineData: NewBlob("audio/mpeg", make([]byte, DirectInlineMediaMaxBytes+1)), DisplayName: "reply.mp3"}}}}
	if RequestNeedsSyncDriveUpload(assistantAudioContents, true) {
		t.Errorf("RoleAssistant audio/* with keepImages=true should be skipped by interactionInline")
	}
	userAudioContents := []Content{{Role: RoleUser, Parts: []Part{{InlineData: NewBlob("audio/mpeg", []byte("mp3")), DisplayName: "prompt.mp3"}}}}
	if !RequestNeedsSyncDriveUpload(userAudioContents, true) {
		t.Errorf("RoleUser audio/* with keepImages=true should need sync Drive upload")
	}
	smallPDFContents := []Content{{Role: RoleUser, Parts: []Part{{InlineData: pdf1b, DisplayName: "tiny.pdf"}}}}
	if RequestNeedsSyncDriveUpload(smallPDFContents, false) {
		t.Errorf("tiny PDF with keepImages=false should not need sync Drive upload")
	}
	if !RequestNeedsSyncDriveUpload(smallPDFContents, true) {
		t.Errorf("tiny PDF with keepImages=true should need sync Drive upload")
	}

	// 3. RequestPrefersDrive（视频或总字节 > 15 MiB 优先选 Drive 账户）与 RequestDriveRequirement（仅看 200 MiB 硬限与 keepImages 上游不接受内联的类型）
	if RequestPrefersDrive(exact15mContents, false) {
		t.Errorf("exact 15 MiB non-video should not prefer Drive")
	}
	if !RequestPrefersDrive(over15mContents, false) {
		t.Errorf("15 MiB + 1 byte should prefer Drive")
	}
	if !RequestPrefersDrive(vidContents, false) || !RequestPrefersDrive(vidContents, true) {
		t.Errorf("small video should prefer Drive")
	}
	if reqErr := RequestDriveRequirement(vidContents, false); reqErr != nil {
		t.Errorf("<=200 MiB video with keepImages=false should not be a hard Drive requirement, got %v", reqErr)
	}
	if reqErr := RequestDriveRequirement(vidContents, true); reqErr != nil {
		t.Errorf("<=200 MiB video with keepImages=true can fall back to inline in v0.4.3, got %v", reqErr)
	}
	zipContents := []Content{{Role: RoleUser, Parts: []Part{{InlineData: NewBlob("application/zip", []byte("PK")), DisplayName: "archive.zip"}}}}
	if reqErr := RequestDriveRequirement(zipContents, true); reqErr == nil || reqErr.DriveOnlyMIME != "application/zip" {
		t.Errorf("application/zip with keepImages=true should require Drive with DriveOnlyMIME, got %v", reqErr)
	}
	if RequestPrefersDrive(bigImgContents, true) {
		t.Errorf("image/png with keepImages=true should be skipped in RequestPrefersDrive")
	}
	if RequestPrefersDrive(assistantAudioContents, true) {
		t.Errorf("RoleAssistant audio/* with keepImages=true should be skipped in RequestPrefersDrive")
	}
	if reqErr := RequestDriveRequirement(assistantAudioContents, true); reqErr != nil {
		t.Errorf("RoleAssistant audio/* with keepImages=true should not require Drive, got %v", reqErr)
	}
	if !RequestPrefersDrive(bigImgContents, false) {
		t.Errorf("16 MiB image with keepImages=false should prefer Drive")
	}
	bigPDFContents := []Content{{Role: RoleUser, Parts: []Part{{InlineData: NewBlob("application/pdf", make([]byte, DirectInlineMediaMaxBytes+1)), DisplayName: "big.pdf"}}}}
	if !RequestPrefersDrive(bigPDFContents, true) {
		t.Errorf(">15 MiB PDF with keepImages=true should prefer Drive")
	}
}

// TestFormatBytes 验证字节数自适应格式化逻辑
func TestFormatBytes(t *testing.T) {
	testCases := []struct {
		bytes    int64
		expected string
	}{
		{0, "0B"},
		{512, "512B"},
		{1023, "1023B"},
		{1024, "1KB"},
		{1536, "1.50KB"},
		{12950448, "12.35MB"},
		{15 * 1024 * 1024, "15MB"},
		{1024 * 1024 * 1024, "1GB"},
		{1099511627776, "1TB"},
	}

	for _, tc := range testCases {
		t.Run(fmt.Sprintf("%d", tc.bytes), func(t *testing.T) {
			if got := FormatBytes(tc.bytes); got != tc.expected {
				t.Errorf("FormatBytes(%d) = %q, expected %q", tc.bytes, got, tc.expected)
			}
		})
	}
}

type testDriveRPCTransport struct {
	*testRPCTransport
	mu      sync.Mutex
	uploads []UploadRequest
}

func (d *testDriveRPCTransport) UploadDrive(_ context.Context, _ string, _ string, req UploadRequest) (FileRef, error) {
	d.mu.Lock()
	d.uploads = append(d.uploads, req)
	idx := len(d.uploads)
	d.mu.Unlock()
	return FileRef{ID: fmt.Sprintf("drive-uploaded-%d", idx), Name: req.Name, MIME: req.MIME}, nil
}

func (d *testDriveRPCTransport) DownloadDrive(_ context.Context, _, _, _ string) (MediaStream, error) {
	return MediaStream{}, fmt.Errorf("not implemented")
}

func (d *testDriveRPCTransport) DeleteDrive(_ context.Context, _, _, _ string) error {
	return nil
}

func (d *testDriveRPCTransport) ReadDriveFile(_ context.Context, _, _, _ string) {}

// TestUploadInlineMediaKeepImages 验证 keepImages=true 时图片保持内联、非图片同步上传 Drive
func TestUploadInlineMediaKeepImages(t *testing.T) {
	ctx := context.Background()
	transport := &testDriveRPCTransport{testRPCTransport: newTestDriveRPC("mock-token", "mock-folder", nil)}
	acc := newTestReadyAccount("acc-omni", "gemini-omni-flash")
	pool := NewAccountPool([]*Account{acc}, 2)
	service := NewPooledService(pool, NewClient(ClientOptions{Transport: transport}))

	lease, err := pool.AcquireFor(ctx, AccountSelection{AccountID: acc.ID, anyState: true})
	if err != nil {
		t.Fatalf("AcquireFor failed: %v", err)
	}
	defer func() { _ = lease.Release() }()

	contents := []Content{{
		Role: RoleUser,
		Parts: []Part{
			{InlineData: &Blob{MIME: "image/png", Data: []byte("png-image-bytes")}, DisplayName: "frame.png"},
			{InlineData: &Blob{MIME: "application/pdf", Data: []byte("%PDF-1.4 mock")}, DisplayName: "doc.pdf"},
		},
	}}

	rewritten, copies, err := service.UploadInlineMediaToLease(ctx, lease, contents, nil, true)
	if err != nil {
		t.Fatalf("UploadInlineMediaToLease(keepImages=true) failed: %v", err)
	}
	defer func() { _ = copies.Cleanup() }()

	if rewritten[0].Parts[0].InlineData == nil || rewritten[0].Parts[0].File != nil {
		t.Fatalf("expected image part to stay inline when keepImages=true, got %+v", rewritten[0].Parts[0])
	}
	if rewritten[0].Parts[1].File == nil || rewritten[0].Parts[1].InlineData != nil {
		t.Fatalf("expected non-image PDF part to be uploaded to Drive when keepImages=true, got %+v", rewritten[0].Parts[1])
	}
	transport.mu.Lock()
	uploadCount := len(transport.uploads)
	transport.mu.Unlock()
	if uploadCount != 1 {
		t.Fatalf("expected exactly 1 synchronous Drive upload (PDF only), got %d", uploadCount)
	}
}

type mockPageUploaderRuntime struct {
	workerRuntime
	token          string
	denied         bool
	beforeCalled   int
	onBeforeUpload func()
	inlinedFiles   []inlineFile
	uploadedFiles  []FileRef
}

func (m *mockPageUploaderRuntime) driveDenied(_ context.Context) bool {
	return m.denied
}

func (m *mockPageUploaderRuntime) beforeUpload(_ context.Context, _ bool) string {
	m.beforeCalled++
	if m.onBeforeUpload != nil {
		m.onBeforeUpload()
	}
	return m.token
}

func (m *mockPageUploaderRuntime) inlined(ctx context.Context, _ bool, files []inlineFile, count func(context.Context, []byte) ([]byte, error)) {
	m.inlinedFiles = append(m.inlinedFiles, files...)
	for range files {
		if count != nil {
			_, _ = count(ctx, []byte(`[]`))
		}
	}
}

func (m *mockPageUploaderRuntime) uploaded(ctx context.Context, files []FileRef, drive pageDrive) {
	m.uploadedFiles = append(m.uploadedFiles, files...)
	for _, f := range files {
		if drive.count != nil {
			_, _ = drive.count(ctx, []byte(`[]`))
		}
		if drive.read != nil {
			drive.read(ctx, f.ID)
		}
	}
}

// TestUploadInlineMediaWithPageUploader 验证 Case 3 融合 pageUploader（DriveFileReader 与 page token 复用）以及 driveDenied 页面内联短路
func TestUploadInlineMediaWithPageUploader(t *testing.T) {
	ctx := context.Background()
	videoContents := []Content{{
		Role:  RoleUser,
		Parts: []Part{{InlineData: &Blob{MIME: "video/mp4", Data: []byte("mock-video-bytes")}, DisplayName: "clip.mp4"}},
	}}

	t.Run("pageUploader with DriveFileReader and cached page token", func(t *testing.T) {
		base := newTestDriveRPC("unused-token", "mock-folder", nil)
		transport := &testDriveRPCTransport{testRPCTransport: base}
		acc := newTestReadyAccount("acc-uploader")
		pool := NewAccountPool([]*Account{acc}, 2)
		service := NewPooledService(pool, NewClient(ClientOptions{Transport: transport}))

		mockRuntime := &mockPageUploaderRuntime{token: "page-cached-token"}
		pageWorkers.Store(acc.ID, &NativeWorker{accountID: acc.ID, runtime: mockRuntime})
		t.Cleanup(func() { pageWorkers.Delete(acc.ID) })

		lease, err := pool.AcquireFor(ctx, AccountSelection{AccountID: acc.ID, anyState: true})
		if err != nil {
			t.Fatalf("AcquireFor failed: %v", err)
		}
		defer func() { _ = lease.Release() }()

		rewritten, copies, err := service.UploadInlineMediaToLease(ctx, lease, videoContents, nil, false)
		if err != nil {
			t.Fatalf("UploadInlineMediaToLease failed: %v", err)
		}
		defer func() { _ = copies.Cleanup() }()

		if mockRuntime.beforeCalled != 1 {
			t.Errorf("expected beforeUpload called once, got %d", mockRuntime.beforeCalled)
		}
		if len(mockRuntime.uploadedFiles) != 1 || mockRuntime.uploadedFiles[0].ID != "drive-uploaded-1" {
			t.Errorf("unexpected uploadedFiles: %+v", mockRuntime.uploadedFiles)
		}
		if rewritten[0].Parts[0].File == nil || rewritten[0].Parts[0].File.ID != "drive-uploaded-1" {
			t.Errorf("expected rewritten file ref, got %+v", rewritten[0].Parts[0])
		}
		base.mu.Lock()
		genTokenCalls, countCalls := base.callCounts["GenerateAccessToken"], base.callCounts["CountTokens"]
		base.mu.Unlock()
		if genTokenCalls != 0 {
			t.Errorf("expected GenerateAccessToken skipped when page token available, got %d", genTokenCalls)
		}
		if countCalls != 1 {
			t.Errorf("expected companion CountTokens called once, got %d", countCalls)
		}
	})

	t.Run("driveDenied triggers inlined without GenerateAccessToken or GetAppFolder", func(t *testing.T) {
		base := newTestDriveRPC("unused-token", "unused-folder", nil)
		transport := &testDriveRPCTransport{testRPCTransport: base}
		acc := newTestReadyAccount("acc-drive-denied")
		pool := NewAccountPool([]*Account{acc}, 2)
		service := NewPooledService(pool, NewClient(ClientOptions{Transport: transport}))

		mockRuntime := &mockPageUploaderRuntime{denied: true}
		pageWorkers.Store(acc.ID, &NativeWorker{accountID: acc.ID, runtime: mockRuntime})
		t.Cleanup(func() { pageWorkers.Delete(acc.ID) })

		lease, err := pool.AcquireFor(ctx, AccountSelection{AccountID: acc.ID, anyState: true})
		if err != nil {
			t.Fatalf("AcquireFor failed: %v", err)
		}
		defer func() { _ = lease.Release() }()

		rewritten, copies, err := service.UploadInlineMediaToLease(ctx, lease, videoContents, nil, false)
		if err != nil {
			t.Fatalf("expected inline fallback on driveDenied, got err: %v", err)
		}
		defer func() { _ = copies.Cleanup() }()

		if mockRuntime.beforeCalled != 1 {
			t.Errorf("expected beforeUpload called once, got %d", mockRuntime.beforeCalled)
		}
		if len(mockRuntime.inlinedFiles) != 1 || mockRuntime.inlinedFiles[0].name != "clip.mp4" {
			t.Errorf("expected inlined called with clip.mp4, got %+v", mockRuntime.inlinedFiles)
		}
		if len(mockRuntime.uploadedFiles) != 0 {
			t.Errorf("expected uploaded not called when driveDenied, got %+v", mockRuntime.uploadedFiles)
		}
		if rewritten[0].Parts[0].InlineData == nil || rewritten[0].Parts[0].File != nil {
			t.Errorf("expected part to remain inline when driveDenied, got %+v", rewritten[0].Parts[0])
		}
		base.mu.Lock()
		genTokenCalls := base.callCounts["GenerateAccessToken"]
		folderCalls := base.callCounts["GetAppFolder"]
		countCalls := base.callCounts["CountTokens"]
		base.mu.Unlock()
		if genTokenCalls != 0 || folderCalls != 0 || countCalls != 1 {
			t.Errorf("RPC calls=(token=%d, folder=%d, count=%d), want (0, 0, 1)", genTokenCalls, folderCalls, countCalls)
		}
		transport.mu.Lock()
		uploadCount := len(transport.uploads)
		transport.mu.Unlock()
		if uploadCount != 0 {
			t.Errorf("expected 0 Drive uploads when driveDenied, got %d", uploadCount)
		}
	})
}

// TestUploadInlineMediaCanceledAfterBeforeUpload 验证 beforeUpload 返回后若 targetCtx 已取消，立即返回取消错误且不触发后台 prewarmInlineMediaAsync
func TestUploadInlineMediaCanceledAfterBeforeUpload(t *testing.T) {
	ctx := context.Background()
	prewarmRPC := make(chan string, 4)
	base := newTestDriveRPC("mock-token", "mock-folder", func(req RPCRequest) (*RPCResponse, error) {
		prewarmRPC <- req.Method
		return nil, nil
	})
	transport := &testDriveRPCTransport{testRPCTransport: base}
	acc := newTestReadyAccount("acc-cancel-after-before")
	pool := NewAccountPool([]*Account{acc}, 2)
	service := NewPooledService(pool, NewClient(ClientOptions{Transport: transport}))

	reqCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	mockRuntime := &mockPageUploaderRuntime{
		token:          "page-cached-token",
		onBeforeUpload: cancel,
	}
	pageWorkers.Store(acc.ID, &NativeWorker{accountID: acc.ID, runtime: mockRuntime})
	t.Cleanup(func() { pageWorkers.Delete(acc.ID) })

	lease, err := pool.AcquireFor(ctx, AccountSelection{AccountID: acc.ID, anyState: true})
	if err != nil {
		t.Fatalf("AcquireFor failed: %v", err)
	}
	defer func() { _ = lease.Release() }()

	// 小图片原本符合 Case 2 快速直传与后台预热条件；取消后必须被安全拦截
	contents := []Content{{
		Role:  RoleUser,
		Parts: []Part{{InlineData: &Blob{MIME: "image/png", Data: []byte("small-png-bytes")}, DisplayName: "small.png"}},
	}}
	rewritten, copies, err := service.UploadInlineMediaToLease(reqCtx, lease, contents, nil, false)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled error, got %v", err)
	}
	if rewritten != nil || copies != nil {
		t.Fatalf("expected nil rewritten and copies on cancel, got rewritten=%v copies=%v", rewritten, copies)
	}
	if mockRuntime.beforeCalled != 1 {
		t.Fatalf("expected beforeUpload called once, got %d", mockRuntime.beforeCalled)
	}

	service.waitAsyncInlineUploads()
	select {
	case method := <-prewarmRPC:
		t.Fatalf("unexpected background prewarm RPC call after cancel: %s", method)
	case <-time.After(50 * time.Millisecond):
	}
	transport.mu.Lock()
	uploadCount := len(transport.uploads)
	transport.mu.Unlock()
	if uploadCount != 0 {
		t.Fatalf("expected 0 background Drive uploads after cancel, got %d", uploadCount)
	}
}

type blockingDriveRPCTransport struct {
	*testRPCTransport
	mu               sync.Mutex
	uploadCalls      int
	deletedIDs       []string
	hadLeaseOnUpload bool
	hadFlightOnUp    bool
	uploadStarted    chan struct{}
	releaseUpload    chan struct{}
}

func (b *blockingDriveRPCTransport) UploadDrive(ctx context.Context, _ string, _ string, req UploadRequest) (FileRef, error) {
	_, hasLease := AccountLeaseFromContext(ctx)
	_, hasFlight := flightAccountFromContext(ctx)
	b.mu.Lock()
	b.uploadCalls++
	idx := b.uploadCalls
	b.hadLeaseOnUpload = b.hadLeaseOnUpload || hasLease
	b.hadFlightOnUp = b.hadFlightOnUp || hasFlight
	started := b.uploadStarted
	release := b.releaseUpload
	b.mu.Unlock()
	if started != nil {
		select {
		case started <- struct{}{}:
		default:
		}
	}
	if release != nil {
		select {
		case <-release:
		case <-ctx.Done():
			return FileRef{}, ctx.Err()
		}
	}
	return FileRef{ID: fmt.Sprintf("prewarm-file-%d", idx), Name: req.Name, MIME: req.MIME}, nil
}

func (b *blockingDriveRPCTransport) DownloadDrive(_ context.Context, _, _, _ string) (MediaStream, error) {
	return MediaStream{}, fmt.Errorf("not implemented")
}

func (b *blockingDriveRPCTransport) DeleteDrive(_ context.Context, _, _, fileID string) error {
	b.mu.Lock()
	b.deletedIDs = append(b.deletedIDs, fileID)
	b.mu.Unlock()
	return nil
}

// TestPrewarmInlineMediaDetachedAndDeduplicated 验证后台 prewarmInlineMediaAsync 脱离已释放租约与已取消请求继续运行，并与后续并发请求经 doInlineUpload 共享去重且绑定结果可被后续请求直接复用
func TestPrewarmInlineMediaDetachedAndDeduplicated(t *testing.T) {
	ctx := context.Background()
	transport := &blockingDriveRPCTransport{
		testRPCTransport: newTestDriveRPC("prewarm-token", "prewarm-folder", nil),
		uploadStarted:    make(chan struct{}, 2),
		releaseUpload:    make(chan struct{}),
	}
	acc := newTestReadyAccount("acc-prewarm-dedup")
	pool := NewAccountPool([]*Account{acc}, 2)
	service := NewPooledService(pool, NewClient(ClientOptions{Transport: transport}))

	pdfContents := []Content{{
		Role:  RoleUser,
		Parts: []Part{{InlineData: NewBlob("application/pdf", []byte("%PDF-1.4 shared-prewarm-payload")), DisplayName: "shared.pdf"}},
	}}

	// 请求 1 (keepImages=false, <=15MiB): 走 Case 2 快速内联直传并启动脱离租约的后台预热
	req1Ctx, cancelReq1 := context.WithCancel(ctx)
	lease1, err := pool.AcquireFor(ctx, AccountSelection{AccountID: acc.ID, anyState: true})
	if err != nil {
		t.Fatalf("AcquireFor(req1) failed: %v", err)
	}
	rewritten1, copies1, err := service.UploadInlineMediaToLease(req1Ctx, lease1, pdfContents, nil, false)
	if err != nil {
		t.Fatalf("req1 UploadInlineMediaToLease failed: %v", err)
	}
	if rewritten1[0].Parts[0].InlineData == nil || rewritten1[0].Parts[0].File != nil {
		t.Fatalf("req1 should stay inline on Case 2 fast path, got %+v", rewritten1[0].Parts[0])
	}
	// 等待后台预热进入 UploadDrive 后，立刻清理 copies1、释放 lease1 并取消 req1Ctx
	select {
	case <-transport.uploadStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for background prewarm UploadDrive to start")
	}
	if err := copies1.Cleanup(); err != nil {
		t.Fatalf("copies1.Cleanup failed: %v", err)
	}
	if err := lease1.Release(); err != nil {
		t.Fatalf("lease1.Release failed: %v", err)
	}
	cancelReq1()

	// 请求 2 (keepImages=true, PDF 走 Case 3 同步路径): 与进行中的后台预热通过 doInlineUpload 合并去重
	lease2, err := pool.AcquireFor(ctx, AccountSelection{AccountID: acc.ID, anyState: true})
	if err != nil {
		t.Fatalf("AcquireFor(req2) failed: %v", err)
	}
	defer func() { _ = lease2.Release() }()
	type req2Out struct {
		contents []Content
		copies   *TemporaryFileCopies
		err      error
	}
	req2Done := make(chan req2Out, 1)
	go func() {
		c, cp, uerr := service.UploadInlineMediaToLease(ctx, lease2, pdfContents, nil, true)
		req2Done <- req2Out{contents: c, copies: cp, err: uerr}
	}()

	// 给请求 2 短暂时间汇入在途 doInlineUpload，然后放行单次 UploadDrive
	time.Sleep(30 * time.Millisecond)
	close(transport.releaseUpload)

	out2 := <-req2Done
	service.waitAsyncInlineUploads()
	if out2.err != nil {
		t.Fatalf("req2 UploadInlineMediaToLease failed: %v", out2.err)
	}
	defer func() { _ = out2.copies.Cleanup() }()
	if out2.contents[0].Parts[0].File == nil || out2.contents[0].Parts[0].File.ID != "prewarm-file-1" {
		t.Fatalf("req2 expected deduplicated FileRef prewarm-file-1, got %+v", out2.contents[0].Parts[0])
	}

	transport.mu.Lock()
	uploadCalls := transport.uploadCalls
	hadLease := transport.hadLeaseOnUpload
	hadFlight := transport.hadFlightOnUp
	transport.mu.Unlock()
	if uploadCalls != 1 {
		t.Fatalf("expected exactly 1 UploadDrive call via doInlineUpload dedup, got %d", uploadCalls)
	}
	if hadLease {
		t.Fatal("expected prewarm UploadDrive context to detach AccountLease")
	}
	if !hadFlight {
		t.Fatal("expected prewarm UploadDrive context to carry flightAccount")
	}

	// 请求 3 (keepImages=false): 命中账户内联缓存（Case 1），直接复用 prewarm-file-1，零额外上传
	rewritten3, copies3, err := service.UploadInlineMediaToLease(ctx, lease2, pdfContents, nil, false)
	if err != nil {
		t.Fatalf("req3 UploadInlineMediaToLease failed: %v", err)
	}
	defer func() { _ = copies3.Cleanup() }()
	if rewritten3[0].Parts[0].File == nil || rewritten3[0].Parts[0].File.ID != "prewarm-file-1" || rewritten3[0].Parts[0].InlineData != nil {
		t.Fatalf("req3 expected cached FileRef prewarm-file-1, got %+v", rewritten3[0].Parts[0])
	}
	transport.mu.Lock()
	uploadCallsAfterReq3 := transport.uploadCalls
	transport.mu.Unlock()
	if uploadCallsAfterReq3 != 1 {
		t.Fatalf("expected no additional UploadDrive on Case 1 cache hit, got %d", uploadCallsAfterReq3)
	}
}

type summaryTestDriveTransport struct {
	doRPC           func(context.Context, RPCRequest) (*RPCResponse, error)
	uploadDrive     func(context.Context, string, string, UploadRequest) (FileRef, error)
	mu              sync.Mutex
	deletedIDs      []string
	invalidatedAccs []string
}

func (s *summaryTestDriveTransport) Do(ctx context.Context, req RPCRequest) (*RPCResponse, error) {
	return s.doRPC(ctx, req)
}

func (s *summaryTestDriveTransport) UploadDrive(ctx context.Context, accountID, token string, req UploadRequest) (FileRef, error) {
	return s.uploadDrive(ctx, accountID, token, req)
}

func (s *summaryTestDriveTransport) DownloadDrive(_ context.Context, _, _, _ string) (MediaStream, error) {
	return MediaStream{}, fmt.Errorf("not implemented")
}

func (s *summaryTestDriveTransport) DeleteDrive(_ context.Context, _, _, fileID string) error {
	s.mu.Lock()
	s.deletedIDs = append(s.deletedIDs, fileID)
	s.mu.Unlock()
	return nil
}

func (s *summaryTestDriveTransport) InvalidateAccountDrive(accountID string) {
	s.mu.Lock()
	s.invalidatedAccs = append(s.invalidatedAccs, accountID)
	s.mu.Unlock()
}

// TestCase3UploadFailureSummaryMergeRegression 验证融合后的 Case 3 uploadFailureSummary 三处高危路径：
// 1. 配额满 + 确定认证失效并发时，不得吞掉认证失效，且必须清理 Drive 缓存并确认账户认证失败；
// 2. Lookup 阶段缺授权 + 内部取消经 lookupSummary.allAuthMissing() 正确回退，调用 replaceUploaded() 替换已缓存附件并触发页面 inlineOnPage；
// 3. 并发上传后 bindOrCleanupInlineJobs 报错必须同时记入 summary，避免被并发的 storageQuotaExceeded 误判为 allQuotaExceeded 而静默吞错。
func TestCase3UploadFailureSummaryMergeRegression(t *testing.T) {
	ctx := context.Background()
	defaultSummaryRPC := func(tok, fld string) func(context.Context, RPCRequest) (*RPCResponse, error) {
		return func(_ context.Context, req RPCRequest) (*RPCResponse, error) {
			switch req.Method {
			case "GenerateAccessToken":
				return jsonProtoOK(fmt.Sprintf("[%q]", tok)), nil
			case "GetAppFolder":
				return jsonProtoOK(fmt.Sprintf("[%q]", fld)), nil
			default:
				return jsonProtoOK(`[]`), nil
			}
		}
	}

	t.Run("quota exceeded plus auth failure keeps auth failure and invalidates drive cache", func(t *testing.T) {
		quotaErr := &RPCError{
			Method:     "DriveUpload",
			StatusCode: http.StatusForbidden,
			Message:    `{"error":{"errors":[{"reason":"storageQuotaExceeded"}]}}`,
		}
		authErr := &RPCError{
			Method:     "DriveUpload",
			StatusCode: http.StatusUnauthorized,
			Code:       16,
			Message:    "Invalid Credentials",
		}

		// 先直接验证 uploadFailureSummary 与 allErrorsMatch 在 [quota, auth] 顺序下不会误判为 allQuotaExceeded 或吞掉 authErr
		if driveStorageQuotaExceeded(errors.Join(quotaErr, authErr)) {
			t.Fatal("driveStorageQuotaExceeded(Join(quota, auth)) = true, want false")
		}
		if !DefinitiveAuthenticationFailure(errors.Join(quotaErr, authErr)) {
			t.Fatal("DefinitiveAuthenticationFailure(Join(quota, auth)) = false, want true")
		}
		var directSummary uploadFailureSummary
		directSummary.add(quotaErr, false)
		directSummary.add(authErr, false)
		if directSummary.allQuotaExceeded() {
			t.Fatal("directSummary.allQuotaExceeded() = true when authErr also present, want false")
		}
		if directSummary.authErr != authErr {
			t.Fatalf("directSummary.authErr = %v, want %v", directSummary.authErr, authErr)
		}

		// 端到端验证 Case 3 并发上传遇到认证失效与配额满时，返回确定认证失效、清理 Drive 缓存并确认账户认证失败
		v1Entered := make(chan struct{})
		releaseV1 := make(chan struct{})
		transport := &summaryTestDriveTransport{
			doRPC: defaultSummaryRPC("fresh-tok", "fresh-folder"),
			uploadDrive: func(_ context.Context, _, _ string, req UploadRequest) (FileRef, error) {
				if req.Name == "v1.mp4" {
					close(v1Entered)
					<-releaseV1
					return FileRef{}, quotaErr
				}
				<-v1Entered
				close(releaseV1)
				return FileRef{}, authErr
			},
		}

		acc := newTestReadyAccount("acc-quota-auth")
		pool := NewAccountPool([]*Account{acc}, 2)
		var sessionChecked atomic.Int32
		pool.SetSessionCheck(func(_ context.Context, _ *Account) error {
			sessionChecked.Add(1)
			return camoufoxnative.ErrAuthenticationRequired
		})
		client := NewClient(ClientOptions{Transport: transport})
		service := NewPooledService(pool, client)

		lease, err := pool.AcquireFor(ctx, AccountSelection{AccountID: acc.ID, anyState: true})
		if err != nil {
			t.Fatalf("AcquireFor failed: %v", err)
		}
		defer func() { _ = lease.Release() }()

		contents := []Content{{
			Role: RoleUser,
			Parts: []Part{
				{InlineData: NewBlob("video/mp4", []byte("video-one-quota")), DisplayName: "v1.mp4"},
				{InlineData: NewBlob("video/mp4", []byte("video-two-auth")), DisplayName: "v2.mp4"},
			},
		}}

		_, _, uploadErr := service.UploadInlineMediaToLease(ctx, lease, contents, nil, false)
		if uploadErr == nil {
			t.Fatal("expected non-nil error when auth failure co-occurs with storageQuotaExceeded")
		}
		if !DefinitiveAuthenticationFailure(uploadErr) {
			t.Fatalf("expected DefinitiveAuthenticationFailure(err)=true, got %v", uploadErr)
		}
		if tok := client.cachedDriveTokenFor(acc.ID, acc, acc.authGeneration); tok != "" {
			t.Fatalf("expected drive token cache invalidated, got %q", tok)
		}
		if folder := client.cachedAppFolderFor(acc.ID, acc, acc.authGeneration); folder != "" {
			t.Fatalf("expected app folder cache invalidated, got %q", folder)
		}
		transport.mu.Lock()
		invalidated := append([]string(nil), transport.invalidatedAccs...)
		transport.mu.Unlock()
		if len(invalidated) == 0 || invalidated[0] != acc.ID {
			t.Fatalf("expected transport InvalidateAccountDrive(%q), got %v", acc.ID, invalidated)
		}
		if sessionChecked.Load() == 0 {
			t.Fatal("expected ConfirmAuthenticationFailure to run session check")
		}
		if acc.State != AccountAuthRequired {
			t.Fatalf("expected account state %q after auth failure, got %q", AccountAuthRequired, acc.State)
		}
	})

	t.Run("lookup auth missing plus internal cancel falls back, replaces cached items and calls inlineOnPage", func(t *testing.T) {
		folderStarted := make(chan struct{})
		transport := &summaryTestDriveTransport{
			doRPC: func(reqCtx context.Context, req RPCRequest) (*RPCResponse, error) {
				switch req.Method {
				case "GetAppFolder":
					close(folderStarted)
					<-reqCtx.Done()
					return nil, reqCtx.Err()
				case "GenerateAccessToken":
					<-folderStarted
					return nil, &RPCError{
						Method:     "GenerateAccessToken",
						StatusCode: http.StatusUnauthorized,
						Code:       16,
						Message:    "OAuth error: unauthorized_client.",
					}
				case "CountTokens":
					return jsonProtoOK(`[10]`), nil
				default:
					return jsonProtoOK(`[]`), nil
				}
			},
			uploadDrive: func(_ context.Context, _, _ string, _ UploadRequest) (FileRef, error) {
				t.Error("UploadDrive should not be called when lookup fails with unauthorized_client")
				return FileRef{}, errors.New("unexpected UploadDrive")
			},
		}

		cachedImg := NewBlob("image/png", []byte("cached-png-bytes"))
		cachedPart := Part{InlineData: cachedImg, DisplayName: "cached.png"}
		cachedKey := inlineMediaKeyOf(cachedPart)
		dir := t.TempDir()
		acc := newTestReadyAccount("acc-lookup-noauth-cancel")
		acc.Directory = dir
		acc.RuntimePath = filepath.Join(dir, runtimeStateName)
		pool := NewAccountPool([]*Account{acc}, 2)
		if err := pool.bindInlineMediaBatchAccount(ctx, acc, []inlineMediaBinding{{
			file: FileRef{ID: "cached-file-0", Name: "cached.png", MIME: cachedImg.MIME},
			key:  cachedKey,
			size: int64(len(cachedImg.Data)),
		}}); err != nil {
			t.Fatalf("bindInlineMediaBatchAccount failed: %v", err)
		}
		service := NewPooledService(pool, NewClient(ClientOptions{Transport: transport}))

		mockRuntime := &mockPageUploaderRuntime{}
		pageWorkers.Store(acc.ID, &NativeWorker{accountID: acc.ID, runtime: mockRuntime})
		t.Cleanup(func() { pageWorkers.Delete(acc.ID) })

		lease, err := pool.AcquireFor(ctx, AccountSelection{AccountID: acc.ID, anyState: true})
		if err != nil {
			t.Fatalf("AcquireFor failed: %v", err)
		}
		defer func() { _ = lease.Release() }()

		contents := []Content{{
			Role: RoleUser,
			Parts: []Part{
				cachedPart,
				{InlineData: NewBlob("video/mp4", []byte("new-video-bytes")), DisplayName: "pending.mp4"},
			},
		}}

		rewritten, copies, err := service.UploadInlineMediaToLease(ctx, lease, contents, nil, false)
		if err != nil {
			t.Fatalf("expected graceful fallback via lookupSummary.allAuthMissing(), got err: %v", err)
		}
		defer func() { _ = copies.Cleanup() }()

		if rewritten[0].Parts[0].File == nil || rewritten[0].Parts[0].File.ID != "cached-file-0" || rewritten[0].Parts[0].InlineData != nil {
			t.Fatalf("expected replaceUploaded() to rewrite cached part 0 to FileRef cached-file-0, got %+v", rewritten[0].Parts[0])
		}
		if rewritten[0].Parts[1].InlineData == nil || rewritten[0].Parts[1].File != nil {
			t.Fatalf("expected un-uploaded video part 1 to stay inline, got %+v", rewritten[0].Parts[1])
		}
		if len(mockRuntime.inlinedFiles) != 1 || mockRuntime.inlinedFiles[0].name != "pending.mp4" {
			t.Fatalf("expected inlineOnPage() called with staged pending.mp4, got %+v", mockRuntime.inlinedFiles)
		}
	})

	t.Run("bindOrCleanupInlineJobs error recorded in summary prevents quota fallback swallowing", func(t *testing.T) {
		uploadedOK := make(chan struct{})
		transport := &summaryTestDriveTransport{
			doRPC: defaultSummaryRPC("bind-tok", "bind-folder"),
			uploadDrive: func(_ context.Context, _, _ string, req UploadRequest) (FileRef, error) {
				if req.Name == "v-ok-bind-conflict.mp4" {
					close(uploadedOK)
					// 返回一个已被另一账户绑定的文件 ID，使 bindOrCleanupInlineJobs 返回冲突错误并回收孤儿文件
					return FileRef{ID: "owned-by-other", Name: req.Name, MIME: req.MIME}, nil
				}
				<-uploadedOK
				return FileRef{}, &RPCError{
					Method:     "DriveUpload",
					StatusCode: http.StatusForbidden,
					Message:    `{"error":{"errors":[{"reason":"storageQuotaExceeded"}]}}`,
				}
			},
		}

		otherAcc := &Account{
			ID:      "acc-other-owner",
			Config:  AccountConfig{Enabled: true},
			State:   AccountReady,
			runtime: accountRuntimeState{Resources: map[string]ResourceBinding{"owned-by-other": {Kind: "inline-media"}}},
		}
		dir := t.TempDir()
		targetAcc := newTestReadyAccount("acc-bind-err")
		targetAcc.Directory = dir
		targetAcc.RuntimePath = filepath.Join(dir, runtimeStateName)
		pool := NewAccountPool([]*Account{otherAcc, targetAcc}, 2)
		service := NewPooledService(pool, NewClient(ClientOptions{Transport: transport}))

		lease, err := pool.AcquireFor(ctx, AccountSelection{AccountID: targetAcc.ID, anyState: true})
		if err != nil {
			t.Fatalf("AcquireFor failed: %v", err)
		}
		defer func() { _ = lease.Release() }()

		contents := []Content{{
			Role: RoleUser,
			Parts: []Part{
				{InlineData: NewBlob("video/mp4", []byte("video-bind-conflict")), DisplayName: "v-ok-bind-conflict.mp4"},
				{InlineData: NewBlob("video/mp4", []byte("video-quota-full")), DisplayName: "v-quota.mp4"},
			},
		}}

		_, _, uploadErr := service.UploadInlineMediaToLease(ctx, lease, contents, nil, false)
		if uploadErr == nil {
			t.Fatal("expected bindOrCleanupInlineJobs error not to be swallowed by concurrent storageQuotaExceeded")
		}
		if !strings.Contains(uploadErr.Error(), "owned-by-other") {
			t.Fatalf("expected bind error mentioning owned-by-other, got %v", uploadErr)
		}
		transport.mu.Lock()
		deleted := append([]string(nil), transport.deletedIDs...)
		transport.mu.Unlock()
		if len(deleted) != 1 || deleted[0] != "owned-by-other" {
			t.Fatalf("expected orphan file owned-by-other to be deleted by bindOrCleanupInlineJobs, got %v", deleted)
		}
	})
}

// TestRoundRobinStickyAndModelGroupsAlignment 验证 round-robin-sticky 轮询与 MODEL_GROUPS 的 HasPreferredIdlePage / tryAcquireGroupLocked 粘性优先排序
func TestRoundRobinStickyAndModelGroupsAlignment(t *testing.T) {
	ctx := context.Background()

	t.Run("round-robin-sticky rotates accounts and supports RoundRobinStandbyNext", func(t *testing.T) {
		accA := newTestReadyAccount("acc-a", "gemini-2.5-flash")
		accB := newTestReadyAccount("acc-b", "gemini-2.5-flash")
		accC := newTestReadyAccount("acc-c", "gemini-2.5-flash")
		accStandby := newTestReadyAccount("acc-d", "gemini-2.5-flash")
		pool := NewAccountPool([]*Account{accA, accB, accC, accStandby}, 2)
		pool.SetRoutingStrategy("round-robin-sticky")

		sel := AccountSelection{
			ModelID:           "gemini-2.5-flash",
			Method:            "generateContent",
			AllowedAccountIDs: []string{"acc-a", "acc-b", "acc-c"},
		}
		var picked []string
		for range 3 {
			lease, err := pool.AcquireFor(ctx, sel)
			if err != nil {
				t.Fatalf("AcquireFor failed: %v", err)
			}
			picked = append(picked, lease.Account().ID)
			if err := lease.Release(); err != nil {
				t.Fatalf("lease.Release failed: %v", err)
			}
		}
		want := []string{"acc-a", "acc-b", "acc-c"}
		for i := range want {
			if picked[i] != want[i] {
				t.Fatalf("round-robin-sticky rotation = %v, want %v", picked, want)
			}
		}

		// acc-d 从未使用，应排在已使用的热账户 acc-b 之前
		if !pool.RoundRobinStandbyNext(sel, []string{"acc-a", "acc-b"}, "acc-d") {
			t.Fatal("expected RoundRobinStandbyNext true under round-robin-sticky for unused standby")
		}
		// 模型组同样按 round-robin-sticky 轮询
		groupSel := AccountSelection{
			Method:            "generateContent",
			AllowedAccountIDs: []string{"acc-a", "acc-b", "acc-c"},
			Models:            []AccountSelection{{ModelID: "gemini-2.5-flash"}},
		}
		var groupPicked []string
		for range 3 {
			lease, err := pool.AcquireFor(ctx, groupSel)
			if err != nil {
				t.Fatalf("AcquireFor(group) failed: %v", err)
			}
			groupPicked = append(groupPicked, lease.Account().ID)
			if err := lease.Release(); err != nil {
				t.Fatalf("lease.Release(group) failed: %v", err)
			}
		}
		for i := range want {
			if groupPicked[i] != want[i] {
				t.Fatalf("round-robin-sticky group rotation = %v, want %v", groupPicked, want)
			}
		}
	})

	t.Run("MODEL_GROUPS HasPreferredIdlePage and sticky precedence over PreferDrive", func(t *testing.T) {
		accGranted := newTestReadyAccount("acc-granted", "gemini-2.5-pro", "gemini-2.5-flash")
		accGranted.runtime.Drive = DriveGranted
		accSticky := newTestReadyAccount("acc-sticky", "gemini-2.5-pro", "gemini-2.5-flash")
		accDenied := newTestReadyAccount("acc-denied", "gemini-2.5-pro", "gemini-2.5-flash")
		accDenied.runtime.Drive = DriveDenied

		pool := NewAccountPool([]*Account{accGranted, accSticky, accDenied}, 2)
		pool.SetRoutingStrategy("round-robin-sticky")

		// 先使用一次 acc-sticky，使其在轮询顺序上落后于未使用的 acc-granted
		primeLease, err := pool.AcquireFor(ctx, AccountSelection{ModelID: "gemini-2.5-pro", Method: "generateContent", AccountID: "acc-sticky"})
		if err != nil {
			t.Fatalf("AcquireFor(prime acc-sticky) failed: %v", err)
		}
		if err := primeLease.Release(); err != nil {
			t.Fatalf("Release(prime) failed: %v", err)
		}

		groupSel := AccountSelection{
			Method: "generateContent",
			Models: []AccountSelection{
				{
					ModelID:             "gemini-2.5-pro",
					PreferredAccountIDs: []string{"acc-sticky"},
					PreferIdlePage:      true,
					PreferDrive:         true,
				},
				{
					ModelID:     "gemini-2.5-flash",
					PreferDrive: true,
				},
			},
		}

		// HasPreferredIdlePage 检查 selection.Models 中的 PreferredAccountIDs 与 PreferredAccountID
		if !pool.HasPreferredIdlePage(groupSel, []string{"acc-granted", "acc-sticky"}) {
			t.Fatal("expected HasPreferredIdlePage true for MODEL_GROUPS while acc-sticky is idle")
		}
		singularGroupSel := AccountSelection{
			Method: "generateContent",
			Models: []AccountSelection{
				{ModelID: "gemini-2.5-pro", PreferredAccountID: "acc-sticky"},
			},
		}
		if !pool.HasPreferredIdlePage(singularGroupSel, []string{"acc-granted", "acc-sticky"}) {
			t.Fatal("expected HasPreferredIdlePage true for MODEL_GROUPS singular PreferredAccountID")
		}

		// 空闲时 cached sticky（Drive 未知且刚被使用）必须优先于 uncached DriveGranted
		lease1, err := pool.AcquireFor(ctx, groupSel)
		if err != nil {
			t.Fatalf("AcquireFor(groupSel) failed: %v", err)
		}
		if lease1.Account().ID != "acc-sticky" {
			t.Fatalf("expected cached sticky acc-sticky ahead of uncached DriveGranted acc-granted, got %s", lease1.Account().ID)
		}

		// 持有 lease1 使 acc-sticky 无空闲页：HasPreferredIdlePage 应为 false，PreferIdlePage=true 退回按 PreferDrive 选 acc-granted
		if pool.HasPreferredIdlePage(groupSel, []string{"acc-granted", "acc-sticky"}) {
			t.Fatal("expected HasPreferredIdlePage false for MODEL_GROUPS when acc-sticky is busy")
		}
		lease2, err := pool.AcquireFor(ctx, groupSel)
		if err != nil {
			t.Fatalf("AcquireFor(groupSel while sticky busy) failed: %v", err)
		}
		if lease2.Account().ID != "acc-granted" {
			t.Fatalf("expected DriveGranted acc-granted when sticky busy and PreferIdlePage=true, got %s", lease2.Account().ID)
		}
		if err := lease2.Release(); err != nil {
			t.Fatalf("Release(lease2) failed: %v", err)
		}

		// 大附件强粘性（PreferIdlePage=false）下即使 acc-sticky 已占用 1 槽位仍优先命中 acc-sticky
		strongGroupSel := AccountSelection{
			Method: "generateContent",
			Models: []AccountSelection{
				{
					ModelID:             "gemini-2.5-pro",
					PreferredAccountIDs: []string{"acc-sticky"},
					PreferIdlePage:      false,
					PreferDrive:         true,
				},
			},
		}
		lease3, err := pool.AcquireFor(ctx, strongGroupSel)
		if err != nil {
			t.Fatalf("AcquireFor(strongGroupSel) failed: %v", err)
		}
		if lease3.Account().ID != "acc-sticky" {
			t.Fatalf("expected strong sticky acc-sticky even when busy, got %s", lease3.Account().ID)
		}
		if err := lease3.Release(); err != nil {
			t.Fatalf("Release(lease3) failed: %v", err)
		}
		if err := lease1.Release(); err != nil {
			t.Fatalf("Release(lease1) failed: %v", err)
		}
	})
}
