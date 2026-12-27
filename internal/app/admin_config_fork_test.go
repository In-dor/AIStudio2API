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
	service.pooled = pooled
	admin := newRuntimeAdmin(ctx, pool, store, service, requests, nil, nil, config.Default())

	makeDriveOnlyContents := func(payload string) []aistudio.Content {
		return []aistudio.Content{{
			Role:  aistudio.RoleUser,
			Parts: []aistudio.Part{{InlineData: aistudio.NewBlob("application/octet-stream", []byte(payload))}},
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
	_, otherCopies, err := pooled.UploadInlineMediaToLease(ctx, otherLease, makeDriveOnlyContents("blob-other"), nil, true)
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
	if _, _, err := pooled.UploadInlineMediaToLease(ctx, lease, makeDriveOnlyContents("blob-1"), nil, true); !errors.As(err, &driveRequired) || driveRequired.DriveOnlyMIME != "application/octet-stream" {
		t.Fatalf("first UploadInlineMediaToLease err = %v, want InlineMediaDriveRequiredError(DriveOnlyMIME=application/octet-stream)", err)
	}
	callsAfterFirst := transport.rpcCalls.Load()
	if callsAfterFirst <= callsBeforeFirst {
		t.Fatalf("expected Drive RPC calls on first attempt, before=%d after=%d", callsBeforeFirst, callsAfterFirst)
	}
	if got := readPersistedDrive(account.RuntimePath); got != aistudio.DriveDenied {
		t.Fatalf("account persisted drive after unauthorized_client = %q, want %q", got, aistudio.DriveDenied)
	}

	// 2. 恢复前第二次上传命中持久化的 DriveDenied，不再请求上游 RPC
	driveRequired = nil
	if _, _, err := pooled.UploadInlineMediaToLease(ctx, lease, makeDriveOnlyContents("blob-1"), nil, true); !errors.As(err, &driveRequired) || driveRequired.DriveOnlyMIME != "application/octet-stream" {
		t.Fatalf("second UploadInlineMediaToLease err = %v, want cached InlineMediaDriveRequiredError(DriveOnlyMIME=application/octet-stream)", err)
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
	_, copies, err := pooled.UploadInlineMediaToLease(ctx, lease, makeDriveOnlyContents("blob-1"), nil, true)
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
	_, copies, err = pooled.UploadInlineMediaToLease(ctx, lease, makeDriveOnlyContents("blob-2"), nil, true)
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
	_, copies, err = pooled.UploadInlineMediaToLease(ctx, lease, makeDriveOnlyContents("blob-3"), nil, true)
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

	// 4. MODEL_GROUPS（selection.Models 非空）支持：按成员顺序检查 PreferredAccountID 与强粘性 PreferredAccountIDs，
	//    以及 hasWarmPreferred 遍历成员判断
	groupLargeSel := aistudio.AccountSelection{
		Method: "generateContent",
		Models: []aistudio.AccountSelection{
			{ModelID: "gemini-2.5-pro", Method: "generateContent"},
			largeSel,
		},
	}
	if got := preferredStandbyAccount(groupLargeSel, []string{"acc-cached"}, []string{"acc-warm"}, false, true); got != "acc-cached" {
		t.Fatalf("preferredStandbyAccount(group large cold cached) = %q, want acc-cached", got)
	}
	if got := preferredStandbyAccount(groupLargeSel, []string{"acc-cached"}, []string{"acc-warm"}, false, false); got != "" {
		t.Fatalf("preferredStandbyAccount(group no capacity) = %q, want empty", got)
	}
	if got := preferredStandbyAccount(groupLargeSel, nil, []string{"acc-warm", "acc-cached"}, false, true); got != "" {
		t.Fatalf("preferredStandbyAccount(group cached already warm) = %q, want empty", got)
	}
	if !hasWarmPreferred(pool, groupLargeSel, warmAvailable) {
		t.Fatal("hasWarmPreferred(group large, busy cached) = false, want true")
	}

	groupSmallSel := aistudio.AccountSelection{
		Method: "generateContent",
		Models: []aistudio.AccountSelection{smallSel},
	}
	if got := preferredStandbyAccount(groupSmallSel, []string{"acc-cached"}, []string{"acc-warm"}, false, true); got != "" {
		t.Fatalf("preferredStandbyAccount(group small cold cached) = %q, want empty", got)
	}
	if hasWarmPreferred(pool, groupSmallSel, warmAvailable) {
		t.Fatal("hasWarmPreferred(group small, busy cached) = true, want false")
	}

	groupAssistantSel := aistudio.AccountSelection{
		Method: "generateContent",
		Models: []aistudio.AccountSelection{
			{ModelID: "gemini-2.5-flash-build", Method: "generateContent", PreferredAccountID: "acc-cached"},
			{ModelID: "gemini-2.5-flash", Method: "generateContent", PreferredAccountIDs: []string{"acc-other"}, PreferIdlePage: false},
		},
	}
	if got := preferredStandbyAccount(groupAssistantSel, []string{"acc-cached", "acc-other"}, []string{"acc-warm"}, false, true); got != "acc-cached" {
		t.Fatalf("preferredStandbyAccount(group assistant standby) = %q, want acc-cached", got)
	}
	if got := preferredStandbyAccount(groupAssistantSel, []string{"acc-other"}, []string{"acc-cached"}, false, true); got != "" {
		t.Fatalf("preferredStandbyAccount(group assistant already warm) = %q, want empty", got)
	}
	if !hasWarmPreferred(pool, groupAssistantSel, warmAvailable) {
		t.Fatal("hasWarmPreferred(group assistant warm) = false, want true")
	}
}

// TestRoundRobinInlineMediaStickySelection 验证三种路由策略（round-robin、round-robin-sticky、fill-first）下
// 内联附件缓存粘性、15 MiB (DirectInlineMediaMaxBytes) 与视频分界、PreferDrive、RequireDrive 与 RequireInteractionDrive 行为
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
	smallOctet := []aistudio.Content{{
		Role:  aistudio.RoleUser,
		Parts: []aistudio.Part{{InlineData: aistudio.NewBlob("application/octet-stream", []byte("small-octet-payload"))}},
	}}

	// 通过真实上传绑定把测试附件登记到 accCached 缓存中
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
		{"smallOctet", smallOctet, true},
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
		wantStickyPreferIdlePage    bool
		wantFillFirstSticky         bool
		wantPreferDrive             bool
		wantRequireDrive            bool
		wantRequireInteractionDrive bool
		wantDriveRequired           bool
	}{
		{
			name:                     "small non-video (<=15MiB)",
			contents:                 smallPDF,
			wantStickyPreferIdlePage: true,
			wantFillFirstSticky:      false,
			wantPreferDrive:          false,
		},
		{
			name:                     "exact 15MiB boundary non-video",
			contents:                 boundaryPDF,
			wantStickyPreferIdlePage: true,
			wantFillFirstSticky:      false,
			wantPreferDrive:          false,
		},
		{
			name:                     "large non-video (>15MiB, <=200MiB)",
			contents:                 largeImg,
			wantStickyPreferIdlePage: false,
			wantFillFirstSticky:      true,
			wantPreferDrive:          true,
		},
		{
			name:                     "small video (<15MiB)",
			contents:                 smallVideo,
			wantStickyPreferIdlePage: false,
			wantFillFirstSticky:      true,
			wantPreferDrive:          true,
		},
		{
			name:                     "over 200MiB non-video",
			contents:                 overLimitImg,
			wantStickyPreferIdlePage: false,
			wantFillFirstSticky:      true,
			wantPreferDrive:          true,
			wantRequireDrive:         true,
			wantDriveRequired:        true,
		},
	}

	// 1. round-robin：纯上游轮询，不设置 PreferredAccountIDs，但仍保留 Drive 约束
	pool.SetRoutingStrategy("round-robin")
	for _, tc := range cases {
		t.Run("round-robin/"+tc.name, func(t *testing.T) {
			_, totalBytes := inlineMediaInput(tc.contents)
			video := hasInlineVideo(tc.contents)
			sel := aistudio.AccountSelection{ModelID: model.ID, Method: "generateContent"}
			driveRequired := service.applyInlineMediaSelection(ctx, &sel, tc.contents, model.ID, false, true, "", video, totalBytes)
			if len(sel.PreferredAccountIDs) != 0 || sel.PreferIdlePage {
				t.Fatalf("round-robin PreferredAccountIDs=%v PreferIdlePage=%v, want empty and false", sel.PreferredAccountIDs, sel.PreferIdlePage)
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
		})
	}

	// 2. round-robin-sticky：分层附件粘性（<=15 MiB 非视频弹性 PreferIdlePage=true，>15 MiB 或视频强粘性 PreferIdlePage=false）
	pool.SetRoutingStrategy("round-robin-sticky")
	for _, tc := range cases {
		t.Run("round-robin-sticky/"+tc.name, func(t *testing.T) {
			_, totalBytes := inlineMediaInput(tc.contents)
			video := hasInlineVideo(tc.contents)
			sel := aistudio.AccountSelection{ModelID: model.ID, Method: "generateContent"}
			driveRequired := service.applyInlineMediaSelection(ctx, &sel, tc.contents, model.ID, false, true, "", video, totalBytes)
			if !reflect.DeepEqual(sel.PreferredAccountIDs, []string{accCached.ID}) {
				t.Fatalf("PreferredAccountIDs = %v, want [%s]", sel.PreferredAccountIDs, accCached.ID)
			}
			if sel.PreferIdlePage != tc.wantStickyPreferIdlePage {
				t.Fatalf("PreferIdlePage = %v, want %v", sel.PreferIdlePage, tc.wantStickyPreferIdlePage)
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
			if driveRequired != nil && driveRequired.DriveOnlyMIME != "" {
				t.Fatalf("non-interaction >200MiB driveRequired.DriveOnlyMIME = %q, want empty", driveRequired.DriveOnlyMIME)
			}
		})
	}

	// 3. fill-first：仅在 RequestNeedsSyncDriveUpload 为真时设置 PreferredAccountIDs 与 PreferIdlePage=true
	pool.SetRoutingStrategy("fill-first")
	for _, tc := range cases {
		t.Run("fill-first/"+tc.name, func(t *testing.T) {
			_, totalBytes := inlineMediaInput(tc.contents)
			video := hasInlineVideo(tc.contents)
			sel := aistudio.AccountSelection{ModelID: model.ID, Method: "generateContent"}
			driveRequired := service.applyInlineMediaSelection(ctx, &sel, tc.contents, model.ID, false, true, "", video, totalBytes)
			if tc.wantFillFirstSticky {
				if !reflect.DeepEqual(sel.PreferredAccountIDs, []string{accCached.ID}) || !sel.PreferIdlePage {
					t.Fatalf("fill-first PreferredAccountIDs=%v PreferIdlePage=%v, want [%s] and true", sel.PreferredAccountIDs, sel.PreferIdlePage, accCached.ID)
				}
			} else if len(sel.PreferredAccountIDs) != 0 || sel.PreferIdlePage {
				t.Fatalf("fill-first non-sync PreferredAccountIDs=%v PreferIdlePage=%v, want empty and false", sel.PreferredAccountIDs, sel.PreferIdlePage)
			}
			if sel.PreferDrive != tc.wantPreferDrive || sel.RequireDrive != tc.wantRequireDrive || (driveRequired != nil) != tc.wantDriveRequired {
				t.Fatalf("fill-first Drive flags mismatch: sel=%+v driveRequired=%v", sel, driveRequired)
			}
		})
	}
	// fill-first + Interaction 模型小 PDF：Drive 可用时仍需同步上传（设 PreferredAccountIDs 与 PreferIdlePage=true），但无 Drive 时可内联回退（driveRequired=nil）
	_, smallPDFBytes := inlineMediaInput(smallPDF)
	fillInterPDFSel := aistudio.AccountSelection{ModelID: interactionModel.ID, Method: "generateContent"}
	if err := service.applyInlineMediaSelection(ctx, &fillInterPDFSel, smallPDF, interactionModel.ID, false, true, "", false, smallPDFBytes); err != nil {
		t.Fatalf("fill-first interaction smallPDF driveRequired = %+v, want nil", err)
	}
	if fillInterPDFSel.RequireDrive || fillInterPDFSel.RequireInteractionDrive {
		t.Fatalf("fill-first interaction smallPDF selection = %+v, want RequireDrive=false RequireInteractionDrive=false", fillInterPDFSel)
	}
	if !reflect.DeepEqual(fillInterPDFSel.PreferredAccountIDs, []string{accCached.ID}) || !fillInterPDFSel.PreferIdlePage {
		t.Fatalf("fill-first interaction smallPDF selection = %+v, want PreferredAccountIDs=[%s] PreferIdlePage=true", fillInterPDFSel, accCached.ID)
	}
	// fill-first + Interaction 模型不支持内联的类型（application/octet-stream）-> 返回 DriveOnlyMIME 并设置 RequireInteractionDrive 与粘性
	_, smallOctetBytes := inlineMediaInput(smallOctet)
	fillInterOctetSel := aistudio.AccountSelection{ModelID: interactionModel.ID, Method: "generateContent"}
	if err := service.applyInlineMediaSelection(ctx, &fillInterOctetSel, smallOctet, interactionModel.ID, false, true, "", false, smallOctetBytes); err == nil || err.DriveOnlyMIME != "application/octet-stream" {
		t.Fatalf("fill-first interaction smallOctet driveRequired = %+v, want DriveOnlyMIME=application/octet-stream", err)
	}
	if !fillInterOctetSel.RequireInteractionDrive || !reflect.DeepEqual(fillInterOctetSel.PreferredAccountIDs, []string{accCached.ID}) || !fillInterOctetSel.PreferIdlePage {
		t.Fatalf("fill-first interaction smallOctet selection = %+v, want RequireInteractionDrive=true PreferredAccountIDs=[%s] PreferIdlePage=true", fillInterOctetSel, accCached.ID)
	}

	// copyResourceID 非空时设置 CopyResourceID 且不设置粘性、不误设 RequireDrive，即使在 round-robin-sticky 模式下
	pool.SetRoutingStrategy("round-robin-sticky")
	copySel := aistudio.AccountSelection{ModelID: model.ID, Method: "generateContent"}
	if got := service.applyInlineMediaSelection(ctx, &copySel, smallPDF, model.ID, false, false, "drive-file-src", false, smallPDFBytes); got != nil {
		t.Fatalf("copyResourceID non-empty with unbound=false returned driveRequired = %v, want nil", got)
	}
	if len(copySel.PreferredAccountIDs) != 0 || copySel.CopyResourceID != "drive-file-src" || copySel.RequireDrive || copySel.RequireInteractionDrive || copySel.PreferDrive {
		t.Fatalf("copyResourceID selection = %+v, want empty PreferredAccountIDs CopyResourceID=drive-file-src RequireDrive=false RequireInteractionDrive=false PreferDrive=false", copySel)
	}

	// Interaction 模型携带小 PDF 时无 Drive 可内联回退（driveRequired=nil，不设 RequireInteractionDrive），但仍命中缓存粘性
	interPDFSel := aistudio.AccountSelection{ModelID: interactionModel.ID, Method: "generateContent"}
	if interPDFErr := service.applyInlineMediaSelection(ctx, &interPDFSel, smallPDF, interactionModel.ID, false, true, "", false, smallPDFBytes); interPDFErr != nil {
		t.Fatalf("interaction model smallPDF driveRequired = %+v, want nil", interPDFErr)
	}
	if interPDFSel.RequireDrive || interPDFSel.RequireInteractionDrive || !interPDFSel.PreferIdlePage {
		t.Fatalf("interaction model smallPDF selection = %+v, want RequireDrive=false RequireInteractionDrive=false PreferIdlePage=true", interPDFSel)
	}
	if !reflect.DeepEqual(interPDFSel.PreferredAccountIDs, []string{accCached.ID}) {
		t.Fatalf("interaction model smallPDF PreferredAccountIDs = %v, want [%s]", interPDFSel.PreferredAccountIDs, accCached.ID)
	}

	// Interaction 模型携带不支持内联的类型（application/octet-stream）时设置 RequireInteractionDrive 且返回 DriveOnlyMIME，不误设 RequireDrive
	interOctetSel := aistudio.AccountSelection{ModelID: interactionModel.ID, Method: "generateContent"}
	interDriveErr := service.applyInlineMediaSelection(ctx, &interOctetSel, smallOctet, interactionModel.ID, false, true, "", false, smallOctetBytes)
	if interDriveErr == nil || interDriveErr.DriveOnlyMIME != "application/octet-stream" {
		t.Fatalf("interaction model smallOctet driveRequired = %+v, want non-nil with DriveOnlyMIME=application/octet-stream", interDriveErr)
	}
	if interOctetSel.RequireDrive || !interOctetSel.RequireInteractionDrive || !interOctetSel.PreferIdlePage {
		t.Fatalf("interaction model smallOctet selection = %+v, want RequireDrive=false RequireInteractionDrive=true PreferIdlePage=true", interOctetSel)
	}
	if !reflect.DeepEqual(interOctetSel.PreferredAccountIDs, []string{accCached.ID}) {
		t.Fatalf("interaction model smallOctet PreferredAccountIDs = %v, want [%s]", interOctetSel.PreferredAccountIDs, accCached.ID)
	}

	// Interaction 模型仅携带内联图片时不要求 Drive
	_, smallImgBytes := inlineMediaInput(smallImg)
	interImgSel := aistudio.AccountSelection{ModelID: interactionModel.ID, Method: "generateContent"}
	if got := service.applyInlineMediaSelection(ctx, &interImgSel, smallImg, interactionModel.ID, false, true, "", false, smallImgBytes); got != nil {
		t.Fatalf("interaction model smallImg driveRequired = %v, want nil", got)
	}
	if interImgSel.RequireDrive || interImgSel.RequireInteractionDrive || interImgSel.PreferDrive {
		t.Fatalf("interaction model smallImg selection = %+v, want no Drive requirement", interImgSel)
	}

	// Build 通道不启用 Drive 内联附件粘性与 Drive 约束
	buildSel := aistudio.AccountSelection{ModelID: model.ID, Method: "generateContent", Channel: aistudio.ChannelBuild}
	_, largeBytes := inlineMediaInput(largeImg)
	if got := service.applyInlineMediaSelection(ctx, &buildSel, largeImg, model.ID, false, true, "", false, largeBytes); got != nil {
		t.Fatalf("ChannelBuild returned driveRequired = %v, want nil", got)
	}
	if len(buildSel.PreferredAccountIDs) != 0 || buildSel.PreferDrive || buildSel.RequireDrive || buildSel.RequireInteractionDrive {
		t.Fatalf("ChannelBuild selection = %+v, want empty PreferredAccountIDs and no Drive flags", buildSel)
	}
}
