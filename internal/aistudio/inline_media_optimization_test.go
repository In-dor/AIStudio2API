package aistudio

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Mag1cFall/AIStudio2API/internal/camoufoxnative"
)

// TestStickyRoutingForInlineMedia 测试内联附件提取、InlineMediaAccounts 按字节/命中数排序、分层 PreferIdlePage 调度及过期过滤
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

	keys := ExtractInlineMediaKeys(contents)
	if len(keys) != 2 {
		t.Fatalf("expected 2 unique keys, got %d", len(keys))
	}
	if keys[0].Name != "img1.png" || keys[0].MIME != "image/png" {
		t.Errorf("unexpected key[0]: %+v", keys[0])
	}
	if keys[1].Name != "img2.jpg" || keys[1].MIME != "image/jpeg" {
		t.Errorf("unexpected key[1]: %+v", keys[1])
	}

	// 测试调度池按命中字节数降序排序与分层 PreferIdlePage 路由
	now := time.Now().UTC()
	model := Model{ID: "gemini-2.5-flash", Methods: []string{"generateContent"}}
	acc1 := &Account{ID: "acc-1", Config: AccountConfig{Enabled: true}, State: AccountReady, Models: []Model{model}, runtime: accountRuntimeState{Resources: make(map[string]ResourceBinding)}}
	acc2 := &Account{ID: "acc-2", Config: AccountConfig{Enabled: true}, State: AccountReady, Models: []Model{model}, runtime: accountRuntimeState{Resources: make(map[string]ResourceBinding)}}
	acc3 := &Account{ID: "acc-3", Config: AccountConfig{Enabled: true}, State: AccountReady, Models: []Model{model}, runtime: accountRuntimeState{Resources: make(map[string]ResourceBinding)}}

	// acc2 缓存了 img1 (较短)
	acc2.runtime.Resources["drive-img-1"] = ResourceBinding{
		Kind: "inline-media", MIME: keys[0].MIME, SHA256: keys[0].SHA256, DisplayName: keys[0].Name, UsedAt: now,
	}
	// acc3 缓存了 img1 和 img2 (总字节数最高，命中数也最高)
	acc3.runtime.Resources["drive-img-1-b"] = ResourceBinding{
		Kind: "inline-media", MIME: keys[0].MIME, SHA256: keys[0].SHA256, DisplayName: keys[0].Name, UsedAt: now,
	}
	acc3.runtime.Resources["drive-img-2-b"] = ResourceBinding{
		Kind: "inline-media", MIME: keys[1].MIME, SHA256: keys[1].SHA256, DisplayName: keys[1].Name, UsedAt: now,
	}

	// 单账户并发设为 2，便于验证账号忙（active==1 无空闲页）时的分层 PreferIdlePage 行为
	pool := NewAccountPool([]*Account{acc1, acc2, acc3}, 2)
	pool.SetRoutingStrategy("round-robin")

	// 1. 验证 InlineMediaAccounts 按总命中字节降序排列及 allowed 过滤
	preferred := pool.InlineMediaAccounts(contents, nil)
	if len(preferred) != 2 || preferred[0] != "acc-3" || preferred[1] != "acc-2" {
		t.Fatalf("InlineMediaAccounts(all) = %v, want [acc-3 acc-2]", preferred)
	}
	filtered := pool.InlineMediaAccounts(contents, []string{"acc-1", "acc-2"})
	if len(filtered) != 1 || filtered[0] != "acc-2" {
		t.Fatalf("InlineMediaAccounts(allowed=[acc-1 acc-2]) = %v, want [acc-2]", filtered)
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
	acc2.runtime.Resources["drive-img-2-only"] = ResourceBinding{
		Kind: "inline-media", MIME: keys[1].MIME, SHA256: keys[1].SHA256, DisplayName: keys[1].Name, UsedAt: now,
	}
	delete(acc3.runtime.Resources, "drive-img-2-b")
	byBytes := pool.InlineMediaAccounts(contents, nil)
	if len(byBytes) != 2 || byBytes[0] != "acc-2" || byBytes[1] != "acc-3" {
		t.Fatalf("InlineMediaAccounts(by bytes) = %v, want [acc-2 acc-3]", byBytes)
	}

	// 5. 验证过期缓存不参与 InlineMediaAccounts
	acc2.runtime.Resources["drive-img-2-only"] = ResourceBinding{
		Kind: "inline-media", MIME: keys[1].MIME, SHA256: keys[1].SHA256, DisplayName: keys[1].Name, UsedAt: now.Add(-2 * time.Hour),
	}
	acc3.runtime.Resources["drive-img-1-b"] = ResourceBinding{
		Kind: "inline-media", MIME: keys[0].MIME, SHA256: keys[0].SHA256, DisplayName: keys[0].Name, UsedAt: now.Add(-2 * time.Hour),
	}
	if expiredPref := pool.InlineMediaAccounts(contents, nil); len(expiredPref) != 0 {
		t.Fatalf("expected no preferred accounts after expiry, got %v", expiredPref)
	}
}

// TestExtractInlineMediaKeysAndStickyRouting 测试内联附件提取与带内联缓存命中加权的轮询粘性调度（兼容旧名）
func TestExtractInlineMediaKeysAndStickyRouting(t *testing.T) {
	TestStickyRoutingForInlineMedia(t)
}

// TestBindingPromptHashEquivalence 验证流式 SHA-256 与原始 bindingPrompt 字符串哈希的严格等价性
func TestBindingPromptHashEquivalence(t *testing.T) {
	testCases := []struct {
		name    string
		request GenerateRequest
	}{
		{
			name: "pure text",
			request: GenerateRequest{
				Contents: []Content{
					{Parts: []Part{{Text: "Hello world"}}},
					{Parts: []Part{{Text: "Second turn"}, {Text: "with multiple parts"}}},
				},
			},
		},
		{
			name: "text and inline images",
			request: GenerateRequest{
				Contents: []Content{
					{
						Parts: []Part{
							{Text: "Describe this image:"},
							{InlineData: &Blob{MIME: "image/png", Data: []byte("\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDRtestdata123456789")}, DisplayName: "test.png"},
							{Text: "And this file:"},
							{File: &FileRef{ID: "drive-file-abc-123"}},
						},
					},
				},
			},
		},
		{
			name: "multiple large inline blobs",
			request: GenerateRequest{
				Contents: []Content{
					{
						Parts: []Part{
							{InlineData: &Blob{MIME: "image/jpeg", Data: bytes.Repeat([]byte{0x42, 0x43, 0x44, 0x45}, 10000)}},
							{InlineData: &Blob{MIME: "image/webp", Data: bytes.Repeat([]byte{0x10, 0x20, 0x30, 0x40}, 5000)}},
							{Text: "Some suffix text"},
						},
					},
				},
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			strPrompt, err := bindingPrompt(tc.request)
			if err != nil {
				t.Fatalf("bindingPrompt failed: %v", err)
			}
			expectedHash := fmt.Sprintf("%x", sha256.Sum256([]byte(strPrompt)))

			gotHash, err := bindingPromptHash(tc.request)
			if err != nil {
				t.Fatalf("bindingPromptHash failed: %v", err)
			}

			if gotHash != expectedHash {
				t.Errorf("hash mismatch:\nexpected: %s\ngot:      %s", expectedHash, gotHash)
			}
		})
	}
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

// TestClientDriveCachingAndNoAuthMemoization 测试 AccessToken、appFolder 缓存及 unauthorized_client 快速失败记忆
func TestClientDriveCachingAndNoAuthMemoization(t *testing.T) {
	ctx := context.Background()

	transport := &testRPCTransport{
		handler: func(req RPCRequest) (*RPCResponse, error) {
			switch req.Method {
			case "GenerateAccessToken":
				if req.AccountID == "no-auth-user" {
					return nil, &RPCError{
						Method:     "GenerateAccessToken",
						StatusCode: http.StatusUnauthorized,
						Code:       16,
						Message:    "OAuth error: unauthorized_client.",
					}
				}
				return &RPCResponse{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{JSONProtobufContentType}},
					Body:       io.NopCloser(strings.NewReader(`["mock-access-token-xyz"]`)),
				}, nil
			case "GetAppFolder":
				return &RPCResponse{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{JSONProtobufContentType}},
					Body:       io.NopCloser(strings.NewReader(`["app-folder-id-123"]`)),
				}, nil
			}
			return &RPCResponse{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{JSONProtobufContentType}},
				Body:       io.NopCloser(strings.NewReader(`["ok"]`)),
			}, nil
		},
	}

	client := NewClient(ClientOptions{Transport: transport})

	// 1. 测试正常用户的 AccessToken 缓存
	token1, err := client.GenerateAccessToken(ctx, "valid-user")
	if err != nil || token1 != "mock-access-token-xyz" {
		t.Fatalf("first GenerateAccessToken failed: token=%s err=%v", token1, err)
	}
	token2, err := client.GenerateAccessToken(ctx, "valid-user")
	if err != nil || token2 != "mock-access-token-xyz" {
		t.Fatalf("second GenerateAccessToken failed: token=%s err=%v", token2, err)
	}

	transport.mu.Lock()
	generateCalls := transport.callCounts["GenerateAccessToken"]
	transport.mu.Unlock()
	if generateCalls != 1 {
		t.Errorf("expected exactly 1 GenerateAccessToken call, got %d", generateCalls)
	}

	// 2. 测试 appFolder 缓存
	folder1, err := client.appFolder(ctx, "valid-user")
	if err != nil || folder1 != "app-folder-id-123" {
		t.Fatalf("first appFolder failed: folder=%s err=%v", folder1, err)
	}
	folder2, err := client.appFolder(ctx, "valid-user")
	if err != nil || folder2 != "app-folder-id-123" {
		t.Fatalf("second appFolder failed: folder=%s err=%v", folder2, err)
	}

	transport.mu.Lock()
	folderCalls := transport.callCounts["GetAppFolder"]
	transport.mu.Unlock()
	if folderCalls != 1 {
		t.Errorf("expected exactly 1 GetAppFolder call, got %d", folderCalls)
	}

	// 3. 测试 InvalidateDriveCache
	client.InvalidateDriveCache("valid-user")
	_, _ = client.GenerateAccessToken(ctx, "valid-user")
	transport.mu.Lock()
	generateCallsAfterInvalidate := transport.callCounts["GenerateAccessToken"]
	transport.mu.Unlock()
	if generateCallsAfterInvalidate != 2 {
		t.Errorf("expected 2 GenerateAccessToken calls after invalidate, got %d", generateCallsAfterInvalidate)
	}

	// 4. 测试 unauthorized_client 记忆化
	_, errNoAuth1 := client.GenerateAccessToken(ctx, "no-auth-user")
	if !driveAuthorizationMissing(errNoAuth1) {
		t.Fatalf("expected driveAuthorizationMissing, got %v", errNoAuth1)
	}
	if !client.isDriveAuthMissing("no-auth-user") {
		t.Errorf("expected isDriveAuthMissing to be true")
	}

	transport.mu.Lock()
	noAuthCalls1 := transport.callCounts["GenerateAccessToken"]
	transport.mu.Unlock()

	// 第二次调用应在 0ms 内直接返回错误，不打底层 transport
	_, errNoAuth2 := client.GenerateAccessToken(ctx, "no-auth-user")
	if !driveAuthorizationMissing(errNoAuth2) {
		t.Fatalf("expected driveAuthorizationMissing on second call, got %v", errNoAuth2)
	}
	transport.mu.Lock()
	noAuthCalls2 := transport.callCounts["GenerateAccessToken"]
	transport.mu.Unlock()
	if noAuthCalls2 != noAuthCalls1 {
		t.Errorf("expected no additional RPC call for memoized no-auth, was %d now %d", noAuthCalls1, noAuthCalls2)
	}

	// 5. 测试 driveNoAuth TTL 过期后自动重新探测
	client.driveCacheMu.Lock()
	client.driveNoAuth["no-auth-user"] = cachedDriveNoAuth{until: time.Now().Add(-time.Second)}
	client.driveCacheMu.Unlock()
	if client.isDriveAuthMissing("no-auth-user") {
		t.Errorf("expected isDriveAuthMissing to be false after TTL expiry")
	}
}

// TestCanDirectInlineMediaThreshold 测试直接内联通道的判定逻辑
func TestCanDirectInlineMediaThreshold(t *testing.T) {
	// 空任务
	if canDirectInlineMedia(nil) {
		t.Errorf("expected false for nil jobs")
	}

	// 小图片 (1 MiB)
	smallJob := []uploadJob{
		{blob: &Blob{MIME: "image/png", Data: make([]byte, 1<<20)}},
	}
	if !canDirectInlineMedia(smallJob) {
		t.Errorf("expected true for 1 MiB image")
	}

	// 14 MiB 图片
	nearLimitJobs := []uploadJob{
		{blob: &Blob{MIME: "image/jpeg", Data: make([]byte, 14<<20)}},
	}
	if !canDirectInlineMedia(nearLimitJobs) {
		t.Errorf("expected true for 14 MiB image")
	}

	// 16 MiB 图片 (超过 15 MiB 阈值)
	overLimitJobs := []uploadJob{
		{blob: &Blob{MIME: "image/jpeg", Data: make([]byte, 16<<20)}},
	}
	if canDirectInlineMedia(overLimitJobs) {
		t.Errorf("expected false for 16 MiB image")
	}

	// 视频即便很小也不走直接内联 (需要 Drive 播放/时序处理)
	videoJob := []uploadJob{
		{blob: &Blob{MIME: "video/mp4", Data: make([]byte, 100<<10)}},
	}
	if canDirectInlineMedia(videoJob) {
		t.Errorf("expected false for video MIME")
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
		{-512, "-512B"},
		{-1024, "-1KB"},
		{-1536, "-1.50KB"},
		{-12950448, "-12.35MB"},
		{-15 * 1024 * 1024, "-15MB"},
		{-1024 * 1024 * 1024, "-1GB"},
		{math.MinInt64, "-8388608TB"},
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

// TestUploadInlineMediaKeepImages 验证 keepImages=true 时图片保持内联、非图片同步上传 Drive，keepImages=false 时小附件走快速直传内联
func TestUploadInlineMediaKeepImages(t *testing.T) {
	ctx := context.Background()
	base := &testRPCTransport{
		handler: func(req RPCRequest) (*RPCResponse, error) {
			switch req.Method {
			case "GenerateAccessToken":
				return &RPCResponse{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{JSONProtobufContentType}},
					Body:       io.NopCloser(strings.NewReader(`["mock-token"]`)),
				}, nil
			case "GetAppFolder":
				return &RPCResponse{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{JSONProtobufContentType}},
					Body:       io.NopCloser(strings.NewReader(`["mock-folder"]`)),
				}, nil
			}
			return &RPCResponse{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{JSONProtobufContentType}},
				Body:       io.NopCloser(strings.NewReader(`["ok"]`)),
			}, nil
		},
	}
	transport := &testDriveRPCTransport{testRPCTransport: base}
	model := Model{ID: "gemini-omni-flash", Methods: []string{"generateContent"}}
	acc := &Account{
		ID:      "acc-omni",
		Config:  AccountConfig{Enabled: true},
		State:   AccountReady,
		Models:  []Model{model},
		runtime: accountRuntimeState{Resources: make(map[string]ResourceBinding)},
	}
	pool := NewAccountPool([]*Account{acc}, 2)
	client := NewClient(ClientOptions{Transport: transport})
	service := NewPooledService(pool, client)

	lease, err := pool.AcquireFor(ctx, AccountSelection{AccountID: "acc-omni", anyState: true})
	if err != nil {
		t.Fatalf("AcquireFor failed: %v", err)
	}
	defer func() { _ = lease.Release() }()

	contents := []Content{
		{
			Role: RoleUser,
			Parts: []Part{
				{InlineData: &Blob{MIME: "image/png", Data: []byte("png-image-bytes")}, DisplayName: "frame.png"},
				{InlineData: &Blob{MIME: "application/pdf", Data: []byte("%PDF-1.4 mock")}, DisplayName: "doc.pdf"},
			},
		},
	}

	rewritten, copies, err := service.UploadInlineMediaToLease(ctx, lease, contents, nil, true)
	if err != nil {
		t.Fatalf("UploadInlineMediaToLease(keepImages=true) failed: %v", err)
	}
	defer func() { _ = copies.Cleanup() }()

	// 图片应保留为 InlineData，不上传 Drive
	if rewritten[0].Parts[0].InlineData == nil || rewritten[0].Parts[0].File != nil {
		t.Fatalf("expected image part to stay inline when keepImages=true, got %+v", rewritten[0].Parts[0])
	}
	// PDF 在 InteractionStream 中不支持内联，必须同步上传 Drive 并改写为 File 引用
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

// TestUploadInlineMediaWithPageUploaderAndGetAppFolderNoAuth 验证 Case 3 融合 pageUploader（安全断言 DriveFileReader 不 panic）及 GetAppFolder unauthorized_client 缓存与回退
func TestUploadInlineMediaWithPageUploaderAndGetAppFolderNoAuth(t *testing.T) {
	ctx := context.Background()

	t.Run("pageUploader with non-DriveFileReader transport", func(t *testing.T) {
		base := &testRPCTransport{
			handler: func(req RPCRequest) (*RPCResponse, error) {
				if req.Method == "GetAppFolder" {
					return &RPCResponse{
						StatusCode: http.StatusOK,
						Header:     http.Header{"Content-Type": []string{JSONProtobufContentType}},
						Body:       io.NopCloser(strings.NewReader(`["mock-folder"]`)),
					}, nil
				}
				return &RPCResponse{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{JSONProtobufContentType}},
					Body:       io.NopCloser(strings.NewReader(`["ok"]`)),
				}, nil
			},
		}
		transport := &testDriveRPCTransport{testRPCTransport: base}
		acc := &Account{
			ID:      "acc-uploader",
			Config:  AccountConfig{Enabled: true},
			State:   AccountReady,
			Models:  []Model{{ID: "gemini-2.5-flash", Methods: []string{"generateContent"}}},
			runtime: accountRuntimeState{Resources: make(map[string]ResourceBinding)},
		}
		pool := NewAccountPool([]*Account{acc}, 2)
		client := NewClient(ClientOptions{Transport: transport})
		service := NewPooledService(pool, client)

		mockRuntime := &mockPageUploaderRuntime{token: "page-cached-token"}
		pageWorkers.Store("acc-uploader", &NativeWorker{accountID: "acc-uploader", runtime: mockRuntime})
		t.Cleanup(func() { pageWorkers.Delete("acc-uploader") })

		lease, err := pool.AcquireFor(ctx, AccountSelection{AccountID: "acc-uploader", anyState: true})
		if err != nil {
			t.Fatalf("AcquireFor failed: %v", err)
		}
		defer func() { _ = lease.Release() }()

		contents := []Content{
			{
				Role: RoleUser,
				Parts: []Part{
					{InlineData: &Blob{MIME: "video/mp4", Data: []byte("mock-video-bytes")}, DisplayName: "clip.mp4"},
				},
			},
		}
		rewritten, copies, err := service.UploadInlineMediaToLease(ctx, lease, contents, nil, false)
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
		genTokenCalls := base.callCounts["GenerateAccessToken"]
		countCalls := base.callCounts["CountTokens"]
		base.mu.Unlock()
		if genTokenCalls != 0 {
			t.Errorf("expected GenerateAccessToken skipped when page token available, got %d", genTokenCalls)
		}
		if countCalls != 1 {
			t.Errorf("expected companion CountTokens called once, got %d", countCalls)
		}
	})

	t.Run("GetAppFolder unauthorized_client caches driveNoAuth and falls back inline", func(t *testing.T) {
		base := &testRPCTransport{
			handler: func(req RPCRequest) (*RPCResponse, error) {
				if req.Method == "GetAppFolder" {
					return nil, &RPCError{
						Method:     "GetAppFolder",
						StatusCode: http.StatusUnauthorized,
						Code:       16,
						Message:    "OAuth error: unauthorized_client.",
					}
				}
				return &RPCResponse{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{JSONProtobufContentType}},
					Body:       io.NopCloser(strings.NewReader(`["ok"]`)),
				}, nil
			},
		}
		transport := &testDriveRPCTransport{testRPCTransport: base}
		acc := &Account{
			ID:      "acc-folder-noauth",
			Config:  AccountConfig{Enabled: true},
			State:   AccountReady,
			Models:  []Model{{ID: "gemini-2.5-flash", Methods: []string{"generateContent"}}},
			runtime: accountRuntimeState{Resources: make(map[string]ResourceBinding)},
		}
		pool := NewAccountPool([]*Account{acc}, 2)
		client := NewClient(ClientOptions{Transport: transport})
		service := NewPooledService(pool, client)

		mockRuntime := &mockPageUploaderRuntime{token: "page-cached-token"}
		pageWorkers.Store("acc-folder-noauth", &NativeWorker{accountID: "acc-folder-noauth", runtime: mockRuntime})
		t.Cleanup(func() { pageWorkers.Delete("acc-folder-noauth") })

		lease, err := pool.AcquireFor(ctx, AccountSelection{AccountID: "acc-folder-noauth", anyState: true})
		if err != nil {
			t.Fatalf("AcquireFor failed: %v", err)
		}
		defer func() { _ = lease.Release() }()

		contents := []Content{
			{
				Role: RoleUser,
				Parts: []Part{
					{InlineData: &Blob{MIME: "video/mp4", Data: []byte("mock-video-bytes")}, DisplayName: "clip.mp4"},
				},
			},
		}
		rewritten, copies, err := service.UploadInlineMediaToLease(ctx, lease, contents, nil, false)
		if err != nil {
			t.Fatalf("expected inline fallback on GetAppFolder unauthorized_client, got err: %v", err)
		}
		defer func() { _ = copies.Cleanup() }()

		if !client.isDriveAuthMissing("acc-folder-noauth") {
			t.Errorf("expected isDriveAuthMissing to be true after GetAppFolder unauthorized_client")
		}
		if rewritten[0].Parts[0].InlineData == nil || rewritten[0].Parts[0].File != nil {
			t.Errorf("expected part to remain inline on fallback, got %+v", rewritten[0].Parts[0])
		}
	})

	t.Run("driveDenied triggers inlined without GenerateAccessToken or GetAppFolder", func(t *testing.T) {
		base := &testRPCTransport{
			handler: func(req RPCRequest) (*RPCResponse, error) {
				return &RPCResponse{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{JSONProtobufContentType}},
					Body:       io.NopCloser(strings.NewReader(`["ok"]`)),
				}, nil
			},
		}
		transport := &testDriveRPCTransport{testRPCTransport: base}
		acc := &Account{
			ID:      "acc-drive-denied",
			Config:  AccountConfig{Enabled: true},
			State:   AccountReady,
			Models:  []Model{{ID: "gemini-2.5-flash", Methods: []string{"generateContent"}}},
			runtime: accountRuntimeState{Resources: make(map[string]ResourceBinding)},
		}
		pool := NewAccountPool([]*Account{acc}, 2)
		client := NewClient(ClientOptions{Transport: transport})
		service := NewPooledService(pool, client)

		mockRuntime := &mockPageUploaderRuntime{denied: true}
		pageWorkers.Store("acc-drive-denied", &NativeWorker{accountID: "acc-drive-denied", runtime: mockRuntime})
		t.Cleanup(func() { pageWorkers.Delete("acc-drive-denied") })

		lease, err := pool.AcquireFor(ctx, AccountSelection{AccountID: "acc-drive-denied", anyState: true})
		if err != nil {
			t.Fatalf("AcquireFor failed: %v", err)
		}
		defer func() { _ = lease.Release() }()

		contents := []Content{
			{
				Role: RoleUser,
				Parts: []Part{
					{InlineData: &Blob{MIME: "video/mp4", Data: []byte("mock-video-bytes")}, DisplayName: "clip.mp4"},
				},
			},
		}
		rewritten, copies, err := service.UploadInlineMediaToLease(ctx, lease, contents, nil, false)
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
		if genTokenCalls != 0 {
			t.Errorf("expected GenerateAccessToken not called when driveDenied, got %d", genTokenCalls)
		}
		if folderCalls != 0 {
			t.Errorf("expected GetAppFolder not called when driveDenied, got %d", folderCalls)
		}
		if countCalls != 1 {
			t.Errorf("expected CountTokens called once by inlined, got %d", countCalls)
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
	base := &testRPCTransport{
		handler: func(req RPCRequest) (*RPCResponse, error) {
			prewarmRPC <- req.Method
			switch req.Method {
			case "GenerateAccessToken":
				return &RPCResponse{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{JSONProtobufContentType}},
					Body:       io.NopCloser(strings.NewReader(`["mock-token"]`)),
				}, nil
			case "GetAppFolder":
				return &RPCResponse{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{JSONProtobufContentType}},
					Body:       io.NopCloser(strings.NewReader(`["mock-folder"]`)),
				}, nil
			}
			return &RPCResponse{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{JSONProtobufContentType}},
				Body:       io.NopCloser(strings.NewReader(`["ok"]`)),
			}, nil
		},
	}
	transport := &testDriveRPCTransport{testRPCTransport: base}
	acc := &Account{
		ID:      "acc-cancel-after-before",
		Config:  AccountConfig{Enabled: true},
		State:   AccountReady,
		Models:  []Model{{ID: "gemini-2.5-flash", Methods: []string{"generateContent"}}},
		runtime: accountRuntimeState{Resources: make(map[string]ResourceBinding)},
	}
	pool := NewAccountPool([]*Account{acc}, 2)
	client := NewClient(ClientOptions{Transport: transport})
	service := NewPooledService(pool, client)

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
	contents := []Content{
		{
			Role: RoleUser,
			Parts: []Part{
				{InlineData: &Blob{MIME: "image/png", Data: []byte("small-png-bytes")}, DisplayName: "small.png"},
			},
		},
	}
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

// TestProofDigestWithPromptHashAndProofAt 验证 ProtectedRequest 在 PromptHash + ProofAt 零拷贝方案下的摘要优先级与 proof 写入位置
func TestProofDigestWithPromptHashAndProofAt(t *testing.T) {
	body, proofAt, err := marshalWAAArray([]any{"models/gemini-2.5-flash", "payload", nil, "tail"}, 3)
	if err != nil {
		t.Fatalf("marshalWAAArray failed: %v", err)
	}
	hash, err := bindingPromptHash(GenerateRequest{
		Contents: []Content{{Role: RoleUser, Parts: []Part{{Text: "hello waa"}}}},
	})
	if err != nil {
		t.Fatalf("bindingPromptHash failed: %v", err)
	}

	// 1. PromptHash 生效且不依赖 Prompt 原文
	req := ProtectedRequest{Body: body, ProofAt: proofAt, PromptHash: hash}
	if got := proofDigest(req); got != hash {
		t.Fatalf("proofDigest(PromptHash) = %q, want %q", got, hash)
	}

	// 2. Digest 优先级高于 PromptHash 与 Prompt
	reqWithDigest := ProtectedRequest{Body: body, ProofAt: proofAt, Digest: "explicit-digest", PromptHash: hash, Prompt: "ignored"}
	if got := proofDigest(reqWithDigest); got != "explicit-digest" {
		t.Fatalf("proofDigest(Digest) = %q, want %q", got, "explicit-digest")
	}

	// 3. 无 Digest 与 PromptHash 时回退到 Prompt 的 SHA-256
	promptReq := ProtectedRequest{Body: body, ProofAt: proofAt, Prompt: "hello waa"}
	wantPromptDigest := fmt.Sprintf("%x", sha256.Sum256([]byte("hello waa")))
	if got := proofDigest(promptReq); got != wantPromptDigest {
		t.Fatalf("proofDigest(Prompt) = %q, want %q", got, wantPromptDigest)
	}
	if wantPromptDigest != hash {
		t.Fatalf("PromptHash %q != sha256(Prompt) %q", hash, wantPromptDigest)
	}

	// 4. PreparedProtectedRequest.Payload() 在 ProofAt 处正确写入 proof
	prepared := PreparedProtectedRequest{Body: body, ProofAt: proofAt, Proof: "test-proof-value"}
	gotPayload := string(prepared.Payload())
	wantPayload := `["models/gemini-2.5-flash","payload","test-proof-value","tail"]`
	if gotPayload != wantPayload {
		t.Fatalf("Payload() = %s, want %s", gotPayload, wantPayload)
	}
}

// TestInlineMediaHitAndAccountFilterStatesAndExpiry 验证 InlineMediaAccounts 跳过停用/受限/需重登账户及过期绑定
func TestInlineMediaHitAndAccountFilterStatesAndExpiry(t *testing.T) {
	now := time.Now().UTC()
	blob1 := NewBlob("image/png", []byte("filter-state-image-1"))
	blob2 := NewBlob("image/png", []byte("filter-state-image-2"))
	contents := []Content{
		{
			Role: RoleUser,
			Parts: []Part{
				{InlineData: blob1, DisplayName: "img1.png"},
				{InlineData: blob2, DisplayName: "img2.png"},
			},
		},
	}
	keys := ExtractInlineMediaKeys(contents)
	if len(keys) != 2 {
		t.Fatalf("expected 2 keys, got %d", len(keys))
	}

	makeBinding := func(key InlineMediaKey, usedAt time.Time) ResourceBinding {
		return ResourceBinding{
			Kind:        "inline-media",
			Name:        key.Name,
			MIME:        key.MIME,
			SHA256:      key.SHA256,
			DisplayName: key.Name,
			CreatedAt:   usedAt,
			UsedAt:      usedAt,
		}
	}

	fresh := now.Add(-10 * time.Minute)
	expired := now.Add(-inlineMediaIdle)

	disabledAcc := &Account{
		ID:     "acc-disabled",
		Config: AccountConfig{Enabled: false},
		State:  AccountReady,
		runtime: accountRuntimeState{Resources: map[string]ResourceBinding{
			"file-d1": makeBinding(keys[0], fresh),
			"file-d2": makeBinding(keys[1], fresh),
		}},
	}
	restrictedAcc := &Account{
		ID:     "acc-restricted",
		Config: AccountConfig{Enabled: true},
		State:  AccountRestricted,
		runtime: accountRuntimeState{Resources: map[string]ResourceBinding{
			"file-r1": makeBinding(keys[0], fresh),
			"file-r2": makeBinding(keys[1], fresh),
		}},
	}
	authRequiredAcc := &Account{
		ID:     "acc-auth-required",
		Config: AccountConfig{Enabled: true},
		State:  AccountAuthRequired,
		runtime: accountRuntimeState{Resources: map[string]ResourceBinding{
			"file-a1": makeBinding(keys[0], fresh),
			"file-a2": makeBinding(keys[1], fresh),
		}},
	}
	expiredAcc := &Account{
		ID:     "acc-expired",
		Config: AccountConfig{Enabled: true},
		State:  AccountReady,
		runtime: accountRuntimeState{Resources: map[string]ResourceBinding{
			"file-e1": makeBinding(keys[0], expired),
			"file-e2": makeBinding(keys[1], expired),
		}},
	}
	readyFreshAcc := &Account{
		ID:     "acc-ready-fresh",
		Config: AccountConfig{Enabled: true},
		State:  AccountReady,
		runtime: accountRuntimeState{Resources: map[string]ResourceBinding{
			"file-ok1": makeBinding(keys[0], fresh),
		}},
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
}

// TestAppFolderDriveNoAuthNegativeCache 验证 Client.appFolder 与 fetchDriveTokenFor/fetchAppFolderFor 命中 driveNoAuth 负缓存短路，按 (account, authGen) 隔离，过期后重新请求并清除负缓存
func TestAppFolderDriveNoAuthNegativeCache(t *testing.T) {
	ctx := context.Background()
	var calls int
	deny := true

	transport := &testRPCTransport{
		handler: func(req RPCRequest) (*RPCResponse, error) {
			calls++
			if deny {
				return nil, &RPCError{
					Method:     req.Method,
					StatusCode: http.StatusUnauthorized,
					Code:       16,
					Message:    "OAuth error: unauthorized_client.",
				}
			}
			if req.Method == "GenerateAccessToken" {
				return &RPCResponse{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{JSONProtobufContentType}},
					Body:       io.NopCloser(strings.NewReader(`["token-123"]`)),
				}, nil
			}
			return &RPCResponse{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{JSONProtobufContentType}},
				Body:       io.NopCloser(strings.NewReader(`["folder-123"]`)),
			}, nil
		},
	}
	client := NewClient(ClientOptions{Transport: transport})
	const accID = "acc-drive-noauth"

	// 1. 首次 GetAppFolder 返回 unauthorized_client 后写入 driveNoAuth 负缓存
	if _, err := client.appFolder(ctx, accID); !driveAuthorizationMissing(err) {
		t.Fatalf("first appFolder err = %v, want driveAuthorizationMissing", err)
	}
	if calls != 1 {
		t.Fatalf("RPC calls after first appFolder = %d, want 1", calls)
	}

	// 2. 第二次调用命中 driveNoAuth 负缓存短路，不再发 RPC
	if _, err := client.appFolder(ctx, accID); !driveAuthorizationMissing(err) {
		t.Fatalf("cached appFolder err = %v, want driveAuthorizationMissing", err)
	} else {
		var rpcErr *RPCError
		if !errors.As(err, &rpcErr) || rpcErr.Method != "GetAppFolder" || rpcErr.StatusCode != http.StatusUnauthorized || rpcErr.Code != 16 {
			t.Fatalf("cached appFolder rpcErr = %+v, want GetAppFolder 401 code 16", rpcErr)
		}
	}
	if calls != 1 {
		t.Fatalf("RPC calls after negative-cached appFolder = %d, want 1", calls)
	}

	// 3. GenerateAccessToken 写入的 driveNoAuth 也能让 appFolder 直接短路
	const accID2 = "acc-drive-noauth-from-token"
	if _, err := client.GenerateAccessToken(ctx, accID2); !driveAuthorizationMissing(err) {
		t.Fatalf("GenerateAccessToken err = %v, want driveAuthorizationMissing", err)
	}
	callsAfterToken := calls
	if _, err := client.appFolder(ctx, accID2); !driveAuthorizationMissing(err) {
		t.Fatalf("appFolder after token noAuth err = %v, want driveAuthorizationMissing", err)
	}
	if calls != callsAfterToken {
		t.Fatalf("appFolder should short-circuit on token driveNoAuth, calls = %d, want %d", calls, callsAfterToken)
	}

	// 4. 验证 fetchDriveTokenFor / fetchAppFolderFor 按 (account, authGen) 隔离并命中负缓存
	accScoped := &Account{ID: "acc-scoped-noauth"}
	callsBeforeScoped := calls
	if _, err := client.fetchDriveTokenFor(ctx, accScoped.ID, accScoped, 1); !driveAuthorizationMissing(err) {
		t.Fatalf("fetchDriveTokenFor(gen=1) err = %v, want driveAuthorizationMissing", err)
	}
	if calls != callsBeforeScoped+1 {
		t.Fatalf("RPC calls after fetchDriveTokenFor(gen=1) = %d, want %d", calls, callsBeforeScoped+1)
	}
	// 同代次再次调用 fetchDriveTokenFor 与 fetchAppFolderFor 均命中负缓存不发 RPC
	if _, err := client.fetchDriveTokenFor(ctx, accScoped.ID, accScoped, 1); !driveAuthorizationMissing(err) {
		t.Fatalf("cached fetchDriveTokenFor(gen=1) err = %v, want driveAuthorizationMissing", err)
	}
	if _, err := client.fetchAppFolderFor(ctx, accScoped.ID, accScoped, 1, nil); !driveAuthorizationMissing(err) {
		t.Fatalf("cached fetchAppFolderFor(gen=1) err = %v, want driveAuthorizationMissing", err)
	}
	if calls != callsBeforeScoped+1 {
		t.Fatalf("scoped negative cache missed, calls = %d, want %d", calls, callsBeforeScoped+1)
	}
	// 新认证代次 authGen=2 绕过旧负缓存重新探测并成功清除负缓存
	deny = false
	tok, err := client.fetchDriveTokenFor(ctx, accScoped.ID, accScoped, 2)
	if err != nil || tok != "token-123" {
		t.Fatalf("fetchDriveTokenFor(gen=2) = (%q, %v), want (token-123, nil)", tok, err)
	}
	if client.isDriveAuthMissingFor(accScoped.ID, accScoped, 2) {
		t.Fatal("expected driveNoAuth cleared after gen=2 success")
	}

	// 5. 负缓存过期后重新请求成功，写入 appFolders 并删除 driveNoAuth
	client.driveCacheMu.Lock()
	client.driveNoAuth[accID] = cachedDriveNoAuth{until: time.Now().Add(-time.Second)}
	client.driveCacheMu.Unlock()

	folder, err := client.appFolder(ctx, accID)
	if err != nil {
		t.Fatalf("appFolder after negative cache expiry failed: %v", err)
	}
	if folder != "folder-123" {
		t.Fatalf("folder = %q, want %q", folder, "folder-123")
	}
	if client.isDriveAuthMissing(accID) {
		t.Fatal("expected driveNoAuth cleared after successful appFolder")
	}
	callsAfterSuccess := calls
	// 6. 再次调用命中 appFolders 正缓存，不发 RPC
	folder, err = client.appFolder(ctx, accID)
	if err != nil || folder != "folder-123" || calls != callsAfterSuccess {
		t.Fatalf("cached positive appFolder: folder=%q err=%v calls=%d want %d", folder, err, calls, callsAfterSuccess)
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
	base := &testRPCTransport{
		handler: func(req RPCRequest) (*RPCResponse, error) {
			switch req.Method {
			case "GenerateAccessToken":
				return &RPCResponse{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{JSONProtobufContentType}},
					Body:       io.NopCloser(strings.NewReader(`["prewarm-token"]`)),
				}, nil
			case "GetAppFolder":
				return &RPCResponse{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{JSONProtobufContentType}},
					Body:       io.NopCloser(strings.NewReader(`["prewarm-folder"]`)),
				}, nil
			}
			return &RPCResponse{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{JSONProtobufContentType}},
				Body:       io.NopCloser(strings.NewReader(`["ok"]`)),
			}, nil
		},
	}
	transport := &blockingDriveRPCTransport{
		testRPCTransport: base,
		uploadStarted:    make(chan struct{}, 2),
		releaseUpload:    make(chan struct{}),
	}
	acc := &Account{
		ID:      "acc-prewarm-dedup",
		Config:  AccountConfig{Enabled: true},
		State:   AccountReady,
		Models:  []Model{{ID: "gemini-2.5-flash", Methods: []string{"generateContent"}}},
		runtime: accountRuntimeState{Resources: make(map[string]ResourceBinding)},
	}
	pool := NewAccountPool([]*Account{acc}, 2)
	client := NewClient(ClientOptions{Transport: transport})
	service := NewPooledService(pool, client)

	pdfContents := []Content{
		{
			Role: RoleUser,
			Parts: []Part{
				{InlineData: NewBlob("application/pdf", []byte("%PDF-1.4 shared-prewarm-payload")), DisplayName: "shared.pdf"},
			},
		},
	}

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

// TestPrewarmInlineMediaAsyncStandaloneBindAndConcurrentCase3Idempotent 验证：
// 1. 独立 prewarmInlineMediaAsync（Case 2 后台预热，无并发 Case 3）上传完成后通过 bindInlineMediaBatchAccount 落盘写入 account.runtime.Resources，且跳过 CheckImage；
// 2. 并发 Case 2 后台预热与 Case 3 同步上传命中同一 doInlineUpload 时，双侧批量绑定幂等不产生孤儿删除；
// 3. Case 3 同步上传图片保留并行 CheckImage。
func TestPrewarmInlineMediaAsyncStandaloneBindAndConcurrentCase3Idempotent(t *testing.T) {
	ctx := context.Background()
	var checkImageCalls atomic.Int32
	base := &testRPCTransport{
		handler: func(req RPCRequest) (*RPCResponse, error) {
			switch req.Method {
			case "GenerateAccessToken":
				return &RPCResponse{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{JSONProtobufContentType}},
					Body:       io.NopCloser(strings.NewReader(`["standalone-token"]`)),
				}, nil
			case "GetAppFolder":
				return &RPCResponse{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{JSONProtobufContentType}},
					Body:       io.NopCloser(strings.NewReader(`["standalone-folder"]`)),
				}, nil
			case "CheckImage":
				checkImageCalls.Add(1)
				return &RPCResponse{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{JSONProtobufContentType}},
					Body:       io.NopCloser(strings.NewReader(`[]`)),
				}, nil
			}
			return &RPCResponse{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{JSONProtobufContentType}},
				Body:       io.NopCloser(strings.NewReader(`["ok"]`)),
			}, nil
		},
	}

	dir := t.TempDir()
	runtimePath := filepath.Join(dir, runtimeStateName)
	acc := &Account{
		ID:          "acc-prewarm-standalone",
		Directory:   dir,
		RuntimePath: runtimePath,
		Config:      AccountConfig{Enabled: true},
		State:       AccountReady,
		Models:      []Model{{ID: "gemini-2.5-flash", Methods: []string{"generateContent"}}},
		runtime:     accountRuntimeState{Resources: make(map[string]ResourceBinding)},
	}
	pool := NewAccountPool([]*Account{acc}, 2)
	transport := &blockingDriveRPCTransport{testRPCTransport: base}
	client := NewClient(ClientOptions{Transport: transport})
	service := NewPooledService(pool, client)

	// 1. 独立 prewarmInlineMediaAsync（图片 <= 15MiB，无租约后台预热）：落盘绑定且不发 CheckImage
	imgBlob := NewBlob("image/png", []byte("png-standalone-prewarm-data"))
	imgContents := []Content{{
		Role:  RoleUser,
		Parts: []Part{{InlineData: imgBlob, DisplayName: "standalone.png"}},
	}}
	imgKey := inlineMediaKeyOf(imgContents[0].Parts[0])
	service.prewarmInlineMediaAsync(ctx, acc, acc.authGeneration, []uploadJob{{
		key:  imgKey,
		name: "standalone.png",
		blob: imgBlob,
	}}, "")

	if got := checkImageCalls.Load(); got != 0 {
		t.Fatalf("Case 2 standalone prewarm should skip CheckImage, got %d calls", got)
	}
	diskState, err := readRuntime(runtimePath)
	if err != nil {
		t.Fatalf("readRuntime after standalone prewarm: %v", err)
	}
	binding, ok := diskState.Resources["prewarm-file-1"]
	if !ok || binding.Kind != "inline-media" || binding.SHA256 != imgKey.SHA256 || binding.DisplayName != "standalone.png" {
		t.Fatalf("expected persisted inline-media binding prewarm-file-1, got %+v", diskState.Resources)
	}

	// 后续请求应命中 Case 1 缓存，零新增上传
	lease, err := pool.AcquireFor(ctx, AccountSelection{AccountID: acc.ID, anyState: true})
	if err != nil {
		t.Fatalf("AcquireFor failed: %v", err)
	}
	defer func() { _ = lease.Release() }()
	rewritten, copies, err := service.UploadInlineMediaToLease(ctx, lease, imgContents, nil, false)
	if err != nil {
		t.Fatalf("Case 1 UploadInlineMediaToLease failed: %v", err)
	}
	defer func() { _ = copies.Cleanup() }()
	if rewritten[0].Parts[0].File == nil || rewritten[0].Parts[0].File.ID != "prewarm-file-1" {
		t.Fatalf("expected Case 1 cache reuse of prewarm-file-1, got %+v", rewritten[0].Parts[0])
	}
	transport.mu.Lock()
	if transport.uploadCalls != 1 {
		transport.mu.Unlock()
		t.Fatalf("expected 1 UploadDrive after Case 1 reuse, got %d", transport.uploadCalls)
	}
	transport.mu.Unlock()

	// 2. 并发 prewarmInlineMediaAsync + Case 3 同步上传同一附件：共享 flight，双侧批量绑定幂等且不删孤儿
	releaseShared := make(chan struct{})
	startedShared := make(chan struct{}, 2)
	transport.mu.Lock()
	transport.uploadStarted = startedShared
	transport.releaseUpload = releaseShared
	transport.mu.Unlock()

	pdfBlob := NewBlob("application/pdf", []byte("%PDF-1.4 concurrent-idempotent-bind"))
	pdfContents := []Content{{
		Role:  RoleUser,
		Parts: []Part{{InlineData: pdfBlob, DisplayName: "concurrent.pdf"}},
	}}
	pdfKey := inlineMediaKeyOf(pdfContents[0].Parts[0])

	prewarmDone := make(chan struct{})
	go func() {
		defer close(prewarmDone)
		service.prewarmInlineMediaAsync(ctx, acc, acc.authGeneration, []uploadJob{{
			key:  pdfKey,
			name: "concurrent.pdf",
			blob: pdfBlob,
		}}, "")
	}()
	select {
	case <-startedShared:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for concurrent prewarm UploadDrive")
	}

	type syncRes struct {
		contents []Content
		copies   *TemporaryFileCopies
		err      error
	}
	case3Done := make(chan syncRes, 1)
	go func() {
		c, cp, uerr := service.UploadInlineMediaToLease(ctx, lease, pdfContents, nil, true)
		case3Done <- syncRes{contents: c, copies: cp, err: uerr}
	}()

	time.Sleep(30 * time.Millisecond)
	close(releaseShared)

	<-prewarmDone
	res3 := <-case3Done
	if res3.err != nil {
		t.Fatalf("concurrent Case 3 UploadInlineMediaToLease failed: %v", res3.err)
	}
	defer func() { _ = res3.copies.Cleanup() }()
	if res3.contents[0].Parts[0].File == nil || res3.contents[0].Parts[0].File.ID != "prewarm-file-2" {
		t.Fatalf("concurrent Case 3 expected prewarm-file-2, got %+v", res3.contents[0].Parts[0])
	}

	transport.mu.Lock()
	concurrentUploads := transport.uploadCalls
	deletedCount := len(transport.deletedIDs)
	transport.uploadStarted = nil
	transport.releaseUpload = nil
	transport.mu.Unlock()
	if concurrentUploads != 2 {
		t.Fatalf("expected exactly 2 total UploadDrive calls after concurrent dedup, got %d", concurrentUploads)
	}
	if deletedCount != 0 {
		t.Fatalf("expected 0 orphan deletes on idempotent concurrent bind, got %d", deletedCount)
	}
	diskState2, err := readRuntime(runtimePath)
	if err != nil {
		t.Fatalf("readRuntime after concurrent bind: %v", err)
	}
	if got, ok := diskState2.Resources["prewarm-file-2"]; !ok || got.Kind != "inline-media" || got.SHA256 != pdfKey.SHA256 {
		t.Fatalf("expected persisted prewarm-file-2 binding, got %+v", diskState2.Resources)
	}

	// 3. Case 3 同步上传图片（checkImage=true）必须保留 CheckImage 调用
	case3ImgBlob := NewBlob("image/png", []byte("png-case3-check-image"))
	case3Key := inlineMediaKeyOf(Part{InlineData: case3ImgBlob, DisplayName: "case3.png"})
	state := &driveUploadState{token: "standalone-token", folder: "standalone-folder", tokenFromCache: true, folderFromCache: true}
	uploadedImg, err := service.uploadInlineJob(ctx, transport, acc.ID, acc, acc.authGeneration, state, uploadJob{
		key:  case3Key,
		name: "case3.png",
		blob: case3ImgBlob,
	}, true)
	if err != nil || uploadedImg.ID == "" {
		t.Fatalf("Case 3 uploadInlineJob(checkImage=true) failed: file=%+v err=%v", uploadedImg, err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for checkImageCalls.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := checkImageCalls.Load(); got == 0 {
		t.Fatal("expected Case 3 image upload to trigger CheckImage")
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
			doRPC: func(_ context.Context, req RPCRequest) (*RPCResponse, error) {
				switch req.Method {
				case "GenerateAccessToken":
					return &RPCResponse{
						StatusCode: http.StatusOK,
						Header:     http.Header{"Content-Type": []string{JSONProtobufContentType}},
						Body:       io.NopCloser(strings.NewReader(`["fresh-tok"]`)),
					}, nil
				case "GetAppFolder":
					return &RPCResponse{
						StatusCode: http.StatusOK,
						Header:     http.Header{"Content-Type": []string{JSONProtobufContentType}},
						Body:       io.NopCloser(strings.NewReader(`["fresh-folder"]`)),
					}, nil
				}
				return &RPCResponse{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{JSONProtobufContentType}},
					Body:       io.NopCloser(strings.NewReader(`[]`)),
				}, nil
			},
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

		acc := &Account{
			ID:      "acc-quota-auth",
			Config:  AccountConfig{Enabled: true},
			State:   AccountReady,
			Models:  []Model{{ID: "gemini-2.5-flash", Methods: []string{"generateContent"}}},
			runtime: accountRuntimeState{Resources: make(map[string]ResourceBinding)},
		}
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
					return &RPCResponse{
						StatusCode: http.StatusOK,
						Header:     http.Header{"Content-Type": []string{JSONProtobufContentType}},
						Body:       io.NopCloser(strings.NewReader(`[10]`)),
					}, nil
				}
				return &RPCResponse{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{JSONProtobufContentType}},
					Body:       io.NopCloser(strings.NewReader(`[]`)),
				}, nil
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
		acc := &Account{
			ID:          "acc-lookup-noauth-cancel",
			Directory:   dir,
			RuntimePath: filepath.Join(dir, runtimeStateName),
			Config:      AccountConfig{Enabled: true},
			State:       AccountReady,
			Models:      []Model{{ID: "gemini-2.5-flash", Methods: []string{"generateContent"}}},
			runtime:     accountRuntimeState{Resources: make(map[string]ResourceBinding)},
		}
		pool := NewAccountPool([]*Account{acc}, 2)
		if err := pool.bindInlineMediaAccount(ctx, acc, FileRef{ID: "cached-file-0", Name: "cached.png", MIME: cachedImg.MIME}, cachedKey, int64(len(cachedImg.Data))); err != nil {
			t.Fatalf("bindInlineMediaAccount failed: %v", err)
		}
		client := NewClient(ClientOptions{Transport: transport})
		service := NewPooledService(pool, client)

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
			doRPC: func(_ context.Context, req RPCRequest) (*RPCResponse, error) {
				switch req.Method {
				case "GenerateAccessToken":
					return &RPCResponse{
						StatusCode: http.StatusOK,
						Header:     http.Header{"Content-Type": []string{JSONProtobufContentType}},
						Body:       io.NopCloser(strings.NewReader(`["bind-tok"]`)),
					}, nil
				case "GetAppFolder":
					return &RPCResponse{
						StatusCode: http.StatusOK,
						Header:     http.Header{"Content-Type": []string{JSONProtobufContentType}},
						Body:       io.NopCloser(strings.NewReader(`["bind-folder"]`)),
					}, nil
				}
				return &RPCResponse{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{JSONProtobufContentType}},
					Body:       io.NopCloser(strings.NewReader(`[]`)),
				}, nil
			},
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
		targetAcc := &Account{
			ID:          "acc-bind-err",
			Directory:   dir,
			RuntimePath: filepath.Join(dir, runtimeStateName),
			Config:      AccountConfig{Enabled: true},
			State:       AccountReady,
			Models:      []Model{{ID: "gemini-2.5-flash", Methods: []string{"generateContent"}}},
			runtime:     accountRuntimeState{Resources: make(map[string]ResourceBinding)},
		}
		pool := NewAccountPool([]*Account{otherAcc, targetAcc}, 2)
		client := NewClient(ClientOptions{Transport: transport})
		service := NewPooledService(pool, client)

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
