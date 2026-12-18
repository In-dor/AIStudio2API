package aistudio

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

// TestModelMethodsNeverSerializeNull 验证上游 ListModels 返回空/null 方法列表的模型（如 genie-4）
// 在解码、派生、克隆、合并、号池投影与 JSON 序列化全链路中 methods 恒为非 nil 空数组，
// 同时验证 CatalogModels 标注 Unavailable 原因与 PublicModels 过滤不可用模型的新语义。
func TestModelMethodsNeverSerializeNull(t *testing.T) {
	paidOnlyRow := make([]any, 83)
	paidOnlyRow[0] = "models/genie-4"
	paidOnlyRow[2] = "001"
	paidOnlyRow[3] = "Genie 4"
	paidOnlyRow[4] = "Real-time audio-video generation model"
	paidOnlyRow[5] = 1048576
	paidOnlyRow[6] = 65536
	paidOnlyRow[7] = nil
	paidOnlyRow[64] = []int64{26}
	paidOnlyRow[77] = 2
	paidOnlyRow[82] = []int64{1}

	noMethodsRow := make([]any, 83)
	noMethodsRow[0] = "models/preview-no-methods"
	noMethodsRow[2] = "001"
	noMethodsRow[3] = "Preview No Methods"
	noMethodsRow[5] = 1048576
	noMethodsRow[6] = 65536
	noMethodsRow[7] = nil
	noMethodsRow[64] = []int64{48} // code_assistant，覆盖 assistantModelEntry 空方法派生

	callableRow := make([]any, 83)
	callableRow[0] = "models/gemini-2.5-flash"
	callableRow[2] = "001"
	callableRow[3] = "Gemini 2.5 Flash"
	callableRow[5] = 1048576
	callableRow[6] = 65536
	callableRow[7] = []string{"generateContent", "countTokens"}
	callableRow[64] = []int64{1}

	payload, err := json.Marshal([]any{[]any{paidOnlyRow, noMethodsRow, callableRow}})
	if err != nil {
		t.Fatalf("marshal list payload: %v", err)
	}
	parsed, err := ParseModels(bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("ParseModels: %v", err)
	}
	if len(parsed) != 4 {
		t.Fatalf("parsed len=%d want 4 (%+v)", len(parsed), parsed)
	}
	for _, m := range parsed {
		if m.Methods == nil {
			t.Fatalf("parsed model %s has nil Methods", m.ID)
		}
	}
	if parsed[0].ID != "genie-4" || len(parsed[0].Methods) != 0 {
		t.Fatalf("parsed[0]=%+v want genie-4 with empty non-nil Methods", parsed[0])
	}
	if parsed[3].ID != "preview-no-methods-build" || len(parsed[3].Methods) != 0 {
		t.Fatalf("assistant derived model=%+v want preview-no-methods-build with empty non-nil Methods", parsed[3])
	}

	clonedSingle := cloneModel(Model{ID: "genie-4", Name: "Genie 4", Methods: nil})
	if clonedSingle.Methods == nil {
		t.Fatalf("cloneModel returned nil Methods")
	}
	cloned := cloneModels(parsed)
	for _, m := range cloned {
		if m.Methods == nil {
			t.Fatalf("cloneModels returned nil Methods for %s", m.ID)
		}
	}

	merged := mergeModels(
		[]Model{{ID: "genie-4", Name: "Genie 4", Methods: nil}},
		[]Model{{ID: "genie-4", Name: "Genie 4", Methods: nil}},
	)
	if len(merged) != 1 || merged[0].Methods == nil {
		t.Fatalf("mergeModels returned nil Methods: %#v", merged)
	}

	buildRaw := []byte(`{"models":[{"name":"models/genie-4","displayName":"Genie 4"}]}`)
	buildParsed, _, err := ParseBuildModels(buildRaw)
	if err != nil {
		t.Fatalf("ParseBuildModels: %v", err)
	}
	if len(buildParsed) != 1 || buildParsed[0].Methods == nil {
		t.Fatalf("ParseBuildModels returned nil Methods: %#v", buildParsed)
	}

	// 即使旧版磁盘缓存恢复出的 Model.Methods 为 nil，CatalogModels 与 MarshalJSON 也必须输出 [] 而非 null
	legacyPaidOnly := Model{
		ID:           "genie-4",
		Name:         "Genie 4",
		Methods:      nil,
		Capabilities: map[string]bool{"live_route": true},
		AccessModes:  []int64{1},
		Paid:         true,
	}
	legacyNoMethods := Model{
		ID:      "no-methods-model",
		Name:    "No Methods",
		Methods: nil,
	}
	callableModel := Model{
		ID:           "gemini-2.5-flash",
		Name:         "Gemini 2.5 Flash",
		Methods:      []string{"generateContent"},
		Capabilities: map[string]bool{"chat_model": true},
	}

	encoded, err := json.Marshal(legacyPaidOnly)
	if err != nil {
		t.Fatalf("json.Marshal(Model): %v", err)
	}
	if strings.Contains(string(encoded), `"methods":null`) || !strings.Contains(string(encoded), `"methods":[]`) {
		t.Fatalf("Model.MarshalJSON=%s want \"methods\":[]", encoded)
	}

	allModels := []Model{legacyPaidOnly, legacyNoMethods, callableModel}
	pool := NewAccountPool([]*Account{{
		ID:          "acc@example.com",
		Config:      AccountConfig{Enabled: true},
		State:       AccountReady,
		BenefitTier: BenefitTierFree,
		Models:      allModels,
	}}, 1)
	pool.SetUpstreamChannels([]Channel{ChannelPlayground})

	catalog := pool.CatalogModels(allModels)
	if len(catalog) != 3 {
		t.Fatalf("CatalogModels len=%d want 3", len(catalog))
	}
	// callableFirst 将可用模型排在前，不可用模型排在后
	if catalog[0].ID != "gemini-2.5-flash" || catalog[0].Unavailable != "" || len(catalog[0].Channels) == 0 {
		t.Fatalf("catalog[0]=%+v want callable gemini-2.5-flash", catalog[0])
	}
	byID := make(map[string]Model, len(catalog))
	for _, m := range catalog {
		if m.Methods == nil {
			t.Fatalf("CatalogModels returned nil Methods for %s", m.ID)
		}
		byID[m.ID] = m
	}
	if got := byID["genie-4"]; got.Unavailable != modelUnavailablePaidKey || len(got.Channels) != 0 {
		t.Fatalf("genie-4 catalog=%+v want unavailable=%q and no channels", got, modelUnavailablePaidKey)
	}
	if got := byID["no-methods-model"]; got.Unavailable != modelUnavailableNoMethods || len(got.Channels) != 0 {
		t.Fatalf("no-methods-model catalog=%+v want unavailable=%q and no channels", got, modelUnavailableNoMethods)
	}

	// PublicModels 必须过滤所有 Unavailable 模型（paid_api_key / no_methods），仅保留可提供模型且 Methods 非 nil
	public := pool.PublicModels(allModels)
	if len(public) != 1 || public[0].ID != "gemini-2.5-flash" || public[0].Methods == nil {
		t.Fatalf("PublicModels=%#v want only gemini-2.5-flash with non-nil Methods", public)
	}

	// 验证共享目录快速路径（PooledService.CachedModels 直接返回 sharedCatalog.models 只读切片）下 Methods 也恒为非 nil
	sharedCat, err := parseModelCatalogBytes(payload, false)
	if err != nil {
		t.Fatalf("parseModelCatalogBytes: %v", err)
	}
	if !isSharedModelSlice(sharedCat.models) {
		t.Fatalf("expected parseModelCatalogBytes to produce a shared model slice")
	}
	sharedPool := NewAccountPool([]*Account{
		{ID: "shared-1@example.com", Config: AccountConfig{Enabled: true}, State: AccountReady, Models: sharedCat.models},
		{ID: "shared-2@example.com", Config: AccountConfig{Enabled: true}, State: AccountReady, Models: sharedCat.models},
	}, 1)
	sharedSvc := NewPooledService(sharedPool, NewClient(ClientOptions{}))
	cached := sharedSvc.CachedModels()
	if len(cached) != 4 || !isSharedModelSlice(cached) || &cached[0] != &sharedCat.models[0] {
		t.Fatalf("expected CachedModels to hit shared slice fast path, got len=%d shared=%v", len(cached), isSharedModelSlice(cached))
	}
	for _, m := range cached {
		if m.Methods == nil {
			t.Fatalf("CachedModels shared fast-path returned nil Methods for %s", m.ID)
		}
	}
	if cached[0].ID != "genie-4" || len(cached[0].Methods) != 0 {
		t.Fatalf("CachedModels shared[0]=%+v want genie-4 with empty non-nil Methods", cached[0])
	}

	// 验证 LiveInteractionModel（live_route + interaction_stream）在 row[7] = nil 时，
	// ParseModels 自动补全 []string{"bidiGenerateContent"}，与 nonNilStrings 保护共存无冲突
	liveInteractionRow := make([]any, 83)
	liveInteractionRow[0] = "models/gemini-live-interaction"
	liveInteractionRow[2] = "001"
	liveInteractionRow[3] = "Gemini Live Interaction"
	liveInteractionRow[5] = 1048576
	liveInteractionRow[6] = 65536
	liveInteractionRow[7] = nil
	liveInteractionRow[64] = []int64{26}               // live_route
	liveInteractionRow[78] = []any{nil, nil, false, 2} // interaction_stream (kind=2, background=false)
	livePayload, err := json.Marshal([]any{[]any{liveInteractionRow}})
	if err != nil {
		t.Fatalf("marshal live interaction payload: %v", err)
	}
	liveParsed, err := ParseModels(bytes.NewReader(livePayload))
	if err != nil {
		t.Fatalf("ParseModels(live interaction): %v", err)
	}
	if len(liveParsed) != 1 || !LiveInteractionModel(liveParsed[0]) {
		t.Fatalf("liveParsed=%+v want 1 LiveInteractionModel", liveParsed)
	}
	if len(liveParsed[0].Methods) != 1 || liveParsed[0].Methods[0] != "bidiGenerateContent" {
		t.Fatalf("liveParsed[0].Methods=%#v want []string{\"bidiGenerateContent\"}", liveParsed[0].Methods)
	}
}
