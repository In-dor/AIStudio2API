package aistudio

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

// TestModelMethodsNeverSerializeNull 验证上游 ListModels 返回空/null 方法列表的模型（如 genie-4）在解码、克隆、合并、号池投影与 JSON 序列化全链路中 methods 恒为非 nil 空数组而非 null
func TestModelMethodsNeverSerializeNull(t *testing.T) {
	row := make([]any, 83)
	row[0] = "models/genie-4"
	row[2] = "001"
	row[3] = "Genie 4"
	row[4] = "Real-time audio-video generation model"
	row[5] = 1048576
	row[6] = 65536
	row[7] = nil
	row[64] = []int64{26}
	row[77] = 2
	row[82] = []int64{1}

	payload, err := json.Marshal([]any{[]any{row}})
	if err != nil {
		t.Fatalf("marshal list payload: %v", err)
	}
	parsed, err := ParseModels(bytes.NewReader(payload))
	if err != nil {
		t.Fatalf("ParseModels: %v", err)
	}
	if len(parsed) != 1 || parsed[0].ID != "genie-4" {
		t.Fatalf("parsed=%+v", parsed)
	}
	if parsed[0].Methods == nil || len(parsed[0].Methods) != 0 {
		t.Fatalf("parsed Methods=%#v want empty non-nil slice", parsed[0].Methods)
	}

	cloned := cloneModels(parsed)
	if cloned[0].Methods == nil {
		t.Fatalf("cloneModels returned nil Methods")
	}

	merged := mergeModels(parsed, []Model{{ID: "genie-4", Name: "Genie 4"}})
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

	// 即使旧版磁盘缓存恢复出的 Model.Methods 为 nil，CatalogModels/PublicModels 与 MarshalJSON 也必须输出 [] 而非 null
	legacyModel := Model{
		ID:           "genie-4",
		Name:         "Genie 4",
		Methods:      nil,
		Capabilities: map[string]bool{"live_route": true},
		AccessModes:  []int64{1},
		Paid:         true,
	}
	encoded, err := json.Marshal(legacyModel)
	if err != nil {
		t.Fatalf("json.Marshal(Model): %v", err)
	}
	if strings.Contains(string(encoded), `"methods":null`) || !strings.Contains(string(encoded), `"methods":[]`) {
		t.Fatalf("Model.MarshalJSON=%s want \"methods\":[]", encoded)
	}

	pool := NewAccountPool([]*Account{{
		ID:          "acc@example.com",
		Config:      AccountConfig{Enabled: true},
		State:       AccountReady,
		BenefitTier: BenefitTierFree,
		Models:      []Model{legacyModel},
	}}, 1)
	pool.SetUpstreamChannels([]Channel{ChannelPlayground})

	catalog := pool.CatalogModels([]Model{legacyModel})
	if len(catalog) != 1 || catalog[0].Methods == nil {
		t.Fatalf("CatalogModels=%#v want non-nil Methods", catalog)
	}
	public := pool.PublicModels([]Model{legacyModel})
	if len(public) != 1 || public[0].Methods == nil {
		t.Fatalf("PublicModels=%#v want non-nil Methods", public)
	}
}
