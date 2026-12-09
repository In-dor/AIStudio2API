package aistudio

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
)

func TestSanitizeThoughtSignatures(t *testing.T) {
	contents := []Content{
		{
			Role: RoleUser,
			Parts: []Part{
				{Text: "Hello, search for something"},
			},
		},
		{
			Role: RoleAssistant,
			Parts: []Part{
				{Text: "Thinking...", Thought: true, ThoughtSignature: "sig-draft"},
				{Text: "Here is the result", ThoughtSignature: "sig-text"},
				{ThoughtSignature: "sig-standalone"},
			},
		},
		{
			Role: RoleAssistant,
			Parts: []Part{
				{
					FunctionCall: &FunctionCall{
						ID:               "call_1",
						Name:             "search",
						Arguments:        json.RawMessage(`{}`),
						ThoughtSignature: "sig-call",
					},
					ThoughtSignature: "sig-call",
				},
			},
		},
	}

	cleaned := sanitizeThoughtSignatures(contents)
	if len(cleaned) != 3 {
		t.Fatalf("expected 3 contents, got %d", len(cleaned))
	}

	// Turn 0: User message unchanged
	if len(cleaned[0].Parts) != 1 || cleaned[0].Parts[0].Text != "Hello, search for something" {
		t.Errorf("unexpected turn 0: %+v", cleaned[0])
	}

	// Turn 1: Model message should have dropped standalone signature part and stripped signatures from text
	if len(cleaned[1].Parts) != 2 {
		t.Fatalf("expected 2 parts in turn 1, got %d", len(cleaned[1].Parts))
	}
	if cleaned[1].Parts[0].Text != "Thinking..." || cleaned[1].Parts[0].ThoughtSignature != "" {
		t.Errorf("part 0 thought signature not cleared: %+v", cleaned[1].Parts[0])
	}
	if cleaned[1].Parts[1].Text != "Here is the result" || cleaned[1].Parts[1].ThoughtSignature != "" {
		t.Errorf("part 1 thought signature not cleared: %+v", cleaned[1].Parts[1])
	}

	// Turn 2: Function call signatures should be cleared (encoders inject skip_thought_signature_validator per protocol)
	if len(cleaned[2].Parts) != 1 {
		t.Fatalf("expected 1 part in turn 2, got %d", len(cleaned[2].Parts))
	}
	call := cleaned[2].Parts[0].FunctionCall
	if call == nil || call.ThoughtSignature != "" {
		t.Errorf("expected empty thought signature on call, got %+v", call)
	}
	if cleaned[2].Parts[0].ThoughtSignature != "" {
		t.Errorf("expected empty thought signature on part, got %q", cleaned[2].Parts[0].ThoughtSignature)
	}
	if contents[2].Parts[0].FunctionCall.ThoughtSignature != "sig-call" {
		t.Errorf("expected original FunctionCall not to be mutated, got %q", contents[2].Parts[0].FunctionCall.ThoughtSignature)
	}
	// Calling again on already-clean contents (including FunctionCall) should hit zero-allocation fast path
	again := sanitizeThoughtSignatures(cleaned)
	if &again[0] != &cleaned[0] {
		t.Errorf("expected fast-path to return original slice without reallocation")
	}
}

func TestSanitizeThoughtSignaturesPreservesExternalMediaAndFile(t *testing.T) {
	contents := []Content{
		{
			Role: RoleUser,
			Parts: []Part{
				{
					ExternalMedia:    &ExternalMedia{MIME: "video/*", URL: "https://www.youtube.com/watch?v=dQw4w9WgXcQ"},
					ThoughtSignature: "sig-media",
				},
				{
					File:             &FileRef{ID: "file-1", Name: "doc.pdf", MIME: "application/pdf"},
					ThoughtSignature: "sig-file",
				},
				{
					ToolCall:         &ServerToolStep{ID: "srv_1", Type: "GOOGLE_SEARCH_WEB", Name: "web_search"},
					ThoughtSignature: "sig-srv-call",
				},
				{
					ToolResponse:     &ServerToolStep{ID: "srv_1", Type: "GOOGLE_SEARCH_WEB", Name: "web_search"},
					ThoughtSignature: "sig-srv-resp",
				},
			},
		},
	}

	cleaned := sanitizeThoughtSignatures(contents)
	if len(cleaned) != 1 || len(cleaned[0].Parts) != 4 {
		t.Fatalf("expected 1 content with 4 parts, got %+v", cleaned)
	}
	if cleaned[0].Parts[0].ExternalMedia == nil || cleaned[0].Parts[0].ThoughtSignature != "" {
		t.Errorf("external media part corrupted: %+v", cleaned[0].Parts[0])
	}
	if cleaned[0].Parts[1].File == nil || cleaned[0].Parts[1].ThoughtSignature != "" {
		t.Errorf("file part corrupted: %+v", cleaned[0].Parts[1])
	}
	if cleaned[0].Parts[2].ToolCall == nil || cleaned[0].Parts[2].ThoughtSignature != "" {
		t.Errorf("server tool call part corrupted: %+v", cleaned[0].Parts[2])
	}
	if cleaned[0].Parts[3].ToolResponse == nil || cleaned[0].Parts[3].ThoughtSignature != "" {
		t.Errorf("server tool response part corrupted: %+v", cleaned[0].Parts[3])
	}

	// Fast-path check: calling sanitizeThoughtSignatures again on already-clean contents should not reallocate
	again := sanitizeThoughtSignatures(cleaned)
	if &again[0] != &cleaned[0] {
		t.Errorf("expected fast-path to return original slice without reallocation")
	}
}

func TestSanitizeThoughtSignaturesParallelCallsInteractionSingleThoughtStep(t *testing.T) {
	raw, err := json.Marshal([]any{[]any{listModelRowWithField79("gemini-4-hydrogen", []any{nil, nil, 1, 2})}})
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := parseModelCatalog(strings.NewReader(string(raw)))
	if err != nil {
		t.Fatal(err)
	}
	model := catalog.entries["gemini-4-hydrogen"].model

	contents := []Content{
		{
			Role:  RoleUser,
			Parts: []Part{{Text: "Check weather in Tokyo and Osaka."}},
		},
		{
			Role: RoleAssistant,
			Parts: []Part{
				{ThoughtSignature: "sig-standalone"},
				{
					ThoughtSignature: "sig-call-1",
					FunctionCall: &FunctionCall{
						ID:               "call_1",
						Name:             "get_weather",
						Arguments:        json.RawMessage(`{"city":"Tokyo"}`),
						ThoughtSignature: "sig-call-1",
					},
				},
				{
					ThoughtSignature: "sig-call-2",
					FunctionCall: &FunctionCall{
						ID:               "call_2",
						Name:             "get_weather",
						Arguments:        json.RawMessage(`{"city":"Osaka"}`),
						ThoughtSignature: "sig-call-2",
					},
				},
			},
		},
		{
			Role: RoleTool,
			Parts: []Part{
				{FunctionResult: &FunctionResult{ID: "call_1", Name: "get_weather", Content: json.RawMessage(`{"temp":22}`)}},
				{FunctionResult: &FunctionResult{ID: "call_2", Name: "get_weather", Content: json.RawMessage(`{"temp":25}`)}},
			},
		},
	}

	cleaned := sanitizeThoughtSignatures(contents)
	if len(cleaned) != 3 || len(cleaned[1].Parts) != 2 {
		t.Fatalf("unexpected cleaned turns: %+v", cleaned)
	}
	for i, part := range cleaned[1].Parts {
		if part.ThoughtSignature != "" || part.FunctionCall == nil || part.FunctionCall.ThoughtSignature != "" {
			t.Fatalf("parallel call %d signature not cleared: %+v", i, part)
		}
	}
	if again := sanitizeThoughtSignatures(cleaned); &again[0] != &cleaned[0] {
		t.Fatalf("expected second sanitizeThoughtSignatures call to reuse slice without allocation")
	}

	body, _, _, err := EncodeCreateInteractionRequest(GenerateRequest{
		Model:    "gemini-4-hydrogen",
		Contents: cleaned,
	}, model)
	if err != nil {
		t.Fatal(err)
	}
	var wire []any
	if err := json.Unmarshal(body, &wire); err != nil {
		t.Fatal(err)
	}
	steps := wire[3].([]any)[26].([]any)[0].([]any)
	// Expected steps: [user, thought(skip_thought_signature_validator), call_1, call_2, result_1, result_2]
	if len(steps) != 6 {
		t.Fatalf("expected 6 steps (strictly 1 thought signature step before parallel calls), got %d: %s", len(steps), body)
	}
	thoughtStepCount := 0
	for _, rawStep := range steps {
		step, ok := rawStep.([]any)
		if ok && len(step) >= 3 && step[2] != nil {
			thoughtStepCount++
		}
	}
	if thoughtStepCount != 1 {
		t.Fatalf("expected strictly 1 thought signature step, got %d: %s", thoughtStepCount, body)
	}
	if !reflect.DeepEqual(steps[1], []any{nil, nil, []any{"skip_thought_signature_validator"}}) {
		t.Fatalf("unexpected thought step: %v (full body: %s)", steps[1], body)
	}
	if steps[2].([]any)[3] == nil || steps[3].([]any)[3] == nil {
		t.Fatalf("expected parallel tool_call steps at indices 2 and 3: %s", body)
	}
}

// TestDropUnsupportedAssistantMediaWithSanitizeThoughtSignatures 验证 PR #336 不支持媒体过滤与思考签名剥离联合工作（无空占位 Part 残留）以及 CountTokens droppedMedia.restore 位置对齐
func TestDropUnsupportedAssistantMediaWithSanitizeThoughtSignatures(t *testing.T) {
	rawContents := []Content{
		{
			Role:  RoleUser,
			Parts: []Part{{Text: "Show me the files"}},
		},
		{
			Role: RoleAssistant,
			Parts: []Part{
				{
					InlineData:       NewBlob("application/octet-stream", []byte{0x01, 0x02}),
					ThoughtSignature: "sig-unsupported",
				},
				{
					InlineData:       NewBlob("image/png", []byte("png-ok")),
					ThoughtSignature: "sig-supported-png",
				},
				{
					Text:             "Here is the image",
					ThoughtSignature: "sig-text",
				},
			},
		},
		{
			Role: RoleAssistant,
			Parts: []Part{
				{
					InlineData:       NewBlob("application/x-executable", []byte{0x7f, 'E', 'L', 'F'}),
					ThoughtSignature: "sig-only-unsupported",
				},
			},
		},
		{
			Role:  RoleUser,
			Parts: []Part{{Text: "Thanks"}},
		},
	}

	// 1. Generate 路径顺序：DropUnsupportedAssistantMedia -> sanitizeThoughtSignatures
	dropped := DropUnsupportedAssistantMedia(rawContents)
	sanitized := sanitizeThoughtSignatures(dropped)
	if len(sanitized) != 3 {
		t.Fatalf("generate path expected 3 turns (empty unsupported assistant turn dropped), got %d: %+v", len(sanitized), sanitized)
	}
	if len(sanitized[1].Parts) != 2 {
		t.Fatalf("turn 1 expected 2 parts (png + text, no empty signature placeholder), got %d: %+v", len(sanitized[1].Parts), sanitized[1].Parts)
	}
	for i, part := range sanitized[1].Parts {
		if !partHasPayload(part) || part.ThoughtSignature != "" {
			t.Fatalf("turn 1 part %d invalid after sanitize: %+v", i, part)
		}
	}
	if sanitized[1].Parts[0].InlineData == nil || sanitized[1].Parts[0].InlineData.MIME != "image/png" || sanitized[1].Parts[1].Text != "Here is the image" {
		t.Fatalf("unexpected turn 1 parts: %+v", sanitized[1].Parts)
	}

	// 2. CountTokens 路径顺序：sanitizeThoughtSignatures -> dropUnsupportedAssistantMedia(..., true) -> restore
	strippedFirst := sanitizeThoughtSignatures(rawContents)
	filtered, countMap := dropUnsupportedAssistantMedia(strippedFirst, true)
	if countMap == nil {
		t.Fatal("expected non-nil assistantMediaCountMap")
	}
	if len(filtered) != 3 || countMap.sentTurns != 3 {
		t.Fatalf("count path expected 3 sent turns, got filtered=%d sentTurns=%d", len(filtered), countMap.sentTurns)
	}
	if len(filtered[1].Parts) != 2 {
		t.Fatalf("count path turn 1 expected 2 parts (no empty signature placeholder), got %d: %+v", len(filtered[1].Parts), filtered[1].Parts)
	}
	for i, part := range filtered[1].Parts {
		if !partHasPayload(part) || part.ThoughtSignature != "" {
			t.Fatalf("count path turn 1 part %d invalid: %+v", i, part)
		}
	}

	gotCounts := []ContentTokens{
		{PartTokens: []int64{4}, RoleTokens: 1},
		{PartTokens: []int64{258, 5}, RoleTokens: 1},
		{PartTokens: []int64{2}, RoleTokens: 1},
	}
	restored := countMap.restore(gotCounts, false)
	want := []ContentTokens{
		{PartTokens: []int64{4}, RoleTokens: 1},
		{PartTokens: []int64{0, 258, 5}, RoleTokens: 1},
		{PartTokens: []int64{0}},
		{PartTokens: []int64{2}, RoleTokens: 1},
	}
	if !reflect.DeepEqual(restored, want) {
		t.Fatalf("restored ContentTokens = %+v, want %+v", restored, want)
	}

	// 3. 端到端验证 PooledService.CountTokens（开启忽略思考签名）：
	//    上游收到的 JSON 不含任何思考签名或不支持媒体/空占位，返回的逐轮计数按原始位置补零对齐
	var capturedBody []byte
	transport := &testRPCTransport{
		handler: func(req RPCRequest) (*RPCResponse, error) {
			capturedBody = append([]byte(nil), req.Body...)
			return &RPCResponse{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{JSONProtobufContentType}},
				Body:       io.NopCloser(strings.NewReader(`[272,null,[[[4],1],[[258,5],1],[[2],1]]]`)),
			}, nil
		},
	}
	model := Model{ID: "gemini-2.5-flash", Methods: []string{"countTokens"}}
	acc := &Account{ID: "acc-count", Config: AccountConfig{Enabled: true}, State: AccountReady, Models: []Model{model}}
	pool := NewAccountPool([]*Account{acc}, 1)
	client := NewClient(ClientOptions{Transport: transport})
	service := NewPooledService(pool, client)
	service.SetIgnoreThoughtSignature(true)

	count, err := service.CountTokens(context.Background(), TokenCountRequest{
		Model:    "gemini-2.5-flash",
		Contents: rawContents,
	})
	if err != nil {
		t.Fatalf("PooledService.CountTokens failed: %v", err)
	}
	if strings.Contains(string(capturedBody), "sig-") || strings.Contains(string(capturedBody), "application/octet-stream") || strings.Contains(string(capturedBody), "application/x-executable") {
		t.Fatalf("CountTokens wire body leaked thought signature or unsupported media: %s", capturedBody)
	}
	if !reflect.DeepEqual(count.Contents, want) {
		t.Fatalf("end-to-end CountTokens.Contents = %+v, want %+v", count.Contents, want)
	}
}

type captureProtectedTransport struct {
	method string
	body   []byte
	err    error
}

func (c *captureProtectedTransport) DoProtected(_ context.Context, _ GenerateRequest, rpc RPCRequest) (*RPCResponse, error) {
	c.method = rpc.Method
	c.body = append([]byte(nil), rpc.Body...)
	return nil, c.err
}

// TestInteractionRouteIgnoreThoughtSignatureToggle 验证 v0.3.18+ Interaction 模型路由受 IGNORE_THOUGHT_SIGNATURE 控制：
// 1. SetIgnoreThoughtSignature(true)（默认）时，跳过历史模型轮思考签名恢复，并在多函数调用前注入单条 skip_thought_signature_validator；
// 2. 运行中动态切换 SetIgnoreThoughtSignature(false) 后，即时激活历史思考签名恢复，上游收到原历史签名且不注入 skip_thought_signature_validator。
func TestInteractionRouteIgnoreThoughtSignatureToggle(t *testing.T) {
	raw, err := json.Marshal([]any{[]any{listModelRowWithField79("gemini-4-hydrogen", []any{nil, nil, nil, 2})}})
	if err != nil {
		t.Fatal(err)
	}
	catalog, err := parseModelCatalog(strings.NewReader(string(raw)))
	if err != nil {
		t.Fatal(err)
	}
	model := catalog.entries["gemini-4-hydrogen"].model

	sentinel := errors.New("stop-after-capture")
	protected := &captureProtectedTransport{err: sentinel}
	acc := &Account{
		ID:      "acc-interaction-sig",
		Config:  AccountConfig{Enabled: true},
		State:   AccountReady,
		Models:  []Model{model},
		runtime: accountRuntimeState{Resources: make(map[string]ResourceBinding)},
	}
	pool := NewAccountPool([]*Account{acc}, 2)
	client := NewClient(ClientOptions{Protected: protected})
	client.setModelCatalog(acc.ID, catalog)
	service := NewPooledService(pool, client)

	userTurn := Content{Role: RoleUser, Parts: []Part{{Text: "Check weather in Tokyo and Osaka."}}}
	call1 := &FunctionCall{ID: "call_1", Name: "get_weather", Arguments: json.RawMessage(`{"city":"Tokyo"}`)}
	call2 := &FunctionCall{ID: "call_2", Name: "get_weather", Arguments: json.RawMessage(`{"city":"Osaka"}`)}
	const realHistorySig = "real-history-sig-v18"

	// 预先在进程历史中保存首轮模型回复的真实思考签名
	userLinks := turnLinks([]Content{userTurn})
	client.turns.store("", userLinks[0], modelTurn{
		parts: []Part{
			{Thought: true, Text: "Checking both cities", ThoughtSignature: realHistorySig},
			{FunctionCall: &FunctionCall{Name: call1.Name, Arguments: call1.Arguments}, ThoughtSignature: realHistorySig},
			{FunctionCall: &FunctionCall{Name: call2.Name, Arguments: call2.Arguments}},
		},
	})

	req := GenerateRequest{
		Model: "gemini-4-hydrogen",
		Contents: []Content{
			userTurn,
			{
				Role: RoleAssistant,
				Parts: []Part{
					{FunctionCall: call1},
					{FunctionCall: call2},
				},
			},
			{
				Role: RoleTool,
				Parts: []Part{
					{FunctionResult: &FunctionResult{ID: "call_1", Name: "get_weather", Content: json.RawMessage(`{"temp":22}`)}},
					{FunctionResult: &FunctionResult{ID: "call_2", Name: "get_weather", Content: json.RawMessage(`{"temp":25}`)}},
				},
			},
		},
		Tools: Tools{
			Functions: []FunctionDeclaration{
				{Name: "get_weather", Description: "Get weather", Parameters: json.RawMessage(`{"type":"object","properties":{"city":{"type":"string"}}}`)},
			},
		},
	}

	// 1. 默认开启忽略思考签名（SetIgnoreThoughtSignature(true)）：跳过历史签名恢复，仅注入 1 条 skip_thought_signature_validator
	service.SetIgnoreThoughtSignature(true)
	_, err = service.Generate(context.Background(), req)
	if !errors.Is(err, sentinel) {
		t.Fatalf("expected sentinel error after capture, got %v", err)
	}
	if protected.method != "CreateInteractionStream" {
		t.Fatalf("method = %q, want CreateInteractionStream", protected.method)
	}
	if strings.Contains(string(protected.body), realHistorySig) {
		t.Fatalf("expected historical signature %q NOT to be restored when ignore=true, body=%s", realHistorySig, protected.body)
	}
	var wireTrue []any
	if err := json.Unmarshal(protected.body, &wireTrue); err != nil {
		t.Fatalf("unmarshal wireTrue: %v", err)
	}
	stepsTrue := wireTrue[3].([]any)[26].([]any)[0].([]any)
	thoughtCountTrue := 0
	for _, rawStep := range stepsTrue {
		if step, ok := rawStep.([]any); ok && len(step) >= 3 && step[2] != nil {
			thoughtCountTrue++
		}
	}
	if thoughtCountTrue != 1 {
		t.Fatalf("expected strictly 1 thought step when ignore=true, got %d: %s", thoughtCountTrue, protected.body)
	}
	if !reflect.DeepEqual(stepsTrue[1], []any{nil, nil, []any{"skip_thought_signature_validator"}}) {
		t.Fatalf("expected skip_thought_signature_validator thought step when ignore=true, got %v", stepsTrue[1])
	}

	// 2. 动态关闭忽略思考签名（SetIgnoreThoughtSignature(false)）：即时恢复历史签名，且不注入 skip_thought_signature_validator
	service.SetIgnoreThoughtSignature(false)
	protected.method, protected.body = "", nil
	_, err = service.Generate(context.Background(), req)
	if !errors.Is(err, sentinel) {
		t.Fatalf("expected sentinel error after second capture, got %v", err)
	}
	if protected.method != "CreateInteractionStream" {
		t.Fatalf("second method = %q, want CreateInteractionStream", protected.method)
	}
	if strings.Contains(string(protected.body), "skip_thought_signature_validator") {
		t.Fatalf("expected NO skip_thought_signature_validator after restoring real signature, body=%s", protected.body)
	}
	var wireFalse []any
	if err := json.Unmarshal(protected.body, &wireFalse); err != nil {
		t.Fatalf("unmarshal wireFalse: %v", err)
	}
	stepsFalse := wireFalse[3].([]any)[26].([]any)[0].([]any)
	if !reflect.DeepEqual(stepsFalse[1], []any{nil, nil, []any{realHistorySig}}) {
		t.Fatalf("expected restored historical thought signature %q at steps[1], got %v (full body: %s)", realHistorySig, stepsFalse[1], protected.body)
	}
}
