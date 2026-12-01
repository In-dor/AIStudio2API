package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Mag1cFall/AIStudio2API/internal/aistudio"
)

type stubAdminCatalog struct {
	AdminService
	models []aistudio.Model
}

func (s stubAdminCatalog) CatalogModels(context.Context) ([]aistudio.Model, error) {
	return s.models, nil
}

// TestAdminAndOpenAIModelsMethodsNeverNull 验证 /api/models 与 OpenAI /v1/models 对象在模型 Methods 为 nil 时均序列化为空数组 [] 而非 null
func TestAdminAndOpenAIModelsMethodsNeverNull(t *testing.T) {
	genie := aistudio.Model{
		ID:          "genie-4",
		Name:        "Genie 4",
		Description: "Real-time audio-video generation model",
		Methods:     nil,
		Paid:        true,
	}

	openAIJSON, err := json.Marshal(openAIModelObject(genie))
	if err != nil {
		t.Fatalf("marshal openAIModelObject: %v", err)
	}
	if strings.Contains(string(openAIJSON), `"supported_generation_methods":null`) ||
		!strings.Contains(string(openAIJSON), `"supported_generation_methods":[]`) {
		t.Fatalf("openAIModelObject=%s want \"supported_generation_methods\":[]", openAIJSON)
	}

	srv := &server{config: Config{Admin: stubAdminCatalog{models: []aistudio.Model{genie}}}}
	rec := httptest.NewRecorder()
	srv.handleAdminModels(rec, httptest.NewRequest(http.MethodGet, "/api/models", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("handleAdminModels status=%d body=%s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if strings.Contains(body, `"methods":null`) || !strings.Contains(body, `"methods":[]`) {
		t.Fatalf("handleAdminModels body=%s want \"methods\":[]", body)
	}

	nilSrv := &server{config: Config{Admin: stubAdminCatalog{models: nil}}}
	nilRec := httptest.NewRecorder()
	nilSrv.handleAdminModels(nilRec, httptest.NewRequest(http.MethodGet, "/api/models", nil))
	if nilRec.Code != http.StatusOK || !strings.Contains(nilRec.Body.String(), `"models":[]`) {
		t.Fatalf("handleAdminModels(nil) status=%d body=%s", nilRec.Code, nilRec.Body.String())
	}
}
