package config

import (
	"os"
	"slices"
	"strings"
	"testing"
)

// TestValidateProxyCredentials 验证代理 URL 接受账号密码并拒绝空用户名
func TestValidateProxyCredentials(t *testing.T) {
	for _, value := range []string{"http://user:secret@127.0.0.1:8080", "socks5://user:secret@127.0.0.1:1080"} {
		if err := ValidateProxy(value); err != nil {
			t.Errorf("ValidateProxy(%q) = %v", value, err)
		}
	}
	if err := ValidateProxy("http://:secret@127.0.0.1:8080"); err == nil {
		t.Error("空用户名被接受")
	}
}

func TestThoughtSignatureConfigSync(t *testing.T) {
	def := Default()
	if !def.IgnoreThoughtSignature || !def.StripThoughtSignatures {
		t.Fatalf("expected both thought signature flags true by default, got ignore=%v strip=%v", def.IgnoreThoughtSignature, def.StripThoughtSignatures)
	}

	path := writeTestEnv(t, "IGNORE_THOUGHT_SIGNATURE=false\n")
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.IgnoreThoughtSignature || cfg.StripThoughtSignatures {
		t.Fatalf("expected IGNORE_THOUGHT_SIGNATURE=false to sync both to false, got ignore=%v strip=%v", cfg.IgnoreThoughtSignature, cfg.StripThoughtSignatures)
	}

	path2 := writeTestEnv(t, "STRIP_THOUGHT_SIGNATURES=false\n")
	cfg2, err := Load(path2)
	if err != nil {
		t.Fatal(err)
	}
	if cfg2.IgnoreThoughtSignature || cfg2.StripThoughtSignatures {
		t.Fatalf("expected STRIP_THOUGHT_SIGNATURES=false to sync both to false, got ignore=%v strip=%v", cfg2.IgnoreThoughtSignature, cfg2.StripThoughtSignatures)
	}
}

// TestConfigFieldsThoughtSignatureAndBuildChatProtocolRoundTrip 验证 thoughtSignatureField 接入 configFields 后的往返读写、单边环境变量优先与 BUILD_CHAT_PROTOCOL 校验
func TestConfigFieldsThoughtSignatureAndBuildChatProtocolRoundTrip(t *testing.T) {
	def := Default()
	if def.BuildChatProtocol != BuildChatProtocolAuto {
		t.Fatalf("default BuildChatProtocol=%q want %q", def.BuildChatProtocol, BuildChatProtocolAuto)
	}

	// 1. configFields Save + Load 往返（同时改写 BUILD_CHAT_PROTOCOL 与思考签名开关）
	path := t.TempDir() + "/.env"
	cfg := Default()
	cfg.BuildChatProtocol = BuildChatProtocolAgency
	cfg.IgnoreThoughtSignature = false
	cfg.StripThoughtSignatures = false
	if err := cfg.Save(path); err != nil {
		t.Fatalf("Save failed: %v", err)
	}
	reloaded, err := Load(path)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if reloaded.BuildChatProtocol != BuildChatProtocolAgency {
		t.Fatalf("reloaded BuildChatProtocol=%q want %q", reloaded.BuildChatProtocol, BuildChatProtocolAgency)
	}
	if reloaded.IgnoreThoughtSignature || reloaded.StripThoughtSignatures {
		t.Fatalf("reloaded thought signature flags ignore=%v strip=%v want both false", reloaded.IgnoreThoughtSignature, reloaded.StripThoughtSignatures)
	}

	// 2. 单边进程环境变量优先互删，且 KeepEnvironment 锁定生效
	envPath := writeTestEnv(t, "IGNORE_THOUGHT_SIGNATURE=true\nSTRIP_THOUGHT_SIGNATURES=true\nBUILD_CHAT_PROTOCOL=legacy\n")
	t.Setenv("IGNORE_THOUGHT_SIGNATURE", "false")
	envCfg, err := Load(envPath)
	if err != nil {
		t.Fatalf("Load with env failed: %v", err)
	}
	if envCfg.IgnoreThoughtSignature || envCfg.StripThoughtSignatures {
		t.Fatalf("expected env IGNORE_THOUGHT_SIGNATURE=false to override .env STRIP_THOUGHT_SIGNATURES=true, got ignore=%v strip=%v", envCfg.IgnoreThoughtSignature, envCfg.StripThoughtSignatures)
	}
	if envCfg.BuildChatProtocol != BuildChatProtocolLegacy {
		t.Fatalf("envCfg BuildChatProtocol=%q want %q", envCfg.BuildChatProtocol, BuildChatProtocolLegacy)
	}
	if !slices.Contains(envCfg.Environment, "IGNORE_THOUGHT_SIGNATURE") {
		t.Fatalf("Environment=%v missing IGNORE_THOUGHT_SIGNATURE", envCfg.Environment)
	}
	kept := Default().KeepEnvironment(envCfg)
	if kept.IgnoreThoughtSignature || kept.StripThoughtSignatures {
		t.Fatalf("KeepEnvironment failed to preserve env-locked IGNORE_THOUGHT_SIGNATURE=false: ignore=%v strip=%v", kept.IgnoreThoughtSignature, kept.StripThoughtSignatures)
	}

	// 3. 无效 BUILD_CHAT_PROTOCOL 回退默认 auto 并记入 Invalid
	badPath := writeTestEnv(t, "BUILD_CHAT_PROTOCOL=unknown\n")
	badCfg, err := Load(badPath)
	if err != nil {
		t.Fatalf("Load(invalid BUILD_CHAT_PROTOCOL) failed: %v", err)
	}
	if badCfg.BuildChatProtocol != BuildChatProtocolAuto {
		t.Fatalf("invalid BUILD_CHAT_PROTOCOL fallback=%q want %q", badCfg.BuildChatProtocol, BuildChatProtocolAuto)
	}
	if !slices.ContainsFunc(badCfg.Invalid, func(item InvalidValue) bool { return item.Key == "BUILD_CHAT_PROTOCOL" }) {
		t.Fatalf("expected BUILD_CHAT_PROTOCOL in Invalid, got %+v", badCfg.Invalid)
	}
}

// TestConfigFieldsBuildChatAccountsAndThoughtSignatureRoundTrip 验证 BUILD_CHAT_ACCOUNTS 与思考签名双键在 configFields 中的保存、加载往返与环境变量锁定
func TestConfigFieldsBuildChatAccountsAndThoughtSignatureRoundTrip(t *testing.T) {
	def := Default()
	if def.BuildChatAccounts != "" {
		t.Fatalf("default BuildChatAccounts=%q want empty", def.BuildChatAccounts)
	}

	path := t.TempDir() + "/.env"
	cfg := Default()
	cfg.BuildChatAccounts = "acc-build-1,acc-build-2"
	cfg.IgnoreThoughtSignature = false
	cfg.StripThoughtSignatures = false
	if err := cfg.Save(path); err != nil {
		t.Fatalf("Save failed: %v", err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("ReadFile failed: %v", err)
	}
	text := string(raw)
	for _, want := range []string{"BUILD_CHAT_ACCOUNTS=acc-build-1,acc-build-2", "IGNORE_THOUGHT_SIGNATURE=false", "STRIP_THOUGHT_SIGNATURES=false"} {
		if !strings.Contains(text, want) {
			t.Fatalf(".env missing %q:\n%s", want, text)
		}
	}

	reloaded, err := Load(path)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if reloaded.BuildChatAccounts != "acc-build-1,acc-build-2" {
		t.Fatalf("reloaded BuildChatAccounts=%q want acc-build-1,acc-build-2", reloaded.BuildChatAccounts)
	}
	if reloaded.IgnoreThoughtSignature || reloaded.StripThoughtSignatures {
		t.Fatalf("reloaded thought sig flags ignore=%v strip=%v want both false", reloaded.IgnoreThoughtSignature, reloaded.StripThoughtSignatures)
	}

	// 环境变量覆盖 BUILD_CHAT_ACCOUNTS 且 KeepEnvironment 保持锁定
	t.Setenv("BUILD_CHAT_ACCOUNTS", " env-build-acc ")
	t.Setenv("STRIP_THOUGHT_SIGNATURES", "true")
	envCfg, err := Load(path)
	if err != nil {
		t.Fatalf("Load with env failed: %v", err)
	}
	if envCfg.BuildChatAccounts != "env-build-acc" {
		t.Fatalf("envCfg BuildChatAccounts=%q want env-build-acc", envCfg.BuildChatAccounts)
	}
	if !envCfg.IgnoreThoughtSignature || !envCfg.StripThoughtSignatures {
		t.Fatalf("env STRIP_THOUGHT_SIGNATURES=true should sync both true, got ignore=%v strip=%v", envCfg.IgnoreThoughtSignature, envCfg.StripThoughtSignatures)
	}
	override := Default()
	override.BuildChatAccounts = "other-acc"
	override.IgnoreThoughtSignature = false
	override.StripThoughtSignatures = false
	kept := override.KeepEnvironment(envCfg)
	if kept.BuildChatAccounts != "env-build-acc" || !kept.IgnoreThoughtSignature || !kept.StripThoughtSignatures {
		t.Fatalf("KeepEnvironment failed: build_chat_accounts=%q ignore=%v strip=%v", kept.BuildChatAccounts, kept.IgnoreThoughtSignature, kept.StripThoughtSignatures)
	}
}
