package config

import (
	"os"
	"slices"
	"strconv"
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

// TestOutputContinuationStepValidationAndRoundTrip 验证 OUTPUT_CONTINUATION_STEP 默认 32768、边界 1 与 1048576 往返及越界 0 与 1048577 拒绝
func TestOutputContinuationStepValidationAndRoundTrip(t *testing.T) {
	def := Default()
	if def.OutputContinuationStep != 32768 {
		t.Fatalf("default OutputContinuationStep = %d, want 32768", def.OutputContinuationStep)
	}
	defaultPath := writeTestEnv(t, "")
	if err := def.Save(defaultPath); err != nil {
		t.Fatalf("Save(default) failed: %v", err)
	}
	if got := readTestEnv(t, defaultPath); got != "" {
		t.Fatalf("default Save wrote %q, want empty", got)
	}

	for _, step := range []int{1, MaxOutputContinuationStep} {
		path := writeTestEnv(t, "")
		cfg := Default()
		cfg.OutputContinuationStep = step
		if err := cfg.Validate(); err != nil {
			t.Fatalf("Validate(step=%d) failed: %v", step, err)
		}
		if err := cfg.Save(path); err != nil {
			t.Fatalf("Save(step=%d) failed: %v", step, err)
		}
		wantLine := "OUTPUT_CONTINUATION_STEP=" + strconv.Itoa(step) + "\n"
		if got := readTestEnv(t, path); got != wantLine {
			t.Fatalf("Save(step=%d) wrote %q, want %q", step, got, wantLine)
		}
		reloaded, err := Load(path)
		if err != nil {
			t.Fatalf("Load(step=%d) failed: %v", step, err)
		}
		if reloaded.OutputContinuationStep != step || len(reloaded.Invalid) != 0 {
			t.Fatalf("Load(step=%d) got step=%d invalid=%+v", step, reloaded.OutputContinuationStep, reloaded.Invalid)
		}
	}

	for _, invalidStep := range []int{0, -1, MaxOutputContinuationStep + 1} {
		cfg := Default()
		cfg.OutputContinuationStep = invalidStep
		if err := cfg.Validate(); err == nil {
			t.Fatalf("Validate(step=%d) succeeded, want error", invalidStep)
		}
	}

	for _, raw := range []string{"0", strconv.Itoa(MaxOutputContinuationStep + 1), "official"} {
		loaded, err := Load(writeTestEnv(t, "OUTPUT_CONTINUATION_STEP="+raw+"\n"))
		if err != nil {
			t.Fatalf("Load(raw=%q) failed: %v", raw, err)
		}
		if loaded.OutputContinuationStep != 32768 {
			t.Fatalf("Load(raw=%q) fallback=%d, want 32768", raw, loaded.OutputContinuationStep)
		}
		if !slices.ContainsFunc(loaded.Invalid, func(item InvalidValue) bool { return item.Key == "OUTPUT_CONTINUATION_STEP" }) {
			t.Fatalf("Load(raw=%q) missing OUTPUT_CONTINUATION_STEP in Invalid: %+v", raw, loaded.Invalid)
		}
	}
}

// TestMaxHighDemandSwitchesValidationAndRoundTrip 验证 MAX_HIGH_DEMAND_SWITCHES 的 shared/0/正整数解析与往返及负数拒绝
func TestMaxHighDemandSwitchesValidationAndRoundTrip(t *testing.T) {
	def := Default()
	if def.MaxHighDemandSwitches != MaxHighDemandSwitchesShared {
		t.Fatalf("default MaxHighDemandSwitches = %q, want %q", def.MaxHighDemandSwitches, MaxHighDemandSwitchesShared)
	}

	for _, tc := range []struct {
		raw      string
		limit    int
		separate bool
		wantErr  bool
	}{
		{raw: "shared", limit: 0, separate: false},
		{raw: "0", limit: 0, separate: true},
		{raw: "1", limit: 1, separate: true},
		{raw: "5", limit: 5, separate: true},
		{raw: "-1", wantErr: true},
		{raw: "off", wantErr: true},
		{raw: "", wantErr: true},
	} {
		limit, separate, err := ParseMaxHighDemandSwitches(tc.raw)
		if tc.wantErr {
			if err == nil {
				t.Fatalf("ParseMaxHighDemandSwitches(%q) succeeded, want error", tc.raw)
			}
			continue
		}
		if err != nil || limit != tc.limit || separate != tc.separate {
			t.Fatalf("ParseMaxHighDemandSwitches(%q) = (%d, %v, %v), want (%d, %v, nil)", tc.raw, limit, separate, err, tc.limit, tc.separate)
		}
	}

	for _, value := range []string{"0", "3"} {
		path := writeTestEnv(t, "")
		cfg := Default()
		cfg.MaxHighDemandSwitches = value
		if err := cfg.Save(path); err != nil {
			t.Fatalf("Save(%q) failed: %v", value, err)
		}
		wantLine := "MAX_HIGH_DEMAND_SWITCHES=" + value + "\n"
		if got := readTestEnv(t, path); got != wantLine {
			t.Fatalf("Save(%q) wrote %q, want %q", value, got, wantLine)
		}
		reloaded, err := Load(path)
		if err != nil {
			t.Fatalf("Load(%q) failed: %v", value, err)
		}
		if reloaded.MaxHighDemandSwitches != value || len(reloaded.Invalid) != 0 {
			t.Fatalf("Load(%q) got value=%q invalid=%+v", value, reloaded.MaxHighDemandSwitches, reloaded.Invalid)
		}
	}

	normCfg, err := Load(writeTestEnv(t, "MAX_HIGH_DEMAND_SWITCHES= SHARED \n"))
	if err != nil || normCfg.MaxHighDemandSwitches != MaxHighDemandSwitchesShared || len(normCfg.Invalid) != 0 {
		t.Fatalf("Load(SHARED) = %q invalid=%+v err=%v", normCfg.MaxHighDemandSwitches, normCfg.Invalid, err)
	}

	for _, bad := range []string{"-1", "off"} {
		cfg := Default()
		cfg.MaxHighDemandSwitches = bad
		if err := cfg.Validate(); err == nil {
			t.Fatalf("Validate(MaxHighDemandSwitches=%q) succeeded, want error", bad)
		}
		loaded, err := Load(writeTestEnv(t, "MAX_HIGH_DEMAND_SWITCHES="+bad+"\n"))
		if err != nil {
			t.Fatalf("Load(%q) failed: %v", bad, err)
		}
		if loaded.MaxHighDemandSwitches != MaxHighDemandSwitchesShared {
			t.Fatalf("Load(%q) fallback=%q, want %q", bad, loaded.MaxHighDemandSwitches, MaxHighDemandSwitchesShared)
		}
		if !slices.ContainsFunc(loaded.Invalid, func(item InvalidValue) bool { return item.Key == "MAX_HIGH_DEMAND_SWITCHES" }) {
			t.Fatalf("Load(%q) missing MAX_HIGH_DEMAND_SWITCHES in Invalid: %+v", bad, loaded.Invalid)
		}
	}
}

// TestFileSharingConfigDefaultsAndRoundTrip 验证 FILE_SHARING* 的默认值省略、保存加载往返与无效布尔值回退
func TestFileSharingConfigDefaultsAndRoundTrip(t *testing.T) {
	def := Default()
	if def.FileSharing || !def.FileSharingUploads || !def.FileSharingVideos {
		t.Fatalf("unexpected FileSharing defaults: sharing=%v uploads=%v videos=%v", def.FileSharing, def.FileSharingUploads, def.FileSharingVideos)
	}
	path := writeTestEnv(t, "")
	if err := def.Save(path); err != nil {
		t.Fatalf("Save(default) failed: %v", err)
	}
	if got := readTestEnv(t, path); got != "" {
		t.Fatalf("default Save wrote %q, want empty", got)
	}

	cfg := Default()
	cfg.FileSharing = true
	cfg.FileSharingUploads = false
	cfg.FileSharingVideos = false
	if err := cfg.Save(path); err != nil {
		t.Fatalf("Save(custom) failed: %v", err)
	}
	written := readTestEnv(t, path)
	for _, want := range []string{"FILE_SHARING=true\n", "FILE_SHARING_UPLOADS=false\n", "FILE_SHARING_VIDEOS=false\n"} {
		if !strings.Contains(written, want) {
			t.Fatalf(".env missing %q:\n%s", want, written)
		}
	}
	reloaded, err := Load(path)
	if err != nil {
		t.Fatalf("Load(custom) failed: %v", err)
	}
	if !reloaded.FileSharing || reloaded.FileSharingUploads || reloaded.FileSharingVideos || len(reloaded.Invalid) != 0 {
		t.Fatalf("reloaded = (%v, %v, %v) invalid=%+v", reloaded.FileSharing, reloaded.FileSharingUploads, reloaded.FileSharingVideos, reloaded.Invalid)
	}

	badCfg, err := Load(writeTestEnv(t, "FILE_SHARING=maybe\nFILE_SHARING_UPLOADS=nope\nFILE_SHARING_VIDEOS=2\n"))
	if err != nil {
		t.Fatalf("Load(invalid FileSharing) failed: %v", err)
	}
	if badCfg.FileSharing || !badCfg.FileSharingUploads || !badCfg.FileSharingVideos {
		t.Fatalf("invalid FileSharing fallback = (%v, %v, %v), want (false, true, true)", badCfg.FileSharing, badCfg.FileSharingUploads, badCfg.FileSharingVideos)
	}
	var invalidKeys []string
	for _, item := range badCfg.Invalid {
		invalidKeys = append(invalidKeys, item.Key)
	}
	slices.Sort(invalidKeys)
	if !slices.Equal(invalidKeys, []string{"FILE_SHARING", "FILE_SHARING_UPLOADS", "FILE_SHARING_VIDEOS"}) {
		t.Fatalf("invalid keys = %v, want [FILE_SHARING FILE_SHARING_UPLOADS FILE_SHARING_VIDEOS]", invalidKeys)
	}
}
