package config

import (
	"slices"
	"strings"
	"testing"
)

// TestThoughtSignatureConfigSyncAndRoundTrip 验证 IGNORE_THOUGHT_SIGNATURE 与 STRIP_THOUGHT_SIGNATURES 的默认值、双向互通、单边环境变量覆盖、KeepEnvironment 锁定与保存加载往返
func TestThoughtSignatureConfigSyncAndRoundTrip(t *testing.T) {
	def := Default()
	if !def.IgnoreThoughtSignature || !def.StripThoughtSignatures {
		t.Fatalf("expected both thought signature flags true by default, got ignore=%v strip=%v", def.IgnoreThoughtSignature, def.StripThoughtSignatures)
	}
	defaultPath := writeTestEnv(t, "")
	if err := def.Save(defaultPath); err != nil {
		t.Fatalf("Save(default) failed: %v", err)
	}
	if got := readTestEnv(t, defaultPath); got != "" {
		t.Fatalf("Save(default) wrote %q, want empty", got)
	}

	// 1. .env 双向同步
	for _, line := range []string{"IGNORE_THOUGHT_SIGNATURE=false\n", "STRIP_THOUGHT_SIGNATURES=false\n"} {
		cfg, err := Load(writeTestEnv(t, line))
		if err != nil {
			t.Fatalf("Load(%q) failed: %v", strings.TrimSpace(line), err)
		}
		if cfg.IgnoreThoughtSignature || cfg.StripThoughtSignatures {
			t.Fatalf("Load(%q): ignore=%v strip=%v, want both false", strings.TrimSpace(line), cfg.IgnoreThoughtSignature, cfg.StripThoughtSignatures)
		}
	}

	// 2. Save/Load 往返落盘双键
	path := writeTestEnv(t, "")
	cfg := Default()
	cfg.IgnoreThoughtSignature = false
	cfg.StripThoughtSignatures = false
	if err := cfg.Save(path); err != nil {
		t.Fatalf("Save(false) failed: %v", err)
	}
	written := readTestEnv(t, path)
	for _, want := range []string{"IGNORE_THOUGHT_SIGNATURE=false\n", "STRIP_THOUGHT_SIGNATURES=false\n"} {
		if !strings.Contains(written, want) {
			t.Fatalf(".env missing %q:\n%s", want, written)
		}
	}
	reloaded, err := Load(path)
	if err != nil {
		t.Fatalf("Load(saved) failed: %v", err)
	}
	if reloaded.IgnoreThoughtSignature || reloaded.StripThoughtSignatures {
		t.Fatalf("reloaded ignore=%v strip=%v, want both false", reloaded.IgnoreThoughtSignature, reloaded.StripThoughtSignatures)
	}

	// 3. 单边进程环境变量覆盖 .env 且 KeepEnvironment 锁定双向同步
	t.Run("env IGNORE_THOUGHT_SIGNATURE overrides file STRIP_THOUGHT_SIGNATURES", func(t *testing.T) {
		envPath := writeTestEnv(t, "IGNORE_THOUGHT_SIGNATURE=true\nSTRIP_THOUGHT_SIGNATURES=true\n")
		t.Setenv("IGNORE_THOUGHT_SIGNATURE", "false")
		envCfg, err := Load(envPath)
		if err != nil {
			t.Fatalf("Load with env failed: %v", err)
		}
		if envCfg.IgnoreThoughtSignature || envCfg.StripThoughtSignatures {
			t.Fatalf("env IGNORE_THOUGHT_SIGNATURE=false should sync both false, got ignore=%v strip=%v", envCfg.IgnoreThoughtSignature, envCfg.StripThoughtSignatures)
		}
		if !slices.Contains(envCfg.Environment, "IGNORE_THOUGHT_SIGNATURE") {
			t.Fatalf("Environment=%v missing IGNORE_THOUGHT_SIGNATURE", envCfg.Environment)
		}
		kept := Default().KeepEnvironment(envCfg)
		if kept.IgnoreThoughtSignature || kept.StripThoughtSignatures {
			t.Fatalf("KeepEnvironment failed to preserve locked false: ignore=%v strip=%v", kept.IgnoreThoughtSignature, kept.StripThoughtSignatures)
		}
	})

	t.Run("env STRIP_THOUGHT_SIGNATURES overrides file IGNORE_THOUGHT_SIGNATURE", func(t *testing.T) {
		envPath := writeTestEnv(t, "IGNORE_THOUGHT_SIGNATURE=false\nSTRIP_THOUGHT_SIGNATURES=false\n")
		t.Setenv("STRIP_THOUGHT_SIGNATURES", "true")
		envCfg, err := Load(envPath)
		if err != nil {
			t.Fatalf("Load with env failed: %v", err)
		}
		if !envCfg.IgnoreThoughtSignature || !envCfg.StripThoughtSignatures {
			t.Fatalf("env STRIP_THOUGHT_SIGNATURES=true should sync both true, got ignore=%v strip=%v", envCfg.IgnoreThoughtSignature, envCfg.StripThoughtSignatures)
		}
		if !slices.Contains(envCfg.Environment, "STRIP_THOUGHT_SIGNATURES") {
			t.Fatalf("Environment=%v missing STRIP_THOUGHT_SIGNATURES", envCfg.Environment)
		}
		override := Default()
		override.IgnoreThoughtSignature = false
		override.StripThoughtSignatures = false
		kept := override.KeepEnvironment(envCfg)
		if !kept.IgnoreThoughtSignature || !kept.StripThoughtSignatures {
			t.Fatalf("KeepEnvironment failed to preserve locked true: ignore=%v strip=%v", kept.IgnoreThoughtSignature, kept.StripThoughtSignatures)
		}
	})
}
