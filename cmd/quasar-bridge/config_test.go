package main

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/skrashevich/quasar-bridge/internal/bridge"
)

func TestReadConfigLLMAPISettings(t *testing.T) {
	for _, tc := range []struct {
		name   string
		body   string
		api    string
		effort string
		tokens int
		tools  int
	}{
		{"defaults", `{}`, "chat_completions", "", 4096, 0},
		{"responses", `{"llm_api":"responses","llm_reasoning_effort":"low","llm_max_output_tokens":8000,"llm_hosted_tools":["web_search","code_interpreter"]}`, "responses", "low", 8000, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := readConfig(configFile(t, tc.body))
			if err != nil {
				t.Fatal(err)
			}
			if cfg.LLMAPI != tc.api || cfg.LLMReasoningEffort != tc.effort || cfg.LLMMaxOutputTokens != tc.tokens || len(cfg.LLMHostedTools) != tc.tools {
				t.Fatalf("LLM settings: %+v", cfg)
			}
		})
	}
}

func TestReadConfigLLMAPIEnvironmentOverrides(t *testing.T) {
	t.Setenv("QUASAR_LLM_API", "responses")
	t.Setenv("QUASAR_LLM_REASONING_EFFORT", "low")
	cfg, err := readConfig(configFile(t, `{"llm_api":"chat_completions"}`))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.LLMAPI != "responses" || cfg.LLMReasoningEffort != "low" {
		t.Fatalf("env overrides: %+v", cfg)
	}
	t.Setenv("QUASAR_LLM_API", "")
	t.Setenv("QUASAR_LLM_REASONING_EFFORT", "")
	if _, err := readConfig(configFile(t, `{}`)); err != nil {
		t.Fatalf("empty API override should use default: %v", err)
	}
}

func TestReadConfigRejectsInvalidLLMAPISettings(t *testing.T) {
	for _, body := range []string{
		`{"llm_api":"completions"}`,
		`{"llm_api":"responses","llm_reasoning_effort":"fast"}`,
		`{"llm_reasoning_effort":"low"}`,
		`{"llm_api":"responses","llm_max_output_tokens":0}`,
		`{"llm_api":"responses","llm_max_output_tokens":-1}`,
		`{"llm_api":"responses","llm_hosted_tools":["unknown"]}`,
		`{"llm_api":"responses","llm_hosted_tools":["web_search","web_search"]}`,
		`{"llm_hosted_tools":["web_search"]}`,
	} {
		t.Run(body, func(t *testing.T) {
			if _, err := readConfig(configFile(t, body)); err == nil {
				t.Fatal("invalid LLM settings accepted")
			}
		})
	}
	for _, effort := range []string{"none", "minimal", "low", "medium", "high", "xhigh", "max"} {
		if _, err := readConfig(configFile(t, `{"llm_api":"responses","llm_reasoning_effort":"`+effort+`"}`)); err != nil {
			t.Fatalf("effort %q rejected: %v", effort, err)
		}
	}
}

func configFile(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(p, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestReadConfigAcceptsListenAfterReply(t *testing.T) {
	for _, tc := range []struct {
		body string
		want bool
	}{
		{`{}`, true},
		{`{"listen_after_reply":true}`, true},
		{`{"listen_after_reply":false}`, false},
	} {
		t.Run(tc.body, func(t *testing.T) {
			cfg, err := readConfig(configFile(t, tc.body))
			if err != nil {
				t.Fatal(err)
			}
			if cfg.ListenAfterReply != tc.want {
				t.Fatalf("listen_after_reply=%v, want %v", cfg.ListenAfterReply, tc.want)
			}
		})
	}
}
func TestReadConfigEnvironmentOverridesDeploymentSettings(t *testing.T) {
	t.Setenv("QUASAR_MODE", "hybrid")
	t.Setenv("QUASAR_LISTEN", "localhost:9443")
	t.Setenv("QUASAR_UPSTREAM", "wss://upstream.example.invalid/uni.ws")
	t.Setenv("QUASAR_TLS_CERT", "runtime/public.pem")
	t.Setenv("QUASAR_TLS_KEY", "runtime/private.key")
	t.Setenv("QUASAR_ALLOWED_IPS", "192.0.2.10, 2001:db8::10")
	t.Setenv("QUASAR_LLM_BASE_URL", "https://llm.example.invalid/v1")
	t.Setenv("QUASAR_LLM_MODEL", "configured-model")
	t.Setenv("QUASAR_HOME_MCP_URL", "https://home.example.invalid/mcp")
	t.Setenv("QUASAR_HOME_WARM_AREA", "Office")
	cfg, err := readConfig(configFile(t, `{"mode":"observe","llm_model":"previous"}`))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Listen != "localhost:9443" || cfg.Upstream != "wss://upstream.example.invalid/uni.ws" || cfg.TLSCert != "runtime/public.pem" || cfg.TLSKey != "runtime/private.key" || cfg.Mode != "hybrid" || cfg.LLMModel != "configured-model" || cfg.HomeWarmArea != "Office" || len(cfg.AllowedIPs) != 2 {
		t.Fatalf("configuration override failed: %+v", cfg)
	}
}
func TestReadConfigRejectsInvalidAndUnknownSettings(t *testing.T) {
	for _, body := range []string{
		`{"unexpected":"value"}`, `{"mode":"unknown"}`, `{"tls_cert":"cert.pem"}`,
		`{"allowed_ips":["not-an-address"]}`, `{"upstream":"file:///tmp/socket"}`,
		`{"llm_base_url":"https://name:password@example.invalid/v1"}`,
		`{"mode":"hybrid"}`,
	} {
		t.Run(body, func(t *testing.T) {
			if _, err := readConfig(configFile(t, body)); err == nil {
				t.Fatal("invalid configuration accepted")
			}
		})
	}
}
func TestReadConfigHasGenericDefaults(t *testing.T) {
	cfg, err := readConfig(configFile(t, `{}`))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Mode != "observe" || !strings.HasPrefix(cfg.Listen, "localhost:") {
		t.Fatalf("defaults=%+v", cfg)
	}
}

func TestHybridHomeAssistantIsOptional(t *testing.T) {
	t.Setenv("QUASAR_HOME_MCP_URL", "")
	body := `{"mode":"hybrid","llm_base_url":"https://llm.example.invalid/v1","llm_model":"test"}`
	if _, err := readConfig(configFile(t, body)); err != nil {
		t.Fatalf("LLM-only hybrid rejected: %v", err)
	}
	for _, endpoint := range []string{"not-a-url", "file:///tmp/mcp", "https://user:secret@example.invalid/mcp"} {
		t.Setenv("QUASAR_HOME_MCP_URL", endpoint)
		if _, err := readConfig(configFile(t, body)); err == nil {
			t.Fatal("invalid configured HA endpoint accepted")
		}
	}
}

func TestRoutingDefaultsAndPartialOverlay(t *testing.T) {
	cfg, err := readConfig(configFile(t, `{"routing":{"classifier":{"on_error":"llm"},"refusal":{"enabled":false}}}`))
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Routing.Rules) != len(bridge.DefaultRoutingConfig().Rules) || cfg.Routing.Classifier.TimeoutMS != 8000 || cfg.Routing.Classifier.OnError != "llm" || cfg.Routing.Refusal.Enabled {
		t.Fatalf("partial defaults lost: %+v", cfg.Routing)
	}
	empty, err := readConfig(configFile(t, `{"routing":{"rules":[],"default_route":"yandex"}}`))
	if err != nil || len(empty.Routing.Rules) != 0 {
		t.Fatalf("empty rules: %v", err)
	}
	for _, body := range []string{
		`{"routing":{"default_route":"invalid"}}`,
		`{"routing":{"rules":[{"name":"bad","route":"llm","match":{"regex":"["}}]}}`,
		`{"routing":{"rules":[{"name":"bad","route":"llm","match":{"typo":["x"]}}]}}`,
	} {
		if _, err := readConfig(configFile(t, body)); err == nil {
			t.Fatal("invalid routing accepted")
		}
	}
}

func TestRuleArrayReplacesDefaultElements(t *testing.T) {
	cfg, err := readConfig(configFile(t, `{"routing":{"rules":[{"name":"custom","route":"llm","match":{"contains_any":["ping"]}}],"default_route":"yandex"}}`))
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.Routing.Rules) != 1 || len(cfg.Routing.Rules[0].Match.ContainsAllGroups) != 0 {
		t.Fatal("custom rule inherited built-in conditions")
	}
	e := &bridge.Engine{}
	if err := e.SetRouting(cfg.Routing); err != nil {
		t.Fatal(err)
	}
	if got := e.Decide(t.Context(), "PING"); got.Route != "llm" || got.Rule != "custom" {
		t.Fatal(got)
	}
}

func TestExampleRoutingEqualsBackwardCompatibleDefaults(t *testing.T) {
	t.Setenv("QUASAR_HOME_MCP_URL", "https://home.example.invalid/mcp")
	cfg, err := readConfig("../../config.example.json")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(cfg.Routing, bridge.DefaultRoutingConfig()) {
		t.Fatal("example defaults drifted from legacy policy")
	}
}

func TestLocalProgressConfiguration(t *testing.T) {
	cfg, err := readConfig(configFile(t, `{"mode":"observe"}`))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.LocalProgress.Enabled || cfg.LocalProgress.AfterMS != 2000 || cfg.LocalProgress.IntervalMS != 4000 {
		t.Fatal("unexpected progress defaults")
	}
	for _, body := range []string{`{"mode":"observe","local_progress":{"enabled":true,"after_ms":99}}`, `{"mode":"observe","local_progress":{"enabled":true,"interval_ms":999}}`, `{"mode":"observe","local_progress":{"enabled":true,"after_ms":10001}}`} {
		if _, err := readConfig(configFile(t, body)); err == nil {
			t.Fatal("invalid progress timing accepted")
		}
	}
}

func TestDialogueContextDefaultsAndValidation(t *testing.T) {
	cfg, err := readConfig(configFile(t, `{"mode":"observe"}`))
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.DialogueContext.Enabled || cfg.DialogueContext.TTLSeconds != 300 || cfg.DialogueContext.MaxTurns != 6 {
		t.Fatal("wrong dialogue defaults")
	}
	if _, err := readConfig(configFile(t, `{"mode":"observe","dialogue_context":{"max_turns":0}}`)); err == nil {
		t.Fatal("invalid dialogue limit accepted")
	}
}

func TestReadConfigStationProfileAndInbox(t *testing.T) {
	t.Run("speaker_profile empty", func(t *testing.T) {
		cfg, err := readConfig(configFile(t, `{"speaker_profile":""}`))
		if err != nil {
			t.Fatal(err)
		}
		if cfg.SpeakerProfile != "" {
			t.Fatalf("speaker_profile=%q, want empty", cfg.SpeakerProfile)
		}
	})
	t.Run("speaker_profile default", func(t *testing.T) {
		cfg, err := readConfig(configFile(t, `{"speaker_profile":"default"}`))
		if err != nil {
			t.Fatal(err)
		}
		if cfg.SpeakerProfile != "default" {
			t.Fatalf("speaker_profile=%q, want default", cfg.SpeakerProfile)
		}
	})
	t.Run("speaker_profile midi", func(t *testing.T) {
		cfg, err := readConfig(configFile(t, `{"speaker_profile":"midi"}`))
		if err != nil {
			t.Fatal(err)
		}
		if cfg.SpeakerProfile != "midi" {
			t.Fatalf("speaker_profile=%q, want midi", cfg.SpeakerProfile)
		}
	})
	t.Run("speaker_profile plum", func(t *testing.T) {
		cfg, err := readConfig(configFile(t, `{"speaker_profile":"plum"}`))
		if err != nil {
			t.Fatal(err)
		}
		if cfg.SpeakerProfile != "plum" {
			t.Fatalf("speaker_profile=%q, want plum", cfg.SpeakerProfile)
		}
	})
	t.Run("speaker_profile invalid other", func(t *testing.T) {
		if _, err := readConfig(configFile(t, `{"speaker_profile":"other"}`)); err == nil {
			t.Fatal("invalid speaker_profile accepted")
		}
	})
	t.Run("speaker_profile invalid 1", func(t *testing.T) {
		if _, err := readConfig(configFile(t, `{"speaker_profile":"1"}`)); err == nil {
			t.Fatal("invalid speaker_profile accepted")
		}
	})
	t.Run("inbox_dir valid", func(t *testing.T) {
		cfg, err := readConfig(configFile(t, `{"inbox_dir":"/data/opt/quasar-bridge/private/"}`))
		if err != nil {
			t.Fatal(err)
		}
		if cfg.InboxDir != "/data/opt/quasar-bridge/private" {
			t.Fatalf("inbox_dir=%q, want /data/opt/quasar-bridge/private", cfg.InboxDir)
		}
	})
	t.Run("inbox_dir relative", func(t *testing.T) {
		if _, err := readConfig(configFile(t, `{"inbox_dir":"relative/path"}`)); err == nil {
			t.Fatal("relative inbox_dir accepted")
		}
	})
	t.Run("inbox_dir root", func(t *testing.T) {
		if _, err := readConfig(configFile(t, `{"inbox_dir":"/"}`)); err == nil {
			t.Fatal("root inbox_dir accepted")
		}
	})
	t.Run("inbox_dir newline", func(t *testing.T) {
		if _, err := readConfig(configFile(t, "{\"inbox_dir\":\"/tmp/bad\\npath\"}")); err == nil {
			t.Fatal("inbox_dir with newline accepted")
		}
	})
	t.Run("env overrides", func(t *testing.T) {
		t.Setenv("QUASAR_SPEAKER_PROFILE", "midi")
		t.Setenv("QUASAR_INBOX_DIR", "/data/opt/env-inbox")
		t.Setenv("QUASAR_VOICE_WEB_SEARCH_TV_URL", "https://tv.example.invalid/{channel}/{date}")
		cfg, err := readConfig(configFile(t, `{"voice_web_search_city":"Example","prefer_llm":true,"llm_api":"chatgpt","assistant_tools":{"web":true,"timezone":"UTC"}}`))
		if err != nil {
			t.Fatal(err)
		}
		if cfg.SpeakerProfile != "midi" {
			t.Fatalf("env speaker_profile=%q, want midi", cfg.SpeakerProfile)
		}
		if cfg.InboxDir != "/data/opt/env-inbox" {
			t.Fatalf("env inbox_dir=%q, want /data/opt/env-inbox", cfg.InboxDir)
		}
		if cfg.VoiceWebSearchTVURL != "https://tv.example.invalid/{channel}/{date}" {
			t.Fatalf("env tv_url=%q", cfg.VoiceWebSearchTVURL)
		}
	})
	t.Run("tv_url valid", func(t *testing.T) {
		cfg, err := readConfig(configFile(t, `{"voice_web_search_city":"Example","voice_web_search_tv_url":"https://tv.example.invalid/{channel}/{date}","prefer_llm":true,"llm_api":"chatgpt","assistant_tools":{"web":true,"timezone":"UTC"}}`))
		if err != nil {
			t.Fatal(err)
		}
		if cfg.VoiceWebSearchTVURL != "https://tv.example.invalid/{channel}/{date}" {
			t.Fatalf("tv_url=%q", cfg.VoiceWebSearchTVURL)
		}
	})
	t.Run("tv_url missing city", func(t *testing.T) {
		if _, err := readConfig(configFile(t, `{"voice_web_search_tv_url":"https://tv.example.invalid/{channel}/{date}","prefer_llm":true,"llm_api":"chatgpt","assistant_tools":{"web":true,"timezone":"UTC"}}`)); err == nil {
			t.Fatal("tv_url without city accepted")
		}
	})
	t.Run("tv_url http scheme", func(t *testing.T) {
		if _, err := readConfig(configFile(t, `{"voice_web_search_city":"Example","voice_web_search_tv_url":"http://tv.example.invalid/{channel}/{date}","prefer_llm":true,"llm_api":"chatgpt","assistant_tools":{"web":true,"timezone":"UTC"}}`)); err == nil {
			t.Fatal("http tv_url accepted")
		}
	})
	t.Run("tv_url missing channel", func(t *testing.T) {
		if _, err := readConfig(configFile(t, `{"voice_web_search_city":"Example","voice_web_search_tv_url":"https://tv.example.invalid/{date}","prefer_llm":true,"llm_api":"chatgpt","assistant_tools":{"web":true,"timezone":"UTC"}}`)); err == nil {
			t.Fatal("tv_url without channel accepted")
		}
	})
	t.Run("tv_url missing date", func(t *testing.T) {
		if _, err := readConfig(configFile(t, `{"voice_web_search_city":"Example","voice_web_search_tv_url":"https://tv.example.invalid/{channel}","prefer_llm":true,"llm_api":"chatgpt","assistant_tools":{"web":true,"timezone":"UTC"}}`)); err == nil {
			t.Fatal("tv_url without date accepted")
		}
	})
	t.Run("tv_url whitespace", func(t *testing.T) {
		if _, err := readConfig(configFile(t, `{"voice_web_search_city":"Example","voice_web_search_tv_url":"https://tv.example.invalid/ {channel}/{date}","prefer_llm":true,"llm_api":"chatgpt","assistant_tools":{"web":true,"timezone":"UTC"}}`)); err == nil {
			t.Fatal("tv_url with whitespace accepted")
		}
	})
	t.Run("tv_url credentials", func(t *testing.T) {
		if _, err := readConfig(configFile(t, `{"voice_web_search_city":"Example","voice_web_search_tv_url":"https://user:pass@tv.example.invalid/{channel}/{date}","prefer_llm":true,"llm_api":"chatgpt","assistant_tools":{"web":true,"timezone":"UTC"}}`)); err == nil {
			t.Fatal("tv_url with credentials accepted")
		}
	})
	t.Run("inbox_dir NUL", func(t *testing.T) {
		if _, err := readConfig(configFile(t, `{"inbox_dir":"/tmp/bad\u0000path"}`)); err == nil {
			t.Fatal("inbox_dir with NUL accepted")
		}
	})
	for _, tc := range []struct{ name, city string }{
		{"control", `Exa\u0001mple`},
		{"line separator", `Exa\u2028mple`},
	} {
		t.Run("city "+tc.name, func(t *testing.T) {
			body := `{"voice_web_search_city":"` + tc.city + `","prefer_llm":true,"llm_api":"chatgpt","assistant_tools":{"web":true,"timezone":"UTC"}}`
			if _, err := readConfig(configFile(t, body)); err == nil {
				t.Fatal("unsafe voice_web_search_city accepted")
			}
		})
	}
	t.Run("tv_url NBSP", func(t *testing.T) {
		if _, err := readConfig(configFile(t, `{"voice_web_search_city":"Example","voice_web_search_tv_url":"https://tv.example.invalid/\u00a0{channel}/{date}","prefer_llm":true,"llm_api":"chatgpt","assistant_tools":{"web":true,"timezone":"UTC"}}`)); err == nil {
			t.Fatal("tv_url with NBSP accepted")
		}
	})
	t.Run("resolveSpeakerProfile matrix", func(t *testing.T) {
		for _, tc := range []struct {
			cfgProfile  string
			ldflagsMidi string
			want        string
		}{
			{"plum", "1", "plum"},
			{"default", "plum", "default"},
			{"", "1", "midi"},
			{"", "midi", "midi"},
			{"", "plum", "plum"},
			{"", "", "default"},
		} {
			t.Run(fmt.Sprintf("%s_%s", tc.cfgProfile, tc.ldflagsMidi), func(t *testing.T) {
				if got := resolveSpeakerProfile(tc.cfgProfile, tc.ldflagsMidi); got != tc.want {
					t.Fatalf("resolveSpeakerProfile(%q, %q)=%q, want %q", tc.cfgProfile, tc.ldflagsMidi, got, tc.want)
				}
			})
		}
	})
}

func TestMCPExampleAndUnknownConfiguration(t *testing.T) {
	t.Setenv("QUASAR_HOME_MCP_URL", "")
	cfg, err := readConfig("../../config.mcp.example.json")
	if err != nil || len(cfg.AssistantTools.MCPServers) != 1 || cfg.AssistantTools.MCPServers[0].Name != "parallel" {
		t.Fatal("invalid MCP example", err)
	}
	if got := (&bridge.Engine{}); got.SetRouting(cfg.Routing) != nil || got.Decide(t.Context(), "найди в интернете документацию").Route != "llm" {
		t.Fatal("MCP search phrase did not reach LLM")
	}
	if _, err := readConfig(configFile(t, `{"assistant_tools":{"enabled":true,"mcp_servers":[{"name":"x","url":"https://mcp.example.invalid","typo":true}]}}`)); err == nil {
		t.Fatal("unknown MCP option accepted")
	}
}
