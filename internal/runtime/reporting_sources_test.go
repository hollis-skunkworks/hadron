package runtime

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/hollis-labs/libs/workflow/engine/graph"
	"github.com/hollis-labs/libs/workflow/engine/stepkind"
	"github.com/hollis-labs/libs/workflow/engine/values"
)

func TestReportingSourcesProjectBoundedRows(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Header.Get("Authorization") != "Bearer fixture" {
			t.Error("reporting read missed its credential")
		}
		switch r.URL.Path {
		case "/v1/rows/evt_github_activity":
			if r.URL.Query().Get("limit") == "1" {
				_, _ = w.Write([]byte(`{"rows":[],"truncated":true}`))
				return
			}
			const row = `{"source":"github:hollis-labs","event_type":"pull_request","action":"merged","observed_at":"2026-12-01T01:00:00Z","actor":"omit-me"}`
			switch r.URL.Query().Get("from") {
			case "2026-12-01T00:00:00Z", "2026-12-01T01:00:00Z":
				_, _ = w.Write([]byte(`{"rows":[` + row + `],"truncated":false}`))
			default:
				_, _ = w.Write([]byte(`{"rows":[],"truncated":false}`))
			}
		case "/v1/queries/q_llm_cost_daily":
			_, _ = w.Write([]byte(`{"rows":[{"day":"2026-12-01","source":"usage-monitor:events","events":2,"input_tokens":12,"output_tokens":8},{"day":"2026-12-01","source":"usage-monitor:events","events":1,"input_tokens":null,"output_tokens":null}],"truncated":false}`))
		case "/v1/queries/v_ingest_watermark":
			_, _ = w.Write([]byte(`{"rows":[{"table_name":"evt_github_activity","source":"github:hollis-projects","last_observed_at":"2026-12-01T17:34:00Z"}],"truncated":false}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	kinds, err := reportingKinds(&ReportingConfig{Port: uint16(server.Listener.Addr().(*net.TCPAddr).Port), SecretFile: "/test/reporting.key"}, func(context.Context, string) ([]byte, error) { return []byte("fixture"), nil })
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]stepkind.StepKind{}
	for _, k := range kinds {
		byName[k.Spec().Name] = k
	}
	run := func(t *testing.T, name string, raw map[string]any) (map[string]any, error) {
		t.Helper()
		inputs := values.ValueSet{}
		for k, v := range raw {
			value, err := values.NewInline(v, values.Metadata{Producer: values.Producer{Kind: "test", Reference: "reporting"}, MediaType: "application/json", Redaction: values.RedactionPrivate, Retention: values.RetentionRun})
			if err != nil {
				t.Fatal(err)
			}
			inputs[k] = value
		}
		kind := byName["openapi-reporting-"+name]
		if kind == nil {
			t.Fatal("missing reporting source kind", name)
		}
		result, err := kind.Execute(t.Context(), stepkind.PreparedInvocation{Invocation: stepkind.Invocation{Identity: stepkind.InvocationIdentity{RunID: "reporting-probe", NodeID: name, Attempt: 1}, Config: graph.Config{}, Inputs: inputs}})
		if err != nil {
			return nil, err
		}
		if len(result.Outputs) != 1 {
			t.Fatal("raw reporting fields exposed")
		}
		return result.Outputs["result"].Inline.(map[string]any), nil
	}
	github := map[string]any{"query.from": "2026-12-01T00:00:00Z", "query.to": "2026-12-02T00:00:00Z", "query.source-prefix": "github:hollis-labs", "query.limit": 3000}
	result, err := run(t, "github-day", github)
	if err != nil || result["prs_merged"] != json.Number("1") {
		t.Fatalf("inclusive-hour boundary was counted incorrectly: %v %v", result, err)
	}
	github["query.limit"] = 1
	if _, err := run(t, "github-day", github); err == nil || !strings.Contains(err.Error(), "reporting_source_incomplete") {
		t.Fatalf("truncated result accepted: %v", err)
	}
	result, err = run(t, "usage-day", map[string]any{"query.from": "2026-12-01", "query.to": "2026-12-01", "query.source-prefix": "usage-monitor:events", "query.limit": 1000})
	if err != nil || result["events"] != json.Number("3") || result["known_input_tokens"] != json.Number("12") || result["input_tokens_rows_reported"] != json.Number("1") {
		t.Fatalf("usage coverage lost: %v %v", result, err)
	}
	result, err = run(t, "github-watermark", map[string]any{"query.source-prefix": "github:", "query.limit": 10})
	if err != nil || result["github:hollis-projects"] != "2026-12-01" {
		t.Fatalf("watermark date missing: %v %v", result, err)
	}
}
