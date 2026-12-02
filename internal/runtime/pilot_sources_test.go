package runtime

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/hollis-labs/hadron/internal/appworkflow"

	"github.com/hollis-labs/libs/workflow/engine/graph"
	workflowruntime "github.com/hollis-labs/libs/workflow/engine/runtime"
	"github.com/hollis-labs/libs/workflow/engine/stepkind"
	"github.com/hollis-labs/libs/workflow/engine/values"
)

func TestPilotSourceOperationsProjectLiveResponses(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Header.Get("Authorization") != "Bearer source-test" || r.URL.Query().Get("since") != "2026-11-30T00:00:00Z" {
			t.Error("source request missed its host credential or UTC window")
		}
		switch r.URL.Path {
		case "/api/m/exo/activity":
			if r.URL.Query().Get("before") == "42" {
				_, _ = w.Write([]byte(`{"entries":[{"kind":"task.created"},{"kind":"task.completed"}]}`))
				return
			}
			_, _ = w.Write([]byte(`{"entries":[{"kind":"task.completed","title":"omit this","data":{"private":"omit this"}}],"next":42}`))
		case "/api/usage-monitor/v1/summary":
			_, _ = w.Write([]byte(`{"totals":[{"account_id":"sample","events":1,"known_tokens":20,"known_cost_usd":1.02,"partial_events":0,"unpriced_events":0,"model":"omit this"}]}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)
	port := uint16(server.Listener.Addr().(*net.TCPAddr).Port)
	config := &PilotSourceConfig{
		GitHubRef: "helper://test/github/token", ExoPort: port, ExoFile: "/test/exo.key",
		UsagePort: port, UsageFile: "/test/usage.key",
	}
	resolve := func(context.Context, string) ([]byte, error) { return []byte("source-test"), nil }
	kinds, err := pilotSourceKinds(config, resolve)
	if err != nil || len(kinds) != 4 {
		t.Fatalf("compose pilot sources: %d kinds, %v", len(kinds), err)
	}
	inline := func(input any) values.Value {
		t.Helper()
		v, err := values.NewInline(input, values.Metadata{
			Producer: values.Producer{Kind: "test", Reference: "source"}, MediaType: "application/json",
			Redaction: values.RedactionPrivate, Retention: values.RetentionRun,
		})
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	for _, raw := range kinds {
		kind := raw.(pilotReadKind)
		t.Run(kind.Spec().Name, func(t *testing.T) {
			inputs := values.ValueSet{
				"query.since": inline("2026-11-30T00:00:00Z"),
				"query.until": inline("2026-12-01T00:00:00Z"),
			}
			switch kind.source {
			case "github":
				if _, err := pilotResult("github", map[string]any{"incomplete_results": true}); err == nil {
					t.Fatal("accepted incomplete GitHub search")
				}
				out, err := pilotResult("github", map[string]any{"total_count": json.Number("0"), "incomplete_results": false, "items": []any{"omit"}})
				if err != nil || len(out) != 1 || out["prs_merged"] != json.Number("0") {
					t.Fatalf("complete zero response was not projected: %#v, %v", out, err)
				}
				return
			case "exo":
				if !kind.allPages {
					inputs["query.limit"] = inline(1)
				}
			}
			result, err := kind.Execute(t.Context(), stepkind.PreparedInvocation{Invocation: stepkind.Invocation{
				Identity: stepkind.InvocationIdentity{RunID: "source-test", NodeID: "read", Attempt: 1},
				Config:   graph.Config{}, Inputs: inputs,
			}})
			if err != nil || len(result.Outputs) != 1 {
				t.Fatalf("read failed or returned raw outputs: %v", err)
			}
			out := result.Outputs["result"].Inline.(map[string]any)
			if kind.allPages && (out["events"] != json.Number("3") || out["pages"] != json.Number("2")) {
				t.Fatalf("wrong paginated Exo totals: %#v", out)
			}
			if kind.source == "exo" && !kind.allPages && (out["next"] == nil || out["entries"] != nil) {
				t.Fatalf("cursor missing or raw entries leaked: %#v", out)
			}
			if kind.source == "usage" && out["totals"].([]any)[0].(map[string]any)["model"] != nil {
				t.Fatalf("unneeded model dimension leaked: %#v", out)
			}
		})
	}
	t.Run("workflow admission and execution", func(t *testing.T) {
		rt, cfg, _ := newTestRuntimeWith(t, func(c *Config) { c.PilotSources = config }, WithSecretResolver(resolve))
		const file = "pilot-usage.workflow.yaml"
		const source = `workflow: {id: pilot-usage, version: v1}
inputs:
  - {name: since, type: string, required: true}
  - {name: until, type: string, required: true}
steps:
  - id: read
    kind: openapi-pilot-usage-read
    kind_version: v1
    config: {}
    effects: [read]
    with:
      query.since: inputs.since
      query.until: inputs.until
outputs:
  result:
    type: object
    value: steps.read.outputs.result
`
		if err := os.WriteFile(filepath.Join(cfg.SourceRoot(), file), []byte(source), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := rt.Start(t.Context()); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = rt.Shutdown(context.Background()) })
		ctx := localCtx(t.Context())
		identity := appworkflow.IdentityRequest{SourceAuthority: "http"}
		started, err := rt.Operations().RunWorkflow(ctx, appworkflow.RunWorkflowRequest{
			RunID: "pilot-usage", IdempotencyKey: "pilot-usage", Identity: identity,
			Definition: graph.DefinitionRef{Kind: appworkflow.DefinitionKindFile, ID: "pilot-usage", Locator: file, Version: "v1"},
			Inputs:     map[string]any{"since": "2026-11-30T00:00:00Z", "until": "2026-12-01T00:00:00Z"},
		})
		if err != nil || started.Run == nil {
			t.Fatalf("usage start: %+v, %v", started.Diagnostics, err)
		}
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			got, err := rt.Operations().InspectWorkflowRun(ctx, appworkflow.InspectWorkflowRunRequest{RunID: "pilot-usage", Identity: identity})
			if err != nil {
				t.Fatal(err)
			}
			if got.Run.Status == workflowruntime.RunSucceeded {
				return
			}
			if got.Run.Status == workflowruntime.RunFailed {
				t.Fatal("usage workflow failed")
			}
			time.Sleep(25 * time.Millisecond)
		}
		t.Fatal("usage workflow did not finish")
	})
}
