package runtime

import (
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"

	"github.com/hollis-labs/hadron/internal/appworkflow"
	"github.com/hollis-labs/libs/workflow/engine/adapters/generatedapi"
	"github.com/hollis-labs/libs/workflow/engine/authoring"
	"github.com/hollis-labs/libs/workflow/engine/graph"
	"github.com/hollis-labs/libs/workflow/engine/stepkind"
	"github.com/hollis-labs/libs/workflow/engine/values"
)

func TestReportingOperationsBindRuntimeInputs(t *testing.T) {
	seen := make(chan string, 2)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer reporting-test" {
			t.Error("missing bearer credential")
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.Method {
		case http.MethodGet:
			if r.URL.Path != "/v1/rows/snap_daily_source" || r.URL.Query().Get("limit") != "42" || r.URL.Query().Get("source_prefix") != "hadron:" {
				t.Errorf("unexpected read request: %s", r.URL)
			}
		case http.MethodPost:
			var body struct {
				RunID  string                     `json:"run_id"`
				DryRun bool                       `json:"dry_run"`
				Rows   []struct{ Subject string } `json:"rows"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil || r.URL.Path != "/v1/ingest/snap_daily_source" ||
				body.RunID != "capture-42" || !body.DryRun || len(body.Rows) != 1 || body.Rows[0].Subject != "github:test" {
				t.Errorf("unexpected ingest: %+v (%v)", body, err)
			}
		}
		seen <- r.Method
		_, _ = w.Write([]byte(`{"count":1}`))
	}))
	t.Cleanup(server.Close)
	endpoint, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	_, portText, err := net.SplitHostPort(endpoint.Host)
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.ParseUint(portText, 10, 16)
	if err != nil {
		t.Fatal(err)
	}
	config := &ReportingConfig{Port: uint16(port), SecretFile: "/test/reporting.key"}
	kinds, err := reportingKinds(config, func(_ context.Context, ref string) ([]byte, error) {
		if ref != "file:///test/reporting.key" {
			t.Errorf("unexpected credential reference: %s", ref)
		}
		return []byte("reporting-test"), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	metadata := values.Metadata{
		Producer:  values.Producer{Kind: "test", Reference: "reporting"},
		MediaType: "application/json", Redaction: values.RedactionPrivate, Retention: values.RetentionRun,
	}
	inline := func(data any) values.Value {
		t.Helper()
		value, err := values.NewInline(data, metadata)
		if err != nil {
			t.Fatal(err)
		}
		return value
	}
	secretMetadata := metadata
	secretMetadata.Redaction = values.RedactionSecret
	credential, err := values.NewSecretRef(reportingCredential, secretMetadata)
	if err != nil {
		t.Fatal(err)
	}
	for _, kind := range kinds {
		op := kind.(*generatedapi.Kind).Description()
		t.Run(op.OperationID, func(t *testing.T) {
			inputs := values.ValueSet{"path.table": inline("snap_daily_source"), "credential.bearer": credential}
			key := ""
			if op.Method == http.MethodPost {
				inputs["body"] = inline(map[string]any{"run_id": "capture-42", "dry_run": true, "rows": []any{map[string]any{"subject": "github:test"}}})
				key = "capture-42"
			} else {
				inputs["query.limit"] = inline(42)
				inputs["query.source-prefix"] = inline("hadron:")
			}
			if err := values.ValidateValueSetSchema(op.InputSchema, inputs); err != nil {
				t.Fatalf("inputs: %v; schema: %#v", err, op.InputSchema)
			}
			result, err := kind.Execute(t.Context(), stepkind.PreparedInvocation{Invocation: stepkind.Invocation{
				Identity: stepkind.InvocationIdentity{RunID: "capture-42", NodeID: "reporting", Attempt: 1},
				Inputs:   inputs, Config: graph.Config{}, IdempotencyKey: key,
			}})
			if err != nil || result.Outcome != stepkind.StepCompleted {
				t.Fatalf("operation failed: %v", err)
			}
			if method := <-seen; method != op.Method {
				t.Fatalf("operation used %s, want %s", method, op.Method)
			}
		})
	}
}

func TestReportingWorkflowAuthoring(t *testing.T) {
	rt, _, _ := newTestRuntimeWith(t, func(config *Config) {
		config.Reporting = &ReportingConfig{Port: 8996, SecretFile: "/test/reporting.key"}
	}, WithSecretResolver(func(context.Context, string) ([]byte, error) {
		t.Fatal("validation should not resolve credentials")
		return nil, nil
	}))
	source := `workflow:
  id: reporting-ingest
  namespace: snapshots
  version: v1
inputs:
  - {name: body, type: object, required: true}
  - {name: table, type: string, required: true}
  - {name: credential, type: secret_ref, required: true}
steps:
  - id: ingest
    kind: openapi-reporting-ingest-rows
    config: {}
    effects: [read, materialize, mutate, destructive]
    with:
      body: inputs.body
      path.table: inputs.table
      credential.bearer: inputs.credential
    retry:
      attempts: 3
      on: [temporary]
      idempotency_key: "inputs.body.run_id + ':' + inputs.table"
`
	raw, err := json.Marshal(authoring.Envelope{
		SchemaID: authoring.EnvelopeSchemaID, SchemaVersion: authoring.EnvelopeSchemaVersion,
		MaterialSchemaID: authoring.WorkflowSourceSchemaID, MaterialSchemaVersion: authoring.WorkflowSourceSchemaVersion,
		Format: authoring.FormatWorkflowSource, Source: source,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, err := appworkflow.WithAuthenticatedIdentity(t.Context(), localWorkflowIdentity())
	if err != nil {
		t.Fatal(err)
	}
	result, err := rt.Lifecycle().ValidateWorkflowDraft(ctx, appworkflow.ValidateWorkflowDraftRequest{
		Draft: appworkflow.WorkflowDraft{Envelope: raw, ID: "reporting-ingest", Version: "v1", Namespace: "snapshots"},
	})
	if err != nil || result.Plan == nil {
		t.Fatalf("validate reporting workflow: %+v (%v)", result.Diagnostics, err)
	}
}
