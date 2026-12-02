package runtime

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/netip"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/hollis-labs/libs/workflow/engine/adapters/generatedapi"
	httpadapter "github.com/hollis-labs/libs/workflow/engine/adapters/http"
	"github.com/hollis-labs/libs/workflow/engine/graph"
	"github.com/hollis-labs/libs/workflow/engine/stepkind"
	"github.com/hollis-labs/libs/workflow/engine/values"
)

//go:embed pilot_sources.openapi.yaml
var pilotOpenAPI string

const pilotSourceCapability = "reporting.sources"

type PilotSourceConfig struct {
	GitHubRef string `json:"github_ref"`
	ExoPort   uint16 `json:"exo_port"`
	ExoFile   string `json:"exo_file"`
	UsagePort uint16 `json:"usage_port"`
	UsageFile string `json:"usage_file"`
}

type pilotReadPolicy struct {
	host, scheme, path string
	port               uint16
}

func (p pilotReadPolicy) allows(method, scheme, host, path string, port uint16) bool {
	return method == http.MethodGet && scheme == p.scheme && host == p.host && path == p.path && port == p.port
}

func (p pilotReadPolicy) DescribeRequest(_ context.Context, req httpadapter.RequestDeclaration) (httpadapter.PolicyDescription, error) {
	if !p.allows(req.Method, req.Scheme, req.Host, req.Path, req.Port) {
		return httpadapter.PolicyDescription{}, httpadapter.ErrPolicyDenied
	}
	return httpadapter.PolicyDescription{Trusted: true, Effects: graph.EffectSet{graph.EffectRead}, Idempotency: graph.IdempotencyIntrinsic, RetrySafety: stepkind.RetrySafe}, nil
}

func (p pilotReadPolicy) AuthorizeDestination(_ context.Context, req httpadapter.DestinationRequest) (httpadapter.DestinationAuthorization, error) {
	address := req.Address.Unmap()
	allowed := address == netip.AddrFrom4([4]byte{127, 0, 0, 1})
	if p.scheme == "https" {
		allowed = address.IsGlobalUnicast() && !address.IsPrivate()
	}
	if req.Hop != 0 || !allowed || !p.allows(req.Method, req.Scheme, req.Host, req.Path, req.Port) {
		return httpadapter.DestinationAuthorization{}, httpadapter.ErrPolicyDenied
	}
	return httpadapter.DestinationAuthorization{}, nil
}

type pilotReadKind struct {
	reportingKind
	source   string
	allPages bool
}

var mergedPRQuery = regexp.MustCompile(`^org:(hollis-labs|hollis-skunkworks|hollis-projects) is:pr is:merged merged:[0-9]{4}-[0-9]{2}-[0-9]{2}$`)

func (k pilotReadKind) Spec() stepkind.StepKindSpec {
	spec := k.reportingKind.Spec()
	spec.RequiredCapabilities = []string{pilotSourceCapability}
	if k.allPages {
		spec.Name = "openapi-pilot-exo-day"
		properties := spec.InputSchema["properties"].(map[string]any)
		delete(properties, "query.before")
		delete(properties, "query.limit")
		required := spec.InputSchema["required"].([]any)
		spec.InputSchema["required"] = slices.DeleteFunc(required, func(name any) bool { return name == "query.limit" })
	}
	spec.OutputSchema = graph.Schema{
		"type": "object", "additionalProperties": false,
		"required": []any{"result"}, "properties": map[string]any{"result": map[string]any{"type": "object"}},
	}
	return spec
}

func (k pilotReadKind) Execute(ctx context.Context, prepared stepkind.PreparedInvocation) (stepkind.StepResult, error) {
	if k.source == "github" {
		query, _ := prepared.Invocation.Inputs["query.q"].Inline.(string)
		if !mergedPRQuery.MatchString(query) {
			return stepkind.StepResult{}, &stepkind.ExecutionError{Code: "pilot_query_invalid", Message: "GitHub query must select one pilot organization and UTC date", Classification: stepkind.RetryPermanent}
		}
	} else {
		since, _ := prepared.Invocation.Inputs["query.since"].Inline.(string)
		until, _ := prepared.Invocation.Inputs["query.until"].Inline.(string)
		start, startErr := time.Parse("2006-01-02T00:00:00Z", since)
		end, endErr := time.Parse("2006-01-02T00:00:00Z", until)
		if startErr != nil || endErr != nil || end.Sub(start) != 24*time.Hour {
			return stepkind.StepResult{}, &stepkind.ExecutionError{Code: "pilot_query_invalid", Message: "source window must be one UTC calendar day", Classification: stepkind.RetryPermanent}
		}
	}
	var result stepkind.StepResult
	var resultBody map[string]any
	var err error
	if k.allPages {
		resultBody, err = k.readExoDay(ctx, prepared)
		result.Outcome = stepkind.StepCompleted
	} else {
		result, err = k.reportingKind.Execute(ctx, prepared)
		if err == nil {
			body, ok := result.Outputs[httpadapter.OutputBodyJSON].Inline.(map[string]any)
			if !ok {
				return stepkind.StepResult{}, pilotResponseError()
			}
			resultBody, err = pilotResult(k.source, body)
		}
	}
	if err != nil {
		return stepkind.StepResult{}, err
	}
	output, err := values.NewInline(resultBody, values.Metadata{
		Producer:  values.Producer{Kind: "pilot-source", Reference: prepared.Invocation.Identity.NodeID, Output: "result"},
		MediaType: "application/json", Redaction: values.RedactionPrivate, Retention: values.RetentionRun,
	})
	if err != nil {
		return stepkind.StepResult{}, err
	}
	result.Outputs = values.ValueSet{"result": output}
	return result, nil
}

// Fetch serial pages with the upstream cursor and keep only aggregate counts.
// Any page error or a non-advancing cursor fails the entire UTC-day sample.
func (k pilotReadKind) readExoDay(ctx context.Context, prepared stepkind.PreparedInvocation) (map[string]any, error) {
	const maxPages = 20
	const pageSize = 100
	metadata := values.Metadata{
		Producer:  values.Producer{Kind: "pilot-source", Reference: prepared.Invocation.Identity.NodeID},
		MediaType: "application/json", Redaction: values.RedactionPrivate, Retention: values.RetentionRun,
	}
	limit, err := values.NewInline(pageSize, metadata)
	if err != nil {
		return nil, err
	}
	inputs := maps.Clone(prepared.Invocation.Inputs)
	inputs["query.limit"] = limit
	prepared.Invocation.Inputs = inputs
	var lastCursor int64
	total := 0
	for page := 1; page <= maxPages; page++ {
		result, err := k.reportingKind.Execute(ctx, prepared)
		if err != nil {
			return nil, err
		}
		body, ok := result.Outputs[httpadapter.OutputBodyJSON].Inline.(map[string]any)
		if !ok {
			return nil, pilotResponseError()
		}
		entries, ok := body["entries"].([]any)
		if !ok || len(entries) > pageSize {
			return nil, pilotResponseError()
		}
		total += len(entries)
		if body["next"] == nil {
			return map[string]any{"events": total, "pages": page}, nil
		}
		next, ok := body["next"].(json.Number)
		if !ok {
			return nil, pilotResponseError()
		}
		cursor, err := next.Int64()
		if err != nil || cursor <= 0 || len(entries) == 0 || (page > 1 && cursor >= lastCursor) {
			return nil, pilotResponseError()
		}
		lastCursor = cursor
		value, err := values.NewInline(next, metadata)
		if err != nil {
			return nil, err
		}
		inputs["query.before"] = value
	}
	return nil, pilotResponseError()
}

func pilotResult(source string, body map[string]any) (map[string]any, error) {
	switch source {
	case "github":
		incomplete, ok := body["incomplete_results"].(bool)
		count, countOK := body["total_count"].(json.Number)
		if !ok || incomplete || !countOK {
			return nil, pilotResponseError()
		}
		return map[string]any{"prs_merged": count}, nil
	case "exo":
		rows, ok := body["entries"].([]any)
		if !ok {
			return nil, pilotResponseError()
		}
		counts := map[string]any{}
		for _, raw := range rows {
			entry, ok := raw.(map[string]any)
			kind, _ := entry["kind"].(string)
			if !ok || kind == "" {
				return nil, pilotResponseError()
			}
			count, _ := counts[kind].(int)
			counts[kind] = count + 1
		}
		page := map[string]any{"event_counts": counts}
		if next := body["next"]; next != nil {
			if _, ok := next.(json.Number); !ok {
				return nil, pilotResponseError()
			}
			page["next"] = next
		}
		return page, nil
	case "usage":
		rows, ok := body["totals"].([]any)
		if !ok {
			return nil, pilotResponseError()
		}
		metrics := make([]any, 0, len(rows))
		for _, raw := range rows {
			entry, ok := raw.(map[string]any)
			if !ok || entry["account_id"] == nil {
				return nil, pilotResponseError()
			}
			metrics = append(metrics, map[string]any{
				"account_id": entry["account_id"], "events": entry["events"],
				"known_tokens": entry["known_tokens"], "known_cost_usd": entry["known_cost_usd"],
				"unpriced_events": entry["unpriced_events"], "partial_events": entry["partial_events"],
			})
		}
		return map[string]any{"totals": metrics}, nil
	default:
		return nil, pilotResponseError()
	}
}

func pilotResponseError() error {
	return &stepkind.ExecutionError{Code: "pilot_response_incomplete", Message: "source response is incomplete or has an unexpected shape", Classification: stepkind.RetryPermanent}
}

func pilotSourceKinds(config *PilotSourceConfig, resolve func(context.Context, string) ([]byte, error)) ([]stepkind.StepKind, error) {
	if config == nil {
		return nil, nil
	}
	if resolve == nil || !strings.HasPrefix(config.GitHubRef, "helper://") || config.ExoPort == 0 || config.UsagePort == 0 ||
		!filepath.IsAbs(config.ExoFile) || !filepath.IsAbs(config.UsageFile) {
		return nil, fmt.Errorf("hadron.pilot_sources requires a GitHub helper reference, local ports, and absolute credential files")
	}
	services := []struct {
		name, origin, path, ref string
		policy                  pilotReadPolicy
	}{
		{"github", "https://api.github.com", "/search/issues", config.GitHubRef,
			pilotReadPolicy{host: "api.github.com", scheme: "https", port: 443}},
		{"exo", fmt.Sprintf("http://127.0.0.1:%d", config.ExoPort), "/api/m/exo/activity", "file://" + config.ExoFile,
			pilotReadPolicy{host: "127.0.0.1", scheme: "http", port: config.ExoPort}},
		{"usage", fmt.Sprintf("http://127.0.0.1:%d", config.UsagePort), "/api/usage-monitor/v1/summary", "file://" + config.UsageFile,
			pilotReadPolicy{host: "127.0.0.1", scheme: "http", port: config.UsagePort}},
	}
	var kinds []stepkind.StepKind
	for _, service := range services {
		service.policy.path = service.path
		ref := values.SecretRef("secret://hadron/pilot-" + service.name)
		adapter, err := httpadapter.New(httpadapter.Options{
			Policy: service.policy,
			Secrets: values.SecretResolverFunc(func(ctx context.Context, requested values.SecretRef) (*values.ResolvedSecret, error) {
				if requested != ref {
					return nil, fmt.Errorf("unknown pilot source credential")
				}
				material, err := resolve(ctx, service.ref)
				if err != nil {
					return nil, err
				}
				defer clear(material)
				return values.NewResolvedSecret(ref, material)
			}),
		})
		if err != nil {
			return nil, err
		}
		family, err := generatedapi.GenerateOpenAPI(context.Background(), []byte(strings.Replace(pilotOpenAPI, "PILOT_ORIGIN", service.origin, 1)+pilotSpecs[service.name]), generatedapi.Options{Namespace: "pilot-" + service.name, HTTP: adapter})
		if err != nil {
			return nil, fmt.Errorf("pilot source %s: %w", service.name, err)
		}
		credential, err := values.NewSecretRef(ref, values.Metadata{Producer: values.Producer{Kind: "hadron", Reference: "pilot-source"}, MediaType: "application/json", Redaction: values.RedactionSecret, Retention: values.RetentionRun})
		if err != nil {
			return nil, err
		}
		for _, kind := range family.Kinds() {
			operation := pilotReadKind{reportingKind: reportingKind{Kind: kind.(*generatedapi.Kind), credential: credential}, source: service.name}
			kinds = append(kinds, operation)
			if service.name == "exo" {
				operation.allPages = true
				kinds = append(kinds, operation)
			}
		}
	}
	return kinds, nil
}

var pilotSpecs = map[string]string{
	"github": `  /search/issues:
    get:
      operationId: read
      parameters:
        - {name: q, in: query, required: true, schema: {type: string}}
        - {name: per_page, in: query, required: true, schema: {type: integer, enum: [1]}}
      responses:
        "200":
          description: GitHub search result
          content:
            application/json:
              schema: {type: object}
`,
	"exo": `  /api/m/exo/activity:
    get:
      operationId: read
      parameters:
        - {name: since, in: query, required: true, schema: {type: string}}
        - {name: until, in: query, required: true, schema: {type: string}}
        - {name: limit, in: query, required: true, schema: {type: integer, minimum: 1, maximum: 500}}
        - {name: before, in: query, schema: {type: integer, minimum: 1}}
      responses:
        "200":
          description: Exo activity page
          content:
            application/json:
              schema: {type: object}
`,
	"usage": `  /api/usage-monitor/v1/summary:
    get:
      operationId: read
      parameters:
        - {name: since, in: query, required: true, schema: {type: string}}
        - {name: until, in: query, required: true, schema: {type: string}}
      responses:
        "200":
          description: Usage totals
          content:
            application/json:
              schema: {type: object}
`,
}
