package runtime

import (
	"context"
	"encoding/json"
	"maps"
	"math"
	"slices"
	"time"

	httpadapter "github.com/hollis-labs/libs/workflow/engine/adapters/http"
	"github.com/hollis-labs/libs/workflow/engine/graph"
	"github.com/hollis-labs/libs/workflow/engine/stepkind"
	"github.com/hollis-labs/libs/workflow/engine/values"
)

type reportingSourceKind struct{ reportingKind }

func (k reportingSourceKind) Spec() stepkind.StepKindSpec {
	spec := k.reportingKind.Spec()
	spec.OutputSchema = graph.Schema{
		"type": "object", "additionalProperties": false, "required": []any{"result"},
		"properties": map[string]any{"result": map[string]any{"type": "object"}},
	}
	return spec
}

func (k reportingSourceKind) Execute(ctx context.Context, prepared stepkind.PreparedInvocation) (stepkind.StepResult, error) {
	var output map[string]any
	var err error
	switch k.Description().OperationID {
	case "github_day":
		output, err = k.githubDay(ctx, prepared)
	case "usage_day":
		output, err = k.usageDay(ctx, prepared)
	case "github_watermark":
		output, err = k.githubWatermark(ctx, prepared)
	}
	if err != nil {
		return stepkind.StepResult{}, err
	}
	value, err := values.NewInline(output, reportingSourceMetadata(prepared))
	if err != nil {
		return stepkind.StepResult{}, err
	}
	return stepkind.StepResult{Outcome: stepkind.StepCompleted, Outputs: values.ValueSet{"result": value}}, nil
}

func reportingSourceMetadata(prepared stepkind.PreparedInvocation) values.Metadata {
	return values.Metadata{
		Producer:  values.Producer{Kind: "reporting-source", Reference: prepared.Invocation.Identity.NodeID, Output: "result"},
		MediaType: "application/json", Redaction: values.RedactionPrivate, Retention: values.RetentionRun,
	}
}

func (k reportingSourceKind) rows(ctx context.Context, prepared stepkind.PreparedInvocation) ([]any, error) {
	response, err := k.reportingKind.Execute(ctx, prepared)
	if err != nil {
		return nil, err
	}
	body, ok := response.Outputs[httpadapter.OutputBodyJSON].Inline.(map[string]any)
	if !ok {
		return nil, reportingSourceError()
	}
	rows, rowsOK := body["rows"].([]any)
	truncated, truncationOK := body["truncated"].(bool)
	if !rowsOK || !truncationOK || truncated {
		return nil, reportingSourceError()
	}
	return rows, nil
}

// GitHub event payloads exceed the adapter's inline limit for a full day.
// Read bounded hourly windows and apply a half-open window to each response
// because reporting's timestamp upper bound is inclusive.
func (k reportingSourceKind) githubDay(ctx context.Context, prepared stepkind.PreparedInvocation) (map[string]any, error) {
	inputs := maps.Clone(prepared.Invocation.Inputs)
	prepared.Invocation.Inputs = inputs
	from, _ := inputs["query.from"].Inline.(string)
	to, _ := inputs["query.to"].Inline.(string)
	source, _ := inputs["query.source-prefix"].Inline.(string)
	start, startErr := time.Parse("2006-01-02T00:00:00Z", from)
	end, endErr := time.Parse("2006-01-02T00:00:00Z", to)
	if startErr != nil || endErr != nil || end.Sub(start) != 24*time.Hour || !pilotGitHubSource(source) {
		return nil, reportingSourceError()
	}
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	metadata := reportingSourceMetadata(prepared)
	commits, merged := 0, 0
	for lower := start; lower.Before(end); lower = lower.Add(time.Hour) {
		upper := lower.Add(time.Hour)
		for name, stamp := range map[string]time.Time{"query.from": lower, "query.to": upper} {
			value, err := values.NewInline(stamp.Format(time.RFC3339), metadata)
			if err != nil {
				return nil, err
			}
			inputs[name] = value
		}
		rows, err := k.rows(ctx, prepared)
		if err != nil {
			return nil, err
		}
		for _, raw := range rows {
			row, ok := raw.(map[string]any)
			observed, _ := row["observed_at"].(string)
			at, err := time.Parse(time.RFC3339Nano, observed)
			if !ok || err != nil || row["source"] != source || at.Before(lower) || at.After(upper) {
				return nil, reportingSourceError()
			}
			if at.Equal(upper) {
				continue
			}
			switch row["event_type"] {
			case "commit":
				commits++
			case "pull_request":
				if row["action"] == "merged" {
					merged++
				}
			}
		}
	}
	return map[string]any{"commits": commits, "prs_merged": merged}, nil
}

func (k reportingSourceKind) usageDay(ctx context.Context, prepared stepkind.PreparedInvocation) (map[string]any, error) {
	inputs := prepared.Invocation.Inputs
	from, _ := inputs["query.from"].Inline.(string)
	to, _ := inputs["query.to"].Inline.(string)
	_, err := time.Parse(time.DateOnly, from)
	if err != nil || from != to {
		return nil, reportingSourceError()
	}
	rows, err := k.rows(ctx, prepared)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, reportingSourceError()
	}
	totals := map[string]int64{}
	known := map[string]int{}
	for _, raw := range rows {
		row, ok := raw.(map[string]any)
		if !ok || row["day"] != from || row["source"] != "usage-monitor:events" {
			return nil, reportingSourceError()
		}
		for _, field := range []string{"events", "input_tokens", "output_tokens"} {
			if row[field] == nil && field != "events" {
				continue
			}
			value, ok := row[field].(json.Number)
			if !ok {
				return nil, reportingSourceError()
			}
			number, err := value.Int64()
			if err != nil || number < 0 || totals[field] > math.MaxInt64-number {
				return nil, reportingSourceError()
			}
			totals[field] += number
			known[field]++
		}
	}
	result := map[string]any{"events": totals["events"], "aggregate_rows": len(rows)}
	for _, field := range []string{"input_tokens", "output_tokens"} {
		if known[field] > 0 {
			result["known_"+field] = totals[field]
			result[field+"_rows_reported"] = known[field]
		}
	}
	return result, nil
}

func (k reportingSourceKind) githubWatermark(ctx context.Context, prepared stepkind.PreparedInvocation) (map[string]any, error) {
	rows, err := k.rows(ctx, prepared)
	if err != nil {
		return nil, err
	}
	watermarks := make(map[string]any)
	for _, raw := range rows {
		row, ok := raw.(map[string]any)
		source, _ := row["source"].(string)
		if !ok {
			return nil, reportingSourceError()
		}
		if row["table_name"] != "evt_github_activity" || !pilotGitHubSource(source) {
			continue
		}
		observed, _ := row["last_observed_at"].(string)
		at, err := time.Parse(time.RFC3339Nano, observed)
		if err != nil || watermarks[source] != nil {
			return nil, reportingSourceError()
		}
		watermarks[source] = at.UTC().Format(time.DateOnly)
	}
	return watermarks, nil
}

func pilotGitHubSource(source string) bool {
	return slices.Contains([]string{"github:hollis-labs", "github:hollis-skunkworks", "github:hollis-projects"}, source)
}

func reportingSourceError() error {
	return &stepkind.ExecutionError{
		Code: "reporting_source_incomplete", Message: "reporting source has invalid bounds, incomplete rows, or an unexpected result shape",
		Classification: stepkind.RetryPermanent,
	}
}
