package runtime

import (
	"context"
	_ "embed"
	"fmt"
	"maps"
	"net/http"
	"net/netip"
	"path/filepath"
	"slices"
	"strings"

	"github.com/hollis-labs/libs/workflow/engine/adapters/generatedapi"
	httpadapter "github.com/hollis-labs/libs/workflow/engine/adapters/http"
	"github.com/hollis-labs/libs/workflow/engine/graph"
	"github.com/hollis-labs/libs/workflow/engine/stepkind"
	"github.com/hollis-labs/libs/workflow/engine/values"
)

//go:embed reporting.openapi.yaml
var reportingOpenAPI string

const (
	reportingCredential      = "secret://hadron/reporting"
	reportingCredentialInput = "credential.bearer"
	reportingCapability      = "reporting.snapshots"
)

type reportingKind struct {
	*generatedapi.Kind
	credential values.Value
}

func (k reportingKind) Spec() stepkind.StepKindSpec {
	spec := k.Kind.Spec()
	spec.Version = "v1"
	delete(spec.InputSchema["properties"].(map[string]any), reportingCredentialInput)
	required := spec.InputSchema["required"].([]any)
	spec.InputSchema["required"] = slices.DeleteFunc(required, func(name any) bool {
		return name == reportingCredentialInput
	})
	spec.RequiredCapabilities = []string{reportingCapability}
	return spec
}

func (k reportingKind) Execute(ctx context.Context, prepared stepkind.PreparedInvocation) (stepkind.StepResult, error) {
	inputs := make(values.ValueSet, len(prepared.Invocation.Inputs)+1)
	maps.Copy(inputs, prepared.Invocation.Inputs)
	inputs[reportingCredentialInput] = k.credential
	prepared.Invocation.Inputs = inputs
	return k.Kind.Execute(ctx, prepared)
}

type ReportingConfig struct {
	Port       uint16 `json:"port"`
	SecretFile string `json:"secret_file"`
}

type reportingPolicy struct{ port uint16 }

func (p reportingPolicy) allows(method, scheme, host, path string, port uint16) bool {
	if scheme != "http" || host != "127.0.0.1" || port != p.port {
		return false
	}
	switch method {
	case http.MethodGet:
		switch path {
		case "/v1/rows/snap_daily_source", "/v1/rows/snap_run", "/v1/rows/evt_github_activity",
			"/v1/queries/q_llm_cost_daily", "/v1/queries/v_ingest_watermark":
			return true
		}
		return false
	case http.MethodPost:
		return path == "/v1/ingest/snap_daily_source" || path == "/v1/ingest/snap_run"
	default:
		return false
	}
}

func (p reportingPolicy) DescribeRequest(_ context.Context, req httpadapter.RequestDeclaration) (httpadapter.PolicyDescription, error) {
	if !p.allows(req.Method, req.Scheme, req.Host, req.Path, req.Port) {
		return httpadapter.PolicyDescription{}, httpadapter.ErrPolicyDenied
	}
	if req.Method == http.MethodGet {
		return httpadapter.PolicyDescription{
			Trusted: true, Effects: graph.EffectSet{graph.EffectRead},
			Idempotency: graph.IdempotencyIntrinsic, RetrySafety: stepkind.RetrySafe,
		}, nil
	}
	return httpadapter.PolicyDescription{}, nil
}

func (p reportingPolicy) AuthorizeDestination(_ context.Context, req httpadapter.DestinationRequest) (httpadapter.DestinationAuthorization, error) {
	if req.Hop != 0 || req.Address != netip.AddrFrom4([4]byte{127, 0, 0, 1}) ||
		!p.allows(req.Method, req.Scheme, req.Host, req.Path, req.Port) {
		return httpadapter.DestinationAuthorization{}, httpadapter.ErrPolicyDenied
	}
	return httpadapter.DestinationAuthorization{}, nil
}

func reportingKinds(config *ReportingConfig, resolve func(context.Context, string) ([]byte, error)) ([]stepkind.StepKind, error) {
	if config == nil {
		return nil, nil
	}
	if config.Port == 0 || !filepath.IsAbs(config.SecretFile) {
		return nil, fmt.Errorf("hadron.reporting requires a port and an absolute secret_file")
	}
	if resolve == nil {
		return nil, fmt.Errorf("hadron.reporting requires a secret resolver")
	}
	adapter, err := httpadapter.New(httpadapter.Options{
		Policy: reportingPolicy{port: config.Port},
		Secrets: values.SecretResolverFunc(func(ctx context.Context, ref values.SecretRef) (*values.ResolvedSecret, error) {
			if ref != reportingCredential {
				return nil, fmt.Errorf("unknown reporting credential")
			}
			material, err := resolve(ctx, "file://"+config.SecretFile)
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
	source := strings.Replace(reportingOpenAPI, "http://127.0.0.1:1", fmt.Sprintf("http://127.0.0.1:%d", config.Port), 1)
	family, err := generatedapi.GenerateOpenAPI(context.Background(), []byte(source), generatedapi.Options{Namespace: "reporting", HTTP: adapter})
	if err != nil {
		return nil, err
	}
	credential, err := values.NewSecretRef(reportingCredential, values.Metadata{
		Producer:  values.Producer{Kind: "hadron", Reference: "reporting"},
		MediaType: "application/json", Redaction: values.RedactionSecret, Retention: values.RetentionRun,
	})
	if err != nil {
		return nil, err
	}
	kinds := family.Kinds()
	for i, kind := range kinds {
		operation := reportingKind{Kind: kind.(*generatedapi.Kind), credential: credential}
		switch operation.Description().OperationID {
		case "github_day", "usage_day", "github_watermark":
			kinds[i] = reportingSourceKind{reportingKind: operation}
		default:
			kinds[i] = operation
		}
	}
	return kinds, nil
}
