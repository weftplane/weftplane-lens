package ingest

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"testing"
)

const fixturesDir = "../../api/fixtures/usage-v1"
const schemaPath = "../../api/schemas/usage-v1.json"

func wrapBatch(t *testing.T, path string) []byte {
	t.Helper()
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read fixture: %v", err)
	}
	return append(append([]byte{'['}, body...), ']')
}

func TestValidFixturesAccepted(t *testing.T) {
	paths, err := filepath.Glob(fixturesDir + "/valid/*.json")
	if err != nil || len(paths) == 0 {
		t.Fatalf("no valid fixtures found: %v", err)
	}
	for _, p := range paths {
		t.Run(filepath.Base(p), func(t *testing.T) {
			rows, rejects, err := ParseBatch(wrapBatch(t, p))
			if err != nil {
				t.Fatalf("ParseBatch: %v", err)
			}
			if len(rejects) != 0 {
				t.Fatalf("valid fixture rejected: %+v", rejects)
			}
			if len(rows) != 1 {
				t.Fatalf("want 1 row, got %d", len(rows))
			}
			if len(rows[0].CanonicalHash) != 32 {
				t.Fatalf("canonical hash not set")
			}
			if rows[0].WorkspaceID == "" || rows[0].ReleaseDigest == "" {
				t.Fatalf("attribution keys not carried")
			}
		})
	}
}

// expectedInvalidReasons pins the reject reason per invalid fixture; a
// schema change that shifts a reason fails here (the drift guard).
var expectedInvalidReasons = map[string]string{
	"missing-required.json":        "missing_required:request_id",
	"bad-digest.json":              "invalid_release_digest",
	"provider-class-mismatch.json": "provider_class_mismatch",
	"negative-tokens.json":         "invalid_tokens",
	"unknown-major.json":           "unsupported_schema_version:2",
	"bad-usage-source.json":        "invalid_usage_source",
}

func TestInvalidFixturesRejected(t *testing.T) {
	for name, want := range expectedInvalidReasons {
		t.Run(name, func(t *testing.T) {
			rows, rejects, err := ParseBatch(wrapBatch(t, fixturesDir+"/invalid/"+name))
			if err != nil {
				t.Fatalf("ParseBatch: %v", err)
			}
			if len(rows) != 0 {
				t.Fatalf("invalid fixture produced rows")
			}
			if len(rejects) != 1 || rejects[0].Index != 0 || rejects[0].Reason != want {
				t.Fatalf("want reject {0 %q}, got %+v", want, rejects)
			}
		})
	}
}

// TestValidatorMatchesVendoredSchema cross-checks the Go validator's
// required set and class-conditional provider matrix against the vendored
// frozen contract (api/schemas/usage-v1.json) — either side drifting
// alone fails the build.
func TestValidatorMatchesVendoredSchema(t *testing.T) {
	raw, err := os.ReadFile(schemaPath)
	if err != nil {
		t.Fatalf("read vendored schema: %v", err)
	}
	var schema struct {
		Required []string `json:"required"`
		AllOf    []struct {
			If struct {
				Properties struct {
					Class struct {
						Const string `json:"const"`
					} `json:"class"`
				} `json:"properties"`
			} `json:"if"`
			Then struct {
				Properties struct {
					Provider struct {
						Enum  []string `json:"enum"`
						Const string   `json:"const"`
					} `json:"provider"`
				} `json:"properties"`
			} `json:"then"`
		} `json:"allOf"`
	}
	if err := json.Unmarshal(raw, &schema); err != nil {
		t.Fatalf("parse vendored schema: %v", err)
	}

	gotRequired := append([]string(nil), requiredKeys...)
	schemaRequired := append([]string(nil), schema.Required...)
	sort.Strings(gotRequired)
	sort.Strings(schemaRequired)
	if len(gotRequired) != len(schemaRequired) {
		t.Fatalf("required-set drift: validator %v vs schema %v", gotRequired, schemaRequired)
	}
	for i := range gotRequired {
		if gotRequired[i] != schemaRequired[i] {
			t.Fatalf("required-set drift: validator %v vs schema %v", gotRequired, schemaRequired)
		}
	}

	if len(schema.AllOf) != len(classProviders) {
		t.Fatalf("class matrix drift: schema has %d allOf blocks, validator %d",
			len(schema.AllOf), len(classProviders))
	}
	for _, block := range schema.AllOf {
		cls := block.If.Properties.Class.Const
		want, ok := classProviders[cls]
		if !ok {
			t.Fatalf("validator has no provider set for schema class %q", cls)
		}
		var got []string
		if block.Then.Properties.Provider.Const != "" {
			got = []string{block.Then.Properties.Provider.Const}
		} else {
			got = block.Then.Properties.Provider.Enum
		}
		sort.Strings(got)
		sortedWant := append([]string(nil), want...)
		sort.Strings(sortedWant)
		if len(got) != len(sortedWant) {
			t.Fatalf("provider drift for class %q: schema %v vs validator %v", cls, got, want)
		}
		for i := range got {
			if got[i] != sortedWant[i] {
				t.Fatalf("provider drift for class %q: schema %v vs validator %v", cls, got, want)
			}
		}
	}
}
