package redact

import (
	"fmt"
	"strings"

	"github.com/weftplane/weftplane-lens/internal/metrics"
)

type canary struct {
	rule  string
	value string
}

// canaries are planted values, one per detector family, replayed by the
// canary monitor (§7.2). Any survivor means the ruleset regressed.
var canaries = []canary{
	{"email", "canary.person@example.com"},
	{"credit_card", "4111 1111 1111 1111"},
	{"ssn", "123-45-6789"},
	{"iban", "DE89370400440532013000"},
	{"aws_access_key", "AKIAIOSFODNN7EXAMPLE"},
	{"gcp_api_key", "AIzaSyCanaryCanaryCanaryCanaryCanaryCan"},
	{"slack_token", "xoxb-1234567890-abcdefghij"},
	{"stripe_key", "sk_live_abcdefghijklmnop"},
	{"jwt", "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c"},
	{"phone", "+1 415 555 2671"},
	{"credential_provider_key", "sk-ant-api03-canarysecretvalue"},
	{"credential_bearer", "Bearer abcdef0123456789"},
	{"high_entropy", "api_key = aB3dE5fG7hI9jK1lM2nO4pQ6rS8tU0vW"},
}

// RunCanary replays the planted canaries and returns an error if any
// survived redaction. Metrics: runs + 1 per survivor.
func RunCanary() error {
	var leaked []string
	for _, c := range canaries {
		out, hits := Apply(c.value)
		if len(hits) == 0 || out == c.value || strings.Contains(out, c.value) || ContainsCredential(out) {
			leaked = append(leaked, c.rule)
			metrics.RedactionCanaryHits.Inc()
		}
	}
	metrics.RedactionCanaryRuns.Inc()
	if len(leaked) > 0 {
		return fmt.Errorf("redaction canary survived: %s", strings.Join(leaked, ", "))
	}
	return nil
}

// CanaryCount exposes the planted-canary count for tests.
func CanaryCount() int { return len(canaries) }
