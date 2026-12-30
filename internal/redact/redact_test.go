package redact

import (
	"strings"
	"testing"
)

func TestStringScrubsCredentialShapes(t *testing.T) {
	cases := []struct{ name, in, rule string }{
		{"bearer", "auth: Bearer abc123def456", "credential_bearer"},
		{"x-api-key", "x-api-key: sklive12345", "credential_x_api_key"},
		{"api-key", "api-key = 1234567890abcdef", "credential_api_key"},
		{"sk-ant", "call with sk-ant-api03-xyz", "credential_provider_key"},
		{"sk-generic", "key sk-abcdefghijklmnop", "credential_provider_key"},
		// Hyphenated OpenAI project/service-account key forms (the generic
		// sk- run stops at the first hyphen).
		{"sk-proj", "key sk-proj-T3blXs9Rz3nSgHP4CMetdZvukLuh4tFb4CzmJpEU", "credential_provider_key"},
		{"sk-svcacct", "key sk-svcacct-abcdEFGH-ijkl_MNOpqrst-UVWXYZ0123", "credential_provider_key"},
		{"authorization", "authorization: Basic dXNlcjpwYXNz", "credential_authorization"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			out, hit := String("prefix " + c.in + " suffix")
			if !hit {
				t.Fatalf("no hit for %q", c.in)
			}
			if want := "[REDACTED:" + c.rule + "]"; !strings.Contains(out, want) {
				t.Fatalf("sentinel %q missing: %q", want, out)
			}
			if strings.Contains(strings.ToLower(out), strings.ToLower(c.in)) {
				t.Fatalf("credential survived: %q", out)
			}
		})
	}
}

func TestFullRulesetDetectors(t *testing.T) {
	cases := []struct{ name, in, want string }{
		{"email", "contact jane.doe@example.com for details", "[REDACTED:email]"},
		{"credit-card", "card 4111 1111 1111 1111 exp 12/30", "[REDACTED:credit_card]"},
		{"ssn", "ssn 123-45-6789 on file", "[REDACTED:ssn]"},
		{"iban", "iban DE89370400440532013000", "[REDACTED:iban]"},
		{"aws", "aws AKIAIOSFODNN7EXAMPLE", "[REDACTED:aws_access_key]"},
		{"gcp", "gcp AIzaSyCanaryCanaryCanaryCanaryCanaryCan", "[REDACTED:gcp_api_key]"},
		{"slack", "slack xoxb-1234567890-abcdefghij", "[REDACTED:slack_token]"},
		{"stripe", "stripe sk_live_abcdefghijklmnop", "[REDACTED:stripe_key]"},
		{"jwt", "jwt eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c", "[REDACTED:jwt]"},
		{"phone", "call +1 415 555 2671 now", "[REDACTED:phone]"},
		{"phone-parens", "call (415) 555-2671 now", "[REDACTED:phone]"},
		{"phone-intl-parens", "call +44 (207) 946 0958 now", "[REDACTED:phone]"},
		{"high-entropy", "secret = aB3dE5fG7hI9jK1lM2nO4pQ6rS8tU0vW", "[REDACTED:high_entropy]"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			out, hit := String("prefix " + c.in + " suffix")
			if !hit {
				t.Fatalf("no hit for %q", c.in)
			}
			if !strings.Contains(out, c.want) {
				t.Fatalf("sentinel %q missing: %q", c.want, out)
			}
			if strings.Contains(out, c.in) {
				t.Fatalf("canary survived: %q", out)
			}
		})
	}
}

func TestInvalidChecksumsAreKept(t *testing.T) {
	for _, s := range []string{"card 4111 1111 1111 1112", "iban DE00370400440532013000"} {
		out, hit := String(s)
		if hit || out != s {
			t.Fatalf("non-validating shape scrubbed: %q → %q (hit=%v)", s, out, hit)
		}
	}
}

func TestStringLeavesBenignText(t *testing.T) {
	benign := []string{
		"req-1",
		"5b8efff798038103d269b6d846380b6a",
		"claude-haiku-5-5 via gateway",
		"release sre-assistant@1.2.0",
		"sk-proj-short",
		"token: 5b8efff798038103d269b6d846380b6a",
		"",
	}
	for _, s := range benign {
		out, hit := String(s)
		if hit || out != s {
			t.Fatalf("scrubbed benign text %q → %q (hit=%v)", s, out, hit)
		}
	}
}

func TestApplyJSONScrubsNestedValuesAndKeys(t *testing.T) {
	in := `{"email":"jane@example.com","nested":[{"token":"Bearer abcdef0123456789"}],"sk_live_key":"sk_live_abcdefghijklmnop"}`
	out, hit := ApplyJSON([]byte(in))
	if !hit {
		t.Fatal("expected JSON scrub hit")
	}
	got := string(out)
	for _, leaked := range []string{"jane@example.com", "abcdef0123456789", "sk_live_abcdefghijklmnop"} {
		if strings.Contains(got, leaked) {
			t.Fatalf("leaked %q in %s", leaked, got)
		}
	}
	clean := `{"a":"plain","n":3,"arr":[true,null]}`
	same, hit := ApplyJSON([]byte(clean))
	if hit || string(same) != clean {
		t.Fatalf("clean JSON mutated: %s (hit=%v)", same, hit)
	}
}

func TestContainsCredential(t *testing.T) {
	if !ContainsCredential("prefix Bearer abcdefgh12345678") {
		t.Fatal("expected credential detected")
	}
	if !ContainsCredential("person@example.com") {
		t.Fatal("full-ruleset leak guard must detect PII detectors")
	}
	if !ContainsCredential("aws AKIAIOSFODNN7EXAMPLE") {
		t.Fatal("full-ruleset leak guard must detect cloud keys")
	}
	if ContainsCredential("clean release sre-assistant@1.2.0") {
		t.Fatal("benign text must not trip the leak guard")
	}
}

func TestContainsCredentialJSONScansStringsNotNumbers(t *testing.T) {
	if ContainsCredentialJSON([]byte(`{"bucket_start":1795255200,"tokens_in":1234567890,"cost_micros":1234567890123}`)) {
		t.Fatal("numeric JSON literals must not trip the leak guard")
	}
	if !ContainsCredentialJSON([]byte(`{"nested":[{"note":"person@example.com"}]}`)) {
		t.Fatal("full-ruleset leak guard must detect PII in JSON string values")
	}
	if !ContainsCredentialJSON([]byte(`{"aws AKIAIOSFODNN7EXAMPLE":"x"}`)) {
		t.Fatal("full-ruleset leak guard must detect leaks in JSON keys")
	}
}

func TestRunCanary(t *testing.T) {
	if err := RunCanary(); err != nil {
		t.Fatalf("canary failed: %v", err)
	}
}
