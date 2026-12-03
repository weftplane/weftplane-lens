package redact

import (
	"strings"
	"testing"
)

func TestStringScrubsCredentialShapes(t *testing.T) {
	cases := []struct{ name, in, substr string }{
		{"bearer", "auth: Bearer abc123def456", "[REDACTED]"},
		{"x-api-key", "x-api-key: sklive12345", "[REDACTED]"},
		{"api-key", "api-key = 1234567890abcdef", "[REDACTED]"},
		{"sk-ant", "call with sk-ant-api03-xyz", "[REDACTED]"},
		{"sk-generic", "key sk-abcdefghijklmnop", "[REDACTED]"},
		// Hyphenated OpenAI project/service-account key forms (the generic
		// sk- run stops at the first hyphen).
		{"sk-proj", "key sk-proj-T3blXs9Rz3nSgHP4CMetdZvukLuh4tFb4CzmJpEU", "[REDACTED]"},
		{"sk-svcacct", "key sk-svcacct-abcdEFGH-ijkl_MNOpqrst-UVWXYZ0123", "[REDACTED]"},
		{"authorization", "authorization: Basic dXNlcjpwYXNz", "[REDACTED]"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			out, hit := String("prefix " + c.in + " suffix")
			if !hit {
				t.Fatalf("no hit for %q", c.in)
			}
			if !strings.Contains(out, c.substr) {
				t.Fatalf("sentinel missing: %q", out)
			}
			if strings.Contains(strings.ToLower(out), strings.ToLower(c.in)) {
				t.Fatalf("credential survived: %q", out)
			}
		})
	}
}

func TestStringLeavesBenignText(t *testing.T) {
	benign := []string{
		"req-1",
		"5b8efff798038103d269b6d846380b6a",
		"claude-haiku-5-5 via gateway",
		"release sre-assistant@1.2.0",
		"sk-proj-short",
		"",
	}
	for _, s := range benign {
		out, hit := String(s)
		if hit || out != s {
			t.Fatalf("scrubbed benign text %q → %q (hit=%v)", s, out, hit)
		}
	}
}
