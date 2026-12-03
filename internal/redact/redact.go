// Package redact applies the storage-side redaction ruleset (design-lens
// §7.2): credential-shaped material is scrubbed unconditionally before any
// record reaches the store. The Gateway already scrubs at emission;
// Lens re-applies here as defense in depth and never trusts
// upstream.
package redact

import "regexp"

// credentialPatterns mirrors the gateway emission hook's deny set:
// bearer material, provider key shapes, and header-name/value pairs.
var credentialPatterns = regexp.MustCompile(
	`(?i)(bearer\s+[a-z0-9._\-]{8,})` +
		`|(x-api-key\s*[:=]\s*\S+)` +
		`|(api-key\s*[:=]\s*\S+)` +
		`|(sk-ant-[a-z0-9\-]{8,})` +
		`|(sk-proj-[a-zA-Z0-9_\-]{8,})` +
		`|(sk-svcacct-[a-zA-Z0-9_\-]{8,})` +
		`|(sk-[a-zA-Z0-9]{16,})` +
		`|(authorization\s*[:=]\s*\S+)`,
)

// Sentinel replaces scrubbed material.
const Sentinel = "[REDACTED]"

// String removes credential-shaped substrings, reporting whether anything
// was scrubbed.
func String(s string) (string, bool) {
	out := credentialPatterns.ReplaceAllString(s, Sentinel)
	return out, out != s
}
