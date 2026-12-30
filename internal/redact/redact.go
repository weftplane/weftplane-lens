// Package redact applies the storage-side redaction ruleset (design-lens
// §7.2): ordered detectors replace credential-shaped and PII-shaped
// material with [REDACTED:{rule_id}] before any record reaches the store.
// The Gateway already scrubs at emission; Lens re-applies here as defense
// in depth and never trusts upstream.
package redact

import (
	"bytes"
	"encoding/json"
	"math"
	"regexp"
	"strconv"
	"strings"

	"github.com/weftplane/weftplane-lens/internal/metrics"
)

// RulesetVersion identifies the ordered detector set stored alongside
// redacted bodies.
const RulesetVersion = 2

type rule struct {
	id  string
	run func(string) (string, int)
}

func sentinel(ruleID string) string { return "[REDACTED:" + ruleID + "]" }

func regexRule(ruleID string, re *regexp.Regexp, validate func(string) bool) rule {
	return rule{id: ruleID, run: func(s string) (string, int) {
		hits := 0
		out := re.ReplaceAllStringFunc(s, func(m string) string {
			if validate != nil && !validate(m) {
				return m
			}
			hits++
			return sentinel(ruleID)
		})
		return out, hits
	}}
}

var (
	credentialRules = []rule{
		regexRule("credential_bearer", regexp.MustCompile(`(?i)\bbearer\s+[a-z0-9._\-]{8,}`), nil),
		regexRule("credential_x_api_key", regexp.MustCompile(`(?i)x-api-key\s*[:=]\s*\S+`), nil),
		regexRule("credential_api_key", regexp.MustCompile(`(?i)api-key\s*[:=]\s*\S+`), nil),
		regexRule("credential_authorization", regexp.MustCompile(`(?i)authorization\s*[:=]\s*\S+`), nil),
		regexRule("credential_provider_key", regexp.MustCompile(
			`(?i)sk-ant-[a-z0-9\-]{8,}|sk-proj-[a-zA-Z0-9_\-]{8,}|sk-svcacct-[a-zA-Z0-9_\-]{8,}|sk-[a-zA-Z0-9]{16,}`,
		), nil),
	}
	piiRules = []rule{
		regexRule("email", regexp.MustCompile(`(?i)\b[a-z0-9._%+\-]+@[a-z0-9.\-]+\.[a-z]{2,63}\b`), nil),
		regexRule("credit_card", regexp.MustCompile(`\b\d(?:[ -]?\d){12,18}\b`), validCreditCard),
		regexRule("ssn", regexp.MustCompile(`\b\d{3}-\d{2}-\d{4}\b`), validSSN),
		regexRule("iban", regexp.MustCompile(`(?i)\b[a-z]{2}\d{2}[a-z0-9]{11,30}\b`), validIBAN),
		regexRule("aws_access_key", regexp.MustCompile(`\b(?:AKIA|ASIA|AGPA|AIDA|AROA|AIPA|ANPA|ANVA|A3T[A-Z0-9])[A-Z0-9]{16}\b`), nil),
		regexRule("gcp_api_key", regexp.MustCompile(`\bAIza[0-9A-Za-z_\-]{35}\b|\bya29\.[0-9A-Za-z_\-]{20,}\b`), nil),
		regexRule("slack_token", regexp.MustCompile(`\bxox[baprs]-[0-9A-Za-z\-]{10,}\b`), nil),
		regexRule("stripe_key", regexp.MustCompile(`\b(?:sk|pk|rk|whsec)_(?:live|test)_[0-9A-Za-z]{10,}\b`), nil),
		regexRule("jwt", regexp.MustCompile(`\beyJ[A-Za-z0-9_\-]{8,}\.[A-Za-z0-9_\-]{8,}\.[A-Za-z0-9_\-]{8,}\b`), nil),
		regexRule("phone", regexp.MustCompile(`(?:\(\d{3}\)|\+[1-9]\d{0,2}[\s.\-]?(?:\(\d{3}\)|\d{3})|\b(?:[1-9]\d{0,2}[\s.\-]?)?(?:\(\d{3}\)|\d{3}))[\s.\-]?\d{3}[\s.\-]?\d{4}\b`), validPhone),
		{id: "high_entropy", run: applyHighEntropy},
	}
	orderedRules  = append(append([]rule{}, credentialRules...), piiRules...)
	highEntropyRe = regexp.MustCompile(`(?i)\b(?:api[_-]?key|secret|token|password|passwd|credential|auth)[\w.\-]*\s*[:=]\s*["']?([A-Za-z0-9+/=_\-]{24,})`)
)

// Hit names one detector that fired.
type Hit struct {
	Rule string
}

// Apply runs the ordered ruleset and returns the scrubbed string plus one
// Hit per replacement.
func Apply(s string) (string, []Hit) {
	var hits []Hit
	out := s
	for _, r := range orderedRules {
		if out == "" {
			break
		}
		next, n := r.run(out)
		if n > 0 {
			metrics.RedactionRuleHits.WithLabelValues(r.id).Add(float64(n))
			for i := 0; i < n; i++ {
				hits = append(hits, Hit{Rule: r.id})
			}
			out = next
		}
	}
	return out, hits
}

// String removes credential-shaped and PII-shaped substrings, reporting
// whether anything was scrubbed.
func String(s string) (string, bool) {
	out, hits := Apply(s)
	return out, len(hits) > 0
}

// ContainsCredential reports whether any ruleset detector still fires on a
// scrubbed value. It is the post-scrub leak-suspected guard (§7.2) and runs
// the full ordered ruleset, not just credentialRules, because provider
// tokens, cloud keys, JWTs, and high-entropy secrets live in piiRules too.
func ContainsCredential(s string) bool {
	for _, r := range orderedRules {
		if _, n := r.run(s); n > 0 {
			return true
		}
	}
	return false
}

// ContainsCredentialJSON runs ContainsCredential over JSON string keys and
// string values only. Numeric literals are skipped: the phone detector
// matches bare 10-15 digit runs (e.g. Unix timestamps or large token counts),
// which are not scrubbed strings and would otherwise reject valid records.
// Malformed JSON falls back to scanning the raw bytes.
func ContainsCredentialJSON(raw []byte) bool {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return ContainsCredential(string(raw))
	}
	return containsCredentialValue(v)
}

func containsCredentialValue(v any) bool {
	switch x := v.(type) {
	case string:
		return ContainsCredential(x)
	case []any:
		for _, el := range x {
			if containsCredentialValue(el) {
				return true
			}
		}
	case map[string]any:
		for k, val := range x {
			if ContainsCredential(k) || containsCredentialValue(val) {
				return true
			}
		}
	}
	return false
}

// ApplyJSON scrubs every string value and key in a JSON document.
func ApplyJSON(raw []byte) ([]byte, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return raw, false
	}
	var s string
	if json.Unmarshal(trimmed, &s) == nil {
		if c, did := String(s); did {
			b, _ := json.Marshal(c)
			return b, true
		}
		return raw, false
	}
	var arr []json.RawMessage
	if json.Unmarshal(trimmed, &arr) == nil {
		did := false
		for i, el := range arr {
			if nv, d := ApplyJSON(el); d {
				arr[i] = nv
				did = true
			}
		}
		if did {
			b, _ := json.Marshal(arr)
			return b, true
		}
		return raw, false
	}
	var obj map[string]json.RawMessage
	if json.Unmarshal(trimmed, &obj) == nil {
		out := make(map[string]json.RawMessage, len(obj))
		did := false
		for k, v := range obj {
			nk := k
			if c, d := String(k); d {
				nk = c
				did = true
			}
			nv, d := ApplyJSON(v)
			if d {
				did = true
			}
			out[nk] = nv
		}
		if did {
			b, err := json.Marshal(out)
			if err == nil {
				return b, true
			}
		}
	}
	return raw, false
}

func applyHighEntropy(s string) (string, int) {
	locs := highEntropyRe.FindAllStringSubmatchIndex(s, -1)
	if len(locs) == 0 {
		return s, 0
	}
	var b strings.Builder
	b.Grow(len(s))
	last := 0
	hits := 0
	for _, loc := range locs {
		start, end := loc[2], loc[3]
		val := s[start:end]
		if shannonBitsPerChar(val) < 3.5 || characterClasses(val) < 3 {
			continue
		}
		b.WriteString(s[last:start])
		b.WriteString(sentinel("high_entropy"))
		last = end
		hits++
	}
	if hits == 0 {
		return s, 0
	}
	b.WriteString(s[last:])
	return b.String(), hits
}

func shannonBitsPerChar(s string) float64 {
	if s == "" {
		return 0
	}
	var counts [256]int
	for i := 0; i < len(s); i++ {
		counts[s[i]]++
	}
	var e float64
	n := float64(len(s))
	for _, c := range counts {
		if c == 0 {
			continue
		}
		p := float64(c) / n
		e -= p * math.Log2(p)
	}
	return e
}

func characterClasses(s string) int {
	var lower, upper, digit, other bool
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z':
			lower = true
		case r >= 'A' && r <= 'Z':
			upper = true
		case r >= '0' && r <= '9':
			digit = true
		default:
			other = true
		}
	}
	n := 0
	for _, ok := range []bool{lower, upper, digit, other} {
		if ok {
			n++
		}
	}
	return n
}

func validCreditCard(m string) bool {
	digits := make([]int, 0, len(m))
	for i := 0; i < len(m); i++ {
		if m[i] >= '0' && m[i] <= '9' {
			digits = append(digits, int(m[i]-'0'))
		}
	}
	if len(digits) < 13 || len(digits) > 19 {
		return false
	}
	sum := 0
	double := false
	for i := len(digits) - 1; i >= 0; i-- {
		d := digits[i]
		if double {
			d *= 2
			if d > 9 {
				d -= 9
			}
		}
		sum += d
		double = !double
	}
	return sum%10 == 0
}

func validSSN(m string) bool {
	area := m[:3]
	return area != "000" && area != "666" && area[0] != '9'
}

func validIBAN(m string) bool {
	iban := strings.ToUpper(strings.ReplaceAll(m, " ", ""))
	if len(iban) < 15 || len(iban) > 34 {
		return false
	}
	rearranged := iban[4:] + iban[:4]
	var sb strings.Builder
	for i := 0; i < len(rearranged); i++ {
		c := rearranged[i]
		switch {
		case c >= '0' && c <= '9':
			sb.WriteByte(c)
		case c >= 'A' && c <= 'Z':
			sb.WriteString(strconv.Itoa(int(c - 'A' + 10)))
		default:
			return false
		}
	}
	numeric := sb.String()
	rem := 0
	for i := 0; i < len(numeric); i++ {
		rem = (rem*10 + int(numeric[i]-'0')) % 97
	}
	return rem == 1
}

func validPhone(m string) bool {
	digits := 0
	last := byte(0)
	same := true
	for i := 0; i < len(m); i++ {
		c := m[i]
		if c < '0' || c > '9' {
			continue
		}
		if last != 0 && c != last {
			same = false
		}
		last = c
		digits++
	}
	return digits >= 10 && digits <= 15 && !same
}

// init publishes the active ruleset version on the ops metric surface.
func init() {
	metrics.RedactionRulesetInfo.WithLabelValues(strconv.Itoa(RulesetVersion)).Set(1)
}
