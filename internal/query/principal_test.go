package query

import (
	"errors"
	"strings"
	"testing"
)

func mustPrincipal(t *testing.T, scopes ...string) Principal {
	t.Helper()
	p, err := NewPrincipal(scopes)
	if err != nil {
		t.Fatalf("NewPrincipal(%v): %v", scopes, err)
	}
	return p
}

const ws1 = "01936d0e-8f2f-7cc0-9d55-4b6fc2a7e3a1"
const ws2 = "02936d0e-8f2f-7cc0-9d55-4b6fc2a7e3a2"
const p1 = "11936d0e-8f2f-7cc0-9d55-4b6fc2a7e3a1"
const p2 = "12936d0e-8f2f-7cc0-9d55-4b6fc2a7e3a2"

// TestScopeParseFailsClosedAtLoad pins fail-closed parsing: unknown scope formats reject
// at construction — never discovered mid-query.
func TestScopeParseFailsClosedAtLoad(t *testing.T) {
	for _, bad := range []string{
		"workspace:not-a-uuid",
		"project:1234",
		"tenant:abc",
		"platform ",
		strings.Repeat("platform", 2),
	} {
		if _, err := NewPrincipal([]string{bad}); err == nil {
			t.Fatalf("scope %q must fail closed", bad)
		}
	}
	if _, err := NewPrincipal(nil); err != nil {
		t.Fatalf("empty scope set is valid (denies everything): %v", err)
	}
}

func TestTelemetryAdminScopeIsCapabilityNotContainment(t *testing.T) {
	adminOnly := mustPrincipal(t, "telemetry.admin")
	if !adminOnly.TelemetryAdmin || adminOnly.Platform {
		t.Fatalf("telemetry.admin parse: %+v", adminOnly)
	}
	if _, err := adminOnly.Authorize(ws1, nil); !errors.Is(err, ErrScopeDenied) {
		t.Fatalf("telemetry.admin alone must not grant workspace containment: %v", err)
	}
	scoped := mustPrincipal(t, "workspace:"+ws1, "telemetry.admin")
	if !scoped.TelemetryAdmin {
		t.Fatalf("telemetry.admin flag lost: %+v", scoped)
	}
	if _, err := scoped.Authorize(ws1, nil); err != nil {
		t.Fatalf("workspace+telemetry.admin must pass containment: %v", err)
	}
	if _, err := scoped.Authorize(ws2, nil); !errors.Is(err, ErrScopeDenied) {
		t.Fatalf("workspace+telemetry.admin must not cross workspaces: %v", err)
	}
}

// TestContainmentMatrix is the §7.3 authorization matrix.
func TestContainmentMatrix(t *testing.T) {
	cases := []struct {
		name      string
		p         Principal
		ws        string
		projectID *string
		wantErr   bool
		wantInj   []string
	}{
		{"platform: any ws any project", mustPrincipal(t, "platform"), ws1, strptr(p2), false, nil},
		{"ws scope: own ws", mustPrincipal(t, "workspace:"+ws1), ws1, nil, false, nil},
		{"ws scope: other ws denied", mustPrincipal(t, "workspace:"+ws1), ws2, nil, true, nil},
		{"ws scope: any project within", mustPrincipal(t, "workspace:"+ws1), ws1, strptr(p2), false, nil},
		{"ws+project: in-set project", mustPrincipal(t, "workspace:"+ws1, "project:"+p1), ws1, strptr(p1), false, []string{p1}},
		{"ws+project: out-of-set denied", mustPrincipal(t, "workspace:"+ws1, "project:"+p1), ws1, strptr(p2), true, nil},
		{"ws+project: injection without filter", mustPrincipal(t, "workspace:"+ws1, "project:"+p1), ws1, nil, false, []string{p1}},
		{"bare project: no ws containment", mustPrincipal(t, "project:"+p1), ws1, strptr(p1), true, nil},
		{"no scopes: deny all", mustPrincipal(t), ws1, nil, true, nil},
	}
	for _, tc := range cases {
		inj, err := tc.p.Authorize(tc.ws, tc.projectID)
		if tc.wantErr {
			if !errors.Is(err, ErrScopeDenied) {
				t.Fatalf("%s: want ErrScopeDenied, got %v", tc.name, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if tc.wantInj == nil && inj != nil {
			t.Fatalf("%s: unexpected injection %v", tc.name, inj)
		}
		if len(inj) != len(tc.wantInj) {
			t.Fatalf("%s: injection %v, want %v", tc.name, inj, tc.wantInj)
		}
		for i := range inj {
			if inj[i] != tc.wantInj[i] {
				t.Fatalf("%s: injection %v, want %v", tc.name, inj, tc.wantInj)
			}
		}
	}
}

// TestScopeDeniedOracleFree pins the oracle-free denial: the denial error is the same
// value for every target state — the decision never consults stored data.
func TestScopeDeniedOracleFree(t *testing.T) {
	p := mustPrincipal(t, "workspace:"+ws1)
	_, e1 := p.Authorize(ws2, nil)
	_, e2 := p.Authorize("99999999-9999-9999-9999-999999999999", nil)
	if e1 != e2 {
		t.Fatalf("denial must be the single sentinel value, got %v vs %v", e1, e2)
	}
	if e1.Error() != "https://weftplane.io/problems/telemetry-scope-denied" {
		t.Fatalf("denial text must be the problem type, got %q", e1.Error())
	}
}

func strptr(s string) *string { return &s }
