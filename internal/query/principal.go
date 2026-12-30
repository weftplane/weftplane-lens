package query

import (
	"errors"
	"fmt"
	"sort"
	"strings"
)

// Identity classes (§5.4 caller/scope column). The mTLS wiring maps
// sa/core and sa/fleet onto these; dev bearer tokens are human-class.
const (
	ClassHuman    = "human"
	ClassInternal = "internal"
)

// ErrScopeDenied is THE 403: its text is the §5.4 problem type and it is
// returned byte-identical for every denial reason — the decision depends
// only on the request and the asserted scopes, never on stored data, so
// scope denial is not a cross-workspace existence oracle.
var ErrScopeDenied = errors.New("https://weftplane.io/problems/telemetry-scope-denied")

// Principal is the parsed scope set of one token: platform, a set of
// workspace grants, and a set of project grants. Containment semantics
// (batch semantic note, §7.3):
//   - A workspace filter is contained iff the principal is platform or
//     holds workspace:{ws}. A BARE project scope contains no workspace
//     filter — pair it with the workspace scope (deny-by-default).
//   - Project scopes NARROW: when present, the query's project dimension
//     is constrained to the asserted set (injected into the SQL), and an
//     explicit project filter outside the set is a denial. A workspace
//     scope alone covers all projects within it.
type Principal struct {
	ID             string
	Class          string
	Platform       bool
	TelemetryAdmin bool
	Workspaces     map[string]bool
	Projects       map[string]bool
}

// NewPrincipal parses scope strings, failing closed on any unknown
// format. Scopes: "platform", "telemetry.admin", "workspace:{uuid}",
// "project:{uuid}".
func NewPrincipal(scopes []string) (Principal, error) {
	p := Principal{Workspaces: map[string]bool{}, Projects: map[string]bool{}}
	for _, s := range scopes {
		switch {
		case s == "platform":
			p.Platform = true
		case s == "telemetry.admin":
			p.TelemetryAdmin = true
		case strings.HasPrefix(s, "workspace:"):
			if !uuidShape(strings.TrimPrefix(s, "workspace:")) {
				return Principal{}, fmt.Errorf("query: scope %q needs a uuid workspace id", "workspace:...")
			}
			p.Workspaces[strings.TrimPrefix(s, "workspace:")] = true
		case strings.HasPrefix(s, "project:"):
			if !uuidShape(strings.TrimPrefix(s, "project:")) {
				return Principal{}, fmt.Errorf("query: scope %q needs a uuid project id", "project:...")
			}
			p.Projects[strings.TrimPrefix(s, "project:")] = true
		default:
			return Principal{}, fmt.Errorf("query: unknown scope format")
		}
	}
	return p, nil
}

// uuidShape is a loose uuid check for scope parsing (the authoritative
// format check is the SQL cast; this exists to fail closed at load).
func uuidShape(s string) bool {
	if len(s) != 36 {
		return false
	}
	for i, c := range s {
		switch i {
		case 8, 13, 18, 23:
			if c != '-' {
				return false
			}
		default:
			if !strings.ContainsRune("0123456789abcdefABCDEF", c) {
				return false
			}
		}
	}
	return true
}

// Authorize validates one request's workspace/project filters against
// the principal (§7.3 containment) and returns the project constraint to
// inject into the SQL (nil = none). The error is always ErrScopeDenied —
// no reason detail, no data dependence.
func (p Principal) Authorize(workspace string, projectID *string) ([]string, error) {
	if !p.Platform && !p.Workspaces[workspace] {
		return nil, ErrScopeDenied
	}
	if projectID != nil && len(p.Projects) > 0 && !p.Platform && !p.Projects[*projectID] {
		return nil, ErrScopeDenied
	}
	if len(p.Projects) == 0 || p.Platform {
		return nil, nil
	}
	projects := make([]string, 0, len(p.Projects))
	for id := range p.Projects {
		projects = append(projects, id)
	}
	sort.Strings(projects)
	return projects, nil
}
