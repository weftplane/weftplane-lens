package ingest

import (
	"encoding/json"
	"net/http"
)

// ProblemTypePrefix matches the platform problem-type convention
// (RFC 9457 problem+json, sibling services' shape).
const ProblemTypePrefix = "https://weftplane.io/problems/"

func writeProblem(w http.ResponseWriter, status int, typ, title, detail string) {
	WriteProblem(w, status, typ, title, detail)
}

// WriteProblem emits an RFC 9457 problem+json body; exported for the OTLP
// HTTP transport so 429 quota responses share the ingest error shape.
func WriteProblem(w http.ResponseWriter, status int, typ, title, detail string) {
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"type":   ProblemTypePrefix + typ,
		"title":  title,
		"status": status,
		"detail": detail,
	})
}
