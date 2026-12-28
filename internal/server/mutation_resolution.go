package server

import (
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"

	"github.com/mrchypark/compos/internal/kernel"
	"github.com/mrchypark/compos/internal/store"
)

// These endpoints are read-only, including when the result is unknown.
// Callers must retain and supply the original normalized intent.
func (s *Server) resolveCommand(w http.ResponseWriter, r *http.Request) {
	var c kernel.Command
	if !decode(w, r, &c) {
		return
	}
	if c.WorkspaceID == "" || c.IdempotencyKey == "" {
		problem(w, 400, "invalid_request", "validation", false, "workspace and idempotency key are required")
		return
	}
	if c.CommandID == "" || c.CommandType == "" || !json.Valid(c.Payload) {
		write(w, 200, map[string]any{"status": "unknown"})
		return
	}
	status, receipt, err := kernel.ResolveCommittedCommand(r.Context(), s.store, principal(r), c)
	if err != nil {
		write(w, 503, map[string]any{"status": "unknown"})
		return
	}
	write(w, 200, map[string]any{"status": status, "result": receipt})
}

func (s *Server) resolveWorkspaceCreation(w http.ResponseWriter, r *http.Request) {
	body, payload, ok := decodeWorkspaceCreation(w, r)
	if !ok {
		return
	}
	var hash, result, workspaceID string
	err := s.store.ReadRow(r.Context(), store.ReadLinearizable, `SELECT request_hash,result_json,workspace_id FROM workspace_creation_requests WHERE principal_id=? AND idempotency_key=?`, principal(r), body.IdempotencyKey).Scan(&hash, &result, &workspaceID)
	if errors.Is(err, sql.ErrNoRows) {
		write(w, 200, map[string]any{"status": "unknown"})
		return
	}
	if err != nil {
		write(w, 503, map[string]any{"status": "unknown"})
		return
	}
	if hash != sha(payload) {
		write(w, 200, map[string]any{"status": "conflict"})
		return
	}
	var value map[string]any
	if json.Unmarshal([]byte(result), &value) != nil {
		write(w, 503, map[string]any{"status": "unknown"})
		return
	}
	data, ok := value["data"].(map[string]any)
	if !ok || workspaceID == "" || data["id"] != workspaceID || data["workspace_id"] != workspaceID {
		write(w, 503, map[string]any{"status": "unknown"})
		return
	}
	write(w, 200, map[string]any{"status": "committed", "result": value})
}
