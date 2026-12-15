package kernel

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	"github.com/mrchypark/compos/internal/store"
)

// ResolveCommittedCommand performs only a linearizable read. An absent row
// is unknown, never proof that a prior submission did not execute.
func ResolveCommittedCommand(ctx context.Context, db *store.Store, principal string, c Command) (string, *Receipt, error) {
	var id, typ, hash, payload, target, preconditions, causation, requested, outcome, result string
	err := db.ReadRow(ctx, store.ReadLinearizable, `SELECT command_id,command_type,payload_hash,payload_json,target_json,preconditions_json,causation_json,requested_actor_json,outcome,result_json FROM command_ledger WHERE workspace_id=? AND principal_id=? AND idempotency_key=?`, c.WorkspaceID, principal, c.IdempotencyKey).Scan(&id, &typ, &hash, &payload, &target, &preconditions, &causation, &requested, &outcome, &result)
	if errors.Is(err, sql.ErrNoRows) {
		return "unknown", nil, nil
	}
	if err != nil {
		return "unknown", nil, err
	}
	if !strings.HasPrefix(hash, "sha256:v2:") || strings.HasPrefix(id, "cmd_typed_") {
		return "unknown", nil, nil
	}
	storedDigest, storedErr := intentDigestV2([]byte(payload))
	intentDigest, intentErr := intentDigestV2(c.Payload)
	if storedErr != nil || intentErr != nil || storedDigest != hash {
		return "unknown", nil, nil
	}
	// Headers may have populated causation after the caller's original body was
	// sent; without the effective envelope its identity cannot be established.
	if causation != canonical(c.Causation) {
		return "unknown", nil, nil
	}
	if id != c.CommandID || typ != c.CommandType || hash != intentDigest || target != canonical(c.Target) || preconditions != canonical(c.Preconditions) || requested != canonical(c.RequestedActor) {
		return "conflict", nil, nil
	}
	var receipt Receipt
	if outcome != "applied" || json.Unmarshal([]byte(result), &receipt) != nil || receipt.Outcome != "applied" || receipt.CommandID != id || receipt.WorkspaceID == nil || *receipt.WorkspaceID != c.WorkspaceID {
		return "unknown", nil, errors.New("command ledger result is incomplete or inconsistent")
	}
	return "committed", &receipt, nil
}
