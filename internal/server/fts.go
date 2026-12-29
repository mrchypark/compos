package server

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"sync"

	"github.com/mrchypark/compos/internal/store"
	sqlite3driver "github.com/ncruces/go-sqlite3/driver"
	"github.com/ncruces/go-sqlite3/ext/fts5"
)

type workspaceFTSSync struct {
	initialized     bool
	lastAppliedSlot uint64
	lastSeq         int64
}

// recordFTSIndex maintains a node-local derived SQLite FTS5 index over active
// object_instances. Because Rhiza forbids virtual tables inside its replicated
// SQLite state, this index lives purely in process memory and syncs lazily per
// workspace using projection_events sequence deltas (falling back to a
// per-workspace rebuild on cold start, type archival, or checkpoint restore).
type recordFTSIndex struct {
	store            *store.Store
	mu               sync.Mutex
	db               *sql.DB
	workspaces       map[string]*workspaceFTSSync
	fullRebuilds     int64
	incrementalSyncs int64
}

func newRecordFTSIndex(s *store.Store) *recordFTSIndex {
	return &recordFTSIndex{
		store:      s,
		workspaces: map[string]*workspaceFTSSync{},
	}
}

func (idx *recordFTSIndex) Close() error {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if idx.db != nil {
		err := idx.db.Close()
		idx.db = nil
		idx.workspaces = map[string]*workspaceFTSSync{}
		return err
	}
	return nil
}

func (idx *recordFTSIndex) ensureOpenLocked() error {
	if idx.db != nil {
		return nil
	}
	db, err := sqlite3driver.Open(":memory:", fts5.Register)
	if err != nil {
		return fmt.Errorf("open record FTS5 index: %w", err)
	}
	db.SetMaxOpenConns(1)
	if _, err := db.Exec(`
		CREATE VIRTUAL TABLE object_records_fts USING fts5(
			object_id UNINDEXED,
			workspace_id UNINDEXED,
			object_type_id UNINDEXED,
			object_type_key UNINDEXED,
			title,
			body,
			ko_grams,
			tokenize = 'unicode61 remove_diacritics 2'
		)`); err != nil {
		_ = db.Close()
		return fmt.Errorf("create record FTS5 table: %w", err)
	}
	idx.db = db
	return nil
}

func (idx *recordFTSIndex) syncWorkspaceLocked(ctx context.Context, workspaceID string) error {
	if err := idx.ensureOpenLocked(); err != nil {
		return err
	}
	var currentMaxSeq int64
	row := idx.store.ReadRow(ctx, store.ReadLocal, `SELECT COALESCE(MAX(projection_sequence), 0) FROM projection_events WHERE workspace_id = ?`, workspaceID)
	if err := row.Scan(&currentMaxSeq); err != nil {
		return err
	}
	currentTip := row.Version().AppliedSlot

	state, ok := idx.workspaces[workspaceID]
	if !ok {
		state = &workspaceFTSSync{}
		idx.workspaces[workspaceID] = state
	}
	if state.initialized && currentTip > 0 && currentTip == state.lastAppliedSlot {
		return nil
	}
	if state.initialized && (currentTip == 0 || currentTip >= state.lastAppliedSlot) && currentMaxSeq == state.lastSeq {
		state.lastAppliedSlot = currentTip
		return nil
	}
	if !state.initialized || (currentTip > 0 && currentTip < state.lastAppliedSlot) || currentMaxSeq < state.lastSeq {
		return idx.rebuildWorkspaceLocked(ctx, workspaceID, state)
	}
	return idx.syncWorkspaceDeltaLocked(ctx, workspaceID, state, currentMaxSeq, currentTip)
}

func (idx *recordFTSIndex) rebuildWorkspaceLocked(ctx context.Context, workspaceID string, state *workspaceFTSSync) error {
	var maxSeq int64
	seqRow := idx.store.ReadRow(ctx, store.ReadLocal, `SELECT COALESCE(MAX(projection_sequence), 0) FROM projection_events WHERE workspace_id = ?`, workspaceID)
	if err := seqRow.Scan(&maxSeq); err != nil {
		return err
	}
	rows, err := idx.store.ReadRows(ctx, store.ReadLocal, `
		SELECT i.id, i.object_type_id, t.key, i.title, i.payload_json
		FROM object_instances i
		JOIN object_types t ON t.workspace_id = i.workspace_id AND t.id = i.object_type_id
		WHERE i.workspace_id = ? AND i.archived_at IS NULL AND t.archived_at IS NULL`, workspaceID)
	if err != nil {
		return err
	}
	defer rows.Close()
	snapshotSlot := rows.Version().AppliedSlot
	if snapshotSlot == 0 {
		snapshotSlot = seqRow.Version().AppliedSlot
	}

	tx, err := idx.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `DELETE FROM object_records_fts WHERE workspace_id = ?`, workspaceID); err != nil {
		return err
	}
	stmt, err := tx.PrepareContext(ctx, `INSERT INTO object_records_fts(object_id, workspace_id, object_type_id, object_type_key, title, body, ko_grams) VALUES(?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	for rows.Next() {
		var id, typeID, typeKey, title, payload string
		if err := rows.Scan(&id, &typeID, &typeKey, &title, &payload); err != nil {
			return err
		}
		body := extractSearchBody(payload)
		grams := hangulBigrams(title + " " + body)
		if _, err := stmt.ExecContext(ctx, id, workspaceID, typeID, typeKey, title, body, grams); err != nil {
			return err
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	state.initialized = true
	state.lastSeq = maxSeq
	state.lastAppliedSlot = snapshotSlot
	idx.fullRebuilds++
	return nil
}

func (idx *recordFTSIndex) syncWorkspaceDeltaLocked(ctx context.Context, workspaceID string, state *workspaceFTSSync, targetSeq int64, targetTip uint64) error {
	rows, err := idx.store.ReadRows(ctx, store.ReadLocal, `
		SELECT DISTINCT aggregate_type, aggregate_id
		FROM projection_events
		WHERE workspace_id = ? AND projection_sequence > ? AND projection_sequence <= ?
		  AND aggregate_type IN ('object_instance', 'object_type')`,
		workspaceID, state.lastSeq, targetSeq)
	if err != nil {
		return err
	}
	defer rows.Close()
	var changedIDs []string
	typeChanged := false
	for rows.Next() {
		var aggType, aggID string
		if err := rows.Scan(&aggType, &aggID); err != nil {
			return err
		}
		if aggType == "object_type" {
			typeChanged = true
		} else {
			changedIDs = append(changedIDs, aggID)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if typeChanged {
		return idx.rebuildWorkspaceLocked(ctx, workspaceID, state)
	}
	if len(changedIDs) == 0 {
		state.lastSeq = targetSeq
		state.lastAppliedSlot = targetTip
		return nil
	}

	tx, err := idx.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	delStmt, err := tx.PrepareContext(ctx, `DELETE FROM object_records_fts WHERE workspace_id = ? AND object_id = ?`)
	if err != nil {
		return err
	}
	defer delStmt.Close()
	insStmt, err := tx.PrepareContext(ctx, `INSERT INTO object_records_fts(object_id, workspace_id, object_type_id, object_type_key, title, body, ko_grams) VALUES(?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return err
	}
	defer insStmt.Close()

	for _, id := range changedIDs {
		if _, err := delStmt.ExecContext(ctx, workspaceID, id); err != nil {
			return err
		}
		var typeID, typeKey, title, payload string
		err := idx.store.ReadRow(ctx, store.ReadLocal, `
			SELECT i.object_type_id, t.key, i.title, i.payload_json
			FROM object_instances i
			JOIN object_types t ON t.workspace_id = i.workspace_id AND t.id = i.object_type_id
			WHERE i.workspace_id = ? AND i.id = ? AND i.archived_at IS NULL AND t.archived_at IS NULL`,
			workspaceID, id).Scan(&typeID, &typeKey, &title, &payload)
		if err == sql.ErrNoRows {
			continue
		}
		if err != nil {
			return err
		}
		body := extractSearchBody(payload)
		grams := hangulBigrams(title + " " + body)
		if _, err := insStmt.ExecContext(ctx, id, workspaceID, typeID, typeKey, title, body, grams); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	state.lastSeq = targetSeq
	state.lastAppliedSlot = targetTip
	idx.incrementalSyncs++
	return nil
}

// Search returns matching active object IDs ranked by FTS5 BM25 relevance.
// When allowedIDs is non-nil, results are strictly restricted to those IDs.
func (idx *recordFTSIndex) Search(ctx context.Context, workspaceID, objectTypeID, objectTypeKey string, allowedIDs []string, rawQuery string, limit, offset int) ([]string, bool, error) {
	ftsQuery := buildFTS5Query(rawQuery)
	if ftsQuery == "" {
		return []string{}, false, nil
	}
	if allowedIDs != nil && len(allowedIDs) == 0 {
		return []string{}, false, nil
	}
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if err := idx.syncWorkspaceLocked(ctx, workspaceID); err != nil {
		return nil, false, err
	}

	var b strings.Builder
	b.WriteString(`SELECT object_id FROM object_records_fts WHERE object_records_fts MATCH ? AND workspace_id = ?`)
	args := []any{ftsQuery, workspaceID}
	if objectTypeID != "" {
		b.WriteString(` AND object_type_id = ?`)
		args = append(args, objectTypeID)
	}
	if objectTypeKey != "" {
		b.WriteString(` AND object_type_key = ?`)
		args = append(args, objectTypeKey)
	}
	if len(allowedIDs) > 0 {
		b.WriteString(` AND object_id IN (`)
		b.WriteString(strings.TrimRight(strings.Repeat("?,", len(allowedIDs)), ","))
		b.WriteByte(')')
		for _, id := range allowedIDs {
			args = append(args, id)
		}
	}
	b.WriteString(` ORDER BY bm25(object_records_fts), object_id LIMIT ? OFFSET ?`)
	args = append(args, limit+1, offset)

	rows, err := idx.db.QueryContext(ctx, b.String(), args...)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	ids := make([]string, 0, min(limit, 32))
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, false, err
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return nil, false, err
	}
	hasMore := false
	if len(ids) > limit {
		ids = ids[:limit]
		hasMore = true
	}
	return ids, hasMore, nil
}

func isHangulSyllable(r rune) bool {
	return r >= 0xAC00 && r <= 0xD7A3
}

// hangulBigrams extracts space-separated 2-syllable bigrams from every
// contiguous Hangul syllable run of length >= 2.
func hangulBigrams(text string) string {
	var grams []string
	var run []rune
	flush := func() {
		for i := 0; i+1 < len(run); i++ {
			grams = append(grams, string(run[i:i+2]))
		}
		run = run[:0]
	}
	for _, r := range text {
		if isHangulSyllable(r) {
			run = append(run, r)
		} else if len(run) > 0 {
			flush()
		}
	}
	if len(run) > 0 {
		flush()
	}
	return strings.Join(grams, " ")
}

// buildFTS5Query converts free-text user input into a safe FTS5 query.
// Contiguous Hangul runs of length >= 2 use FTS5 phrase queries over ko_grams
// so Korean compound words match anywhere without false positives; non-Hangul
// and 1-char segments use quoted unicode61 prefix queries over title and body.
func buildFTS5Query(raw string) string {
	fields := strings.Fields(raw)
	if len(fields) == 0 {
		return ""
	}
	terms := make([]string, 0, len(fields))
	for _, field := range fields {
		cleaned := strings.ReplaceAll(field, `"`, "")
		cleaned = strings.TrimRight(cleaned, "*")
		if cleaned == "" {
			continue
		}
		var seg []rune
		inHangul := false
		flush := func() {
			if len(seg) == 0 {
				return
			}
			if inHangul && len(seg) >= 2 {
				grams := make([]string, 0, len(seg)-1)
				for i := 0; i+1 < len(seg); i++ {
					grams = append(grams, string(seg[i:i+2]))
				}
				terms = append(terms, `ko_grams:"`+strings.Join(grams, " ")+`"`)
			} else {
				terms = append(terms, `{title body}:"`+string(seg)+`"*`)
			}
			seg = seg[:0]
		}
		for _, r := range cleaned {
			h := isHangulSyllable(r)
			if len(seg) > 0 && h != inHangul {
				flush()
			}
			inHangul = h
			seg = append(seg, r)
		}
		flush()
	}
	return strings.Join(terms, " ")
}

func extractSearchBody(payloadJSON string) string {
	if payloadJSON == "" || payloadJSON == "{}" {
		return ""
	}
	dec := json.NewDecoder(strings.NewReader(payloadJSON))
	dec.UseNumber()
	var root any
	if err := dec.Decode(&root); err != nil {
		return ""
	}
	var parts []string
	collectSearchValues(root, &parts)
	return strings.Join(parts, " ")
}

func collectSearchValues(v any, out *[]string) {
	switch val := v.(type) {
	case string:
		if s := strings.TrimSpace(val); s != "" {
			*out = append(*out, s)
		}
	case json.Number:
		*out = append(*out, val.String())
	case float64:
		*out = append(*out, strconv.FormatFloat(val, 'f', -1, 64))
	case bool:
		*out = append(*out, strconv.FormatBool(val))
	case []any:
		for _, item := range val {
			collectSearchValues(item, out)
		}
	case map[string]any:
		for _, item := range val {
			collectSearchValues(item, out)
		}
	}
}
