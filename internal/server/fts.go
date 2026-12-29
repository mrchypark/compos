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

// recordFTSIndex maintains a node-local derived SQLite FTS5 index over active
// object_instances. Because Rhiza forbids virtual tables inside its replicated
// SQLite state, this index lives purely in process memory and refreshes lazily
// whenever the local Rhiza AppliedSlot advances (or on checkpoint restore).
type recordFTSIndex struct {
	store           *store.Store
	mu              sync.Mutex
	db              *sql.DB
	synced          bool
	lastAppliedSlot uint64
}

func newRecordFTSIndex(s *store.Store) *recordFTSIndex {
	return &recordFTSIndex{store: s}
}

func (idx *recordFTSIndex) Close() error {
	idx.mu.Lock()
	defer idx.mu.Unlock()
	if idx.db != nil {
		err := idx.db.Close()
		idx.db = nil
		idx.synced = false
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
			tokenize = 'unicode61 remove_diacritics 2'
		)`); err != nil {
		_ = db.Close()
		return fmt.Errorf("create record FTS5 table: %w", err)
	}
	idx.db = db
	return nil
}

func (idx *recordFTSIndex) syncLocked(ctx context.Context) error {
	if err := idx.ensureOpenLocked(); err != nil {
		return err
	}
	var probe int
	row := idx.store.ReadRow(ctx, store.ReadLocal, `SELECT 1`)
	if err := row.Scan(&probe); err != nil {
		return err
	}
	tip := row.Version().AppliedSlot
	if idx.synced && tip > 0 && tip == idx.lastAppliedSlot {
		return nil
	}
	rows, err := idx.store.ReadRows(ctx, store.ReadLocal, `
		SELECT i.id, i.workspace_id, i.object_type_id, t.key, i.title, i.payload_json
		FROM object_instances i
		JOIN object_types t ON t.workspace_id = i.workspace_id AND t.id = i.object_type_id
		WHERE i.archived_at IS NULL AND t.archived_at IS NULL`)
	if err != nil {
		return err
	}
	defer rows.Close()
	snapshotSlot := rows.Version().AppliedSlot
	if snapshotSlot == 0 {
		snapshotSlot = tip
	}

	tx, err := idx.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `DELETE FROM object_records_fts`); err != nil {
		return err
	}
	stmt, err := tx.PrepareContext(ctx, `INSERT INTO object_records_fts(object_id, workspace_id, object_type_id, object_type_key, title, body) VALUES(?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return err
	}
	defer stmt.Close()
	for rows.Next() {
		var id, wsID, typeID, typeKey, title, payload string
		if err := rows.Scan(&id, &wsID, &typeID, &typeKey, &title, &payload); err != nil {
			return err
		}
		if _, err := stmt.ExecContext(ctx, id, wsID, typeID, typeKey, title, extractSearchBody(payload)); err != nil {
			return err
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	idx.synced = true
	idx.lastAppliedSlot = snapshotSlot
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
	if err := idx.syncLocked(ctx); err != nil {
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

// buildFTS5Query converts free-text user input into a safe FTS5 prefix-AND query.
// Every whitespace-delimited token is quoted so punctuation or FTS5 keywords
// (AND/OR/NOT/NEAR) never cause SQLite FTS5 syntax errors.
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
		terms = append(terms, `"`+cleaned+`"*`)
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
