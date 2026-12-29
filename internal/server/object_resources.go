package server

import (
	"bytes"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"

	"github.com/mrchypark/compos/internal/kernel"
	"github.com/mrchypark/compos/internal/store"
)

func (s *Server) registerObjectKeyRoutes() {
	base := "/api/v1/workspaces/{workspace_id}/collections/{object_key}"
	for _, route := range []struct {
		pattern string
		handler http.HandlerFunc
	}{
		{"GET " + base, s.listTypedObjects},
		{"POST " + base, s.createTypedObject},
		{"PATCH " + base + "/{object_id}", s.updateTypedObject},
		{"POST " + base + "/{object_id}/transition", s.transitionTypedObject},
		{"DELETE " + base + "/{object_id}", s.archiveTypedObject},
	} {
		s.mux.HandleFunc(route.pattern, s.resolveObjectKey(route.handler))
	}
}

func (s *Server) resolveObjectKey(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var id string
		err := s.store.ReadRow(r.Context(), store.ReadLinearizable, `SELECT id FROM object_types WHERE workspace_id=? AND key=? AND archived_at IS NULL`, r.PathValue("workspace_id"), r.PathValue("object_key")).Scan(&id)
		if errors.Is(err, sql.ErrNoRows) {
			problem(w, http.StatusNotFound, "not_found", "request", false, "object type not found")
			return
		}
		if err != nil {
			dbError(w, err)
			return
		}
		r.SetPathValue("object_type_id", id)
		next(w, r)
	}
}

const (
	maxRecordScopeIDs   = 199
	maxRecordScopeBytes = 65536
)

// parseRecordScope accepts only Exposure's parenthesized disjunction of id equality terms.
func parseRecordScope(filter string) ([]string, error) {
	if len(filter) > maxRecordScopeBytes {
		return nil, errors.New("filter exceeds 65536 bytes")
	}
	first, rest, err := parseRecordScopeGroup(filter)
	if err != nil {
		return nil, err
	}
	if rest == "" {
		return first, nil
	}
	if !strings.HasPrefix(rest, "&&") {
		return nil, errors.New("unsupported filter")
	}
	second, rest, err := parseRecordScopeGroup(strings.TrimSpace(rest[2:]))
	if err != nil || rest != "" || len(first)+len(second) > maxRecordScopeIDs+1 {
		return nil, errors.New("unsupported filter")
	}
	if len(first) == 0 || len(second) == 0 {
		return []string{}, nil
	}
	allowed := make(map[string]struct{}, len(second))
	for _, id := range second {
		allowed[id] = struct{}{}
	}
	intersection := make([]string, 0, len(first))
	for _, id := range first {
		if _, ok := allowed[id]; ok {
			intersection = append(intersection, id)
		}
	}
	return intersection, nil
}

func isAlwaysFalseClause(clause string) bool {
	s := strings.TrimSpace(clause)
	if strings.EqualFold(s, "false") {
		return true
	}
	var left, right string
	if parts := strings.Split(s, "=="); len(parts) == 2 {
		left, right = strings.TrimSpace(parts[0]), strings.TrimSpace(parts[1])
	} else if parts := strings.Split(s, "="); len(parts) == 2 {
		left, right = strings.TrimSpace(parts[0]), strings.TrimSpace(parts[1])
	} else {
		return false
	}
	return (left == "1" && right == "0") || (left == "0" && right == "1")
}

func parseBareAlwaysFalseGroup(filter string) (string, bool) {
	head, rest := filter, ""
	if idx := strings.Index(filter, "&&"); idx >= 0 {
		head, rest = filter[:idx], strings.TrimSpace(filter[idx:])
	} else if idx := strings.Index(filter, "||"); idx >= 0 {
		head, rest = filter[:idx], strings.TrimSpace(filter[idx:])
	}
	if !isAlwaysFalseClause(head) {
		return "", false
	}
	return rest, true
}

func parseRecordScopeGroup(filter string) ([]string, string, error) {
	filter = strings.TrimSpace(filter)
	if filter == "" {
		return nil, "", errors.New("unsupported filter")
	}
	if filter[0] != '(' {
		if rest, ok := parseBareAlwaysFalseGroup(filter); ok {
			return []string{}, rest, nil
		}
		return nil, "", errors.New("unsupported filter")
	}
	if len(filter) < 3 {
		return nil, "", errors.New("unsupported filter")
	}
	inString, escaped, close := false, false, -1
	for i := 1; i < len(filter); i++ {
		if inString {
			if escaped {
				escaped = false
			} else if filter[i] == '\\' {
				escaped = true
			} else if filter[i] == '"' {
				inString = false
			}
			continue
		}
		if filter[i] == '"' {
			inString = true
		} else if filter[i] == ')' {
			close = i
			break
		}
	}
	if close < 0 || inString || escaped {
		return nil, "", errors.New("unsupported filter")
	}
	group, rest := filter[:close+1], strings.TrimSpace(filter[close+1:])
	inner := strings.TrimSpace(group[1 : len(group)-1])
	if isAlwaysFalseClause(inner) {
		return []string{}, rest, nil
	}
	ids := make([]string, 0, 4)
	for {
		inner = strings.TrimSpace(inner)
		if !strings.HasPrefix(inner, "id") {
			return nil, "", errors.New("unsupported filter")
		}
		inner = strings.TrimSpace(inner[2:])
		if !strings.HasPrefix(inner, "=") {
			return nil, "", errors.New("unsupported filter")
		}
		inner = strings.TrimSpace(inner[1:])
		if len(inner) == 0 || inner[0] != '"' {
			return nil, "", errors.New("unsupported filter")
		}
		end := 1
		for end < len(inner) {
			if inner[end] == '\\' {
				end += 2
				continue
			}
			if inner[end] == '"' {
				break
			}
			end++
		}
		if end >= len(inner) {
			return nil, "", errors.New("unsupported filter")
		}
		id, err := strconv.Unquote(inner[:end+1])
		if err != nil || id == "" {
			return nil, "", errors.New("unsupported filter")
		}
		ids = append(ids, id)
		if len(ids) > maxRecordScopeIDs {
			return nil, "", fmt.Errorf("filter exceeds %d IDs", maxRecordScopeIDs)
		}
		inner = strings.TrimSpace(inner[end+1:])
		if inner == "" {
			return ids, rest, nil
		}
		if !strings.HasPrefix(inner, "||") {
			return nil, "", errors.New("unsupported filter")
		}
		inner = inner[2:]
	}
}

func (s *Server) listTypedObjects(w http.ResponseWriter, r *http.Request) {
	filters := r.URL.Query()["filter"]
	if len(filters) != 1 {
		problem(w, http.StatusBadRequest, "invalid_request", "validation", false, "exactly one filter is required")
		return
	}
	ids, err := parseRecordScope(filters[0])
	if err != nil {
		problem(w, http.StatusBadRequest, "invalid_request", "validation", false, err.Error())
		return
	}
	workspace, objectTypeID := r.PathValue("workspace_id"), r.PathValue("object_type_id")
	limit, offset := boundedInt(r, "limit", 50, 1, 100), boundedInt(r, "offset", 0, 0, 1<<30)
	if q := strings.TrimSpace(r.URL.Query().Get("q")); q != "" {
		if len(ids) == 0 {
			write(w, http.StatusOK, map[string]any{"data": []any{}, "page": map[string]any{"next_cursor": nil}, "consistency": consistency("canonical_stale_bounded")})
			return
		}
		matchedIDs, hasMore, err := s.recordFTS.Search(r.Context(), workspace, objectTypeID, "", ids, q, limit, offset)
		if err != nil {
			dbError(w, err)
			return
		}
		data := make([]any, 0, len(matchedIDs))
		for _, id := range matchedIDs {
			item, err := s.object(r.Context(), workspace, id)
			if errors.Is(err, sql.ErrNoRows) {
				continue
			}
			if err != nil {
				dbError(w, err)
				return
			}
			data = append(data, item)
		}
		var next any
		if hasMore {
			next = offset + limit
		}
		write(w, http.StatusOK, map[string]any{"data": data, "page": map[string]any{"next_cursor": next}, "consistency": consistency("canonical_stale_bounded")})
		return
	}
	query := `SELECT i.id,i.title,i.payload_json,i.state_key,i.object_type_schema_version,i.version,i.created_at,i.updated_at,t.key
		FROM object_instances i JOIN object_types t ON t.workspace_id=i.workspace_id AND t.id=i.object_type_id
		WHERE i.workspace_id=? AND t.id=? AND t.archived_at IS NULL AND i.archived_at IS NULL`
	args := []any{workspace, objectTypeID}
	if len(ids) == 0 {
		query += ` AND 1=0`
	} else {
		query += ` AND i.id IN (` + strings.TrimRight(strings.Repeat("?,", len(ids)), ",") + `)`
		for _, id := range ids {
			args = append(args, id)
		}
	}
	query += ` ORDER BY i.updated_at DESC,i.id LIMIT ? OFFSET ?`
	args = append(args, limit+1, offset)
	rows, err := s.store.ReadRows(r.Context(), store.ReadLocal, query, args...)
	if err != nil {
		dbError(w, err)
		return
	}
	defer rows.Close()
	data := []any{}
	for rows.Next() {
		var id, title, payload, typeKey, created, updated string
		var state sql.NullString
		var schemaVersion, version int64
		if err := rows.Scan(&id, &title, &payload, &state, &schemaVersion, &version, &created, &updated, &typeKey); err != nil {
			dbError(w, err)
			return
		}
		data = append(data, map[string]any{"id": id, "object_type_id": objectTypeID, "object_type_key": typeKey, "object_type_schema_version": schemaVersion, "title": title, "values": raw(payload), "state_key": nullableString(state.String), "version": version, "created_at": created, "updated_at": updated})
	}
	if err := rows.Err(); err != nil {
		dbError(w, err)
		return
	}
	var next any
	if len(data) > limit {
		data = data[:limit]
		next = offset + limit
	}
	write(w, http.StatusOK, map[string]any{"data": data, "page": map[string]any{"next_cursor": next}, "consistency": consistency("canonical_stale_bounded")})
}

type typedObjectBody struct {
	Title           string         `json:"title"`
	Values          map[string]any `json:"values"`
	ToState         string         `json:"to_state"`
	Reason          string         `json:"reason"`
	Force           bool           `json:"force"`
	IdempotencyKey  string         `json:"idempotency_key"`
	ExpectedVersion int64          `json:"expected_version"`
}

func (s *Server) createTypedObject(w http.ResponseWriter, r *http.Request) {
	var body typedObjectBody
	if !decodeTypedObjectBody(w, r, &body) {
		return
	}
	if strings.TrimSpace(body.Title) == "" || strings.TrimSpace(body.IdempotencyKey) == "" {
		problem(w, http.StatusBadRequest, "invalid_request", "validation", false, "title and idempotency_key are required")
		return
	}
	workspace, typeID := r.PathValue("workspace_id"), r.PathValue("object_type_id")
	var typeKey string
	if err := s.store.ReadRow(r.Context(), store.ReadLinearizable, `SELECT key FROM object_types WHERE workspace_id=? AND id=? AND archived_at IS NULL`, workspace, typeID).Scan(&typeKey); errors.Is(err, sql.ErrNoRows) {
		problem(w, http.StatusNotFound, "not_found", "request", false, "object type not found")
		return
	} else if err != nil {
		dbError(w, err)
		return
	}
	payloadValue := map[string]any{"object_type_key": typeKey, "title": body.Title}
	if body.Values != nil {
		payloadValue["values"] = body.Values
	}
	payload, _ := json.Marshal(payloadValue)
	s.executeTypedObjectCommand(w, r, kernel.Command{IdempotencyKey: body.IdempotencyKey, WorkspaceID: workspace, CommandType: "object.create", Target: kernel.Target{AggregateType: "object_instance"}, Preconditions: []kernel.Precondition{}, Payload: payload, Causation: requestCausation(r)})
}

func (s *Server) updateTypedObject(w http.ResponseWriter, r *http.Request) {
	var body typedObjectBody
	if !decodeTypedObjectBody(w, r, &body) {
		return
	}
	if strings.TrimSpace(body.IdempotencyKey) == "" || body.ExpectedVersion < 1 || (strings.TrimSpace(body.Title) == "" && body.Values == nil) {
		problem(w, http.StatusBadRequest, "invalid_request", "validation", false, "idempotency_key, positive expected_version, and title or values are required")
		return
	}
	payload := map[string]any{}
	if body.Title != "" {
		payload["title"] = body.Title
	}
	if body.Values != nil {
		payload["values"] = body.Values
	}
	s.typedObjectCommand(w, r, body, "object.update", payload)
}

func (s *Server) transitionTypedObject(w http.ResponseWriter, r *http.Request) {
	var body typedObjectBody
	if !decodeTypedObjectBody(w, r, &body) {
		return
	}
	if body.Force {
		problem(w, http.StatusBadRequest, "invalid_request", "validation", false, "force is not allowed on a normal move")
		return
	}
	if strings.TrimSpace(body.IdempotencyKey) == "" || body.ExpectedVersion < 1 || strings.TrimSpace(body.ToState) == "" {
		problem(w, http.StatusBadRequest, "invalid_request", "validation", false, "idempotency_key, positive expected_version, and to_state are required")
		return
	}
	payload := map[string]any{"to_state": body.ToState}
	if strings.TrimSpace(body.Reason) != "" {
		payload["reason"] = body.Reason
	}
	s.typedObjectCommand(w, r, body, "object.move", payload)
}

func (s *Server) archiveTypedObject(w http.ResponseWriter, r *http.Request) {
	var body typedObjectBody
	if !decodeTypedObjectBody(w, r, &body) {
		return
	}
	if strings.TrimSpace(body.IdempotencyKey) == "" || body.ExpectedVersion < 1 {
		problem(w, http.StatusBadRequest, "invalid_request", "validation", false, "idempotency_key and positive expected_version are required")
		return
	}
	s.typedObjectCommand(w, r, body, "object.delete", map[string]any{"hard": false})
}

func decodeTypedObjectBody(w http.ResponseWriter, r *http.Request, body *typedObjectBody) bool {
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil || rejectDuplicateJSONKeys(raw) != nil {
		problem(w, http.StatusBadRequest, "invalid_request", "validation", false, "invalid JSON request")
		return false
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(body); err != nil {
		problem(w, http.StatusBadRequest, "invalid_request", "validation", false, "invalid JSON request")
		return false
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		problem(w, http.StatusBadRequest, "invalid_request", "validation", false, "invalid JSON request")
		return false
	}
	return true
}

func rejectDuplicateJSONKeys(raw []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := checkJSONKeys(decoder, 0); err != nil {
		return err
	}
	if _, err := decoder.Token(); !errors.Is(err, io.EOF) {
		return errors.New("invalid JSON request")
	}
	return nil
}

func checkJSONKeys(decoder *json.Decoder, depth int) error {
	if depth > 100 {
		return errors.New("JSON nesting exceeds 100 levels")
	}
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	delim, ok := token.(json.Delim)
	if !ok {
		return nil
	}
	switch delim {
	case '{':
		keys := make(map[string]struct{})
		for decoder.More() {
			token, err := decoder.Token()
			if err != nil {
				return err
			}
			key, ok := token.(string)
			if !ok {
				return errors.New("invalid JSON object key")
			}
			if depth == 0 {
				key = strings.ToLower(key)
			}
			if _, exists := keys[key]; exists {
				return errors.New("duplicate or case-colliding JSON key")
			}
			keys[key] = struct{}{}
			if err := checkJSONKeys(decoder, depth+1); err != nil {
				return err
			}
		}
		_, err = decoder.Token()
		return err
	case '[':
		for decoder.More() {
			if err := checkJSONKeys(decoder, depth+1); err != nil {
				return err
			}
		}
		_, err = decoder.Token()
		return err
	default:
		return errors.New("invalid JSON structure")
	}
}

func (s *Server) typedObjectCommand(w http.ResponseWriter, r *http.Request, body typedObjectBody, commandType string, payloadValue any) {
	workspace, typeID, objectID := r.PathValue("workspace_id"), r.PathValue("object_type_id"), r.PathValue("object_id")
	var exists int
	if err := s.store.ReadRow(r.Context(), store.ReadLinearizable, `SELECT 1 FROM object_instances WHERE workspace_id=? AND id=? AND object_type_id=?`, workspace, objectID, typeID).Scan(&exists); errors.Is(err, sql.ErrNoRows) {
		problem(w, http.StatusNotFound, "not_found", "request", false, "object not found")
		return
	} else if err != nil {
		dbError(w, err)
		return
	}
	payload, _ := json.Marshal(payloadValue)
	s.executeTypedObjectCommand(w, r, kernel.Command{IdempotencyKey: body.IdempotencyKey, WorkspaceID: workspace, CommandType: commandType, Target: kernel.Target{AggregateType: "object_instance", AggregateID: &objectID}, Preconditions: []kernel.Precondition{{AggregateType: "object_instance", AggregateID: objectID, ExpectedVersion: body.ExpectedVersion}}, Payload: payload, Causation: requestCausation(r)})
}

func requestCausation(r *http.Request) kernel.Causation {
	c := kernel.Causation{Source: "api"}
	applyCausationHeaders(r, &c)
	return c
}

func applyCausationHeaders(r *http.Request, causation *kernel.Causation) {
	if causation.AttemptID == nil {
		if v := strings.TrimSpace(r.Header.Get("X-Attempt-ID")); v != "" {
			causation.AttemptID = &v
		}
	}
	if causation.EventID == nil {
		if v := strings.TrimSpace(r.Header.Get("X-Causation-Event-ID")); v != "" {
			causation.EventID = &v
		}
	}
}

func (s *Server) workspaceSchema(w http.ResponseWriter, r *http.Request) {
	workspace := r.PathValue("workspace_id")
	typeRows, err := s.store.ReadRows(r.Context(), store.ReadLocal, `SELECT id,key,singular,plural,schema_version,field_schema_json,relation_schema_json,state_machine_id,version FROM object_types WHERE workspace_id=? AND archived_at IS NULL ORDER BY key`, workspace)
	if err != nil {
		dbError(w, err)
		return
	}
	defer typeRows.Close()
	tables := []any{}
	for typeRows.Next() {
		var id, key, singular, plural, field, relation string
		var schemaVersion, version int64
		var state sql.NullString
		if err := typeRows.Scan(&id, &key, &singular, &plural, &schemaVersion, &field, &relation, &state, &version); err != nil {
			dbError(w, err)
			return
		}
		var fieldSchema map[string]any
		_ = json.Unmarshal([]byte(field), &fieldSchema)
		table := map[string]any{
			"id":               id,
			"key":              key,
			"singular":         singular,
			"plural":           plural,
			"schema_version":   schemaVersion,
			"version":          version,
			"field_schema":     raw(field),
			"relation_schema":  raw(relation),
			"state_machine_id": nullString(state),
			"columns":          schemaColumns(fieldSchema),
			"object_routes":    objectRoutes(workspace, id, key),
		}
		if machine, ok := fieldSchema["state_machine"]; ok {
			table["state_machine"] = machine
		}
		tables = append(tables, table)
	}
	if err := typeRows.Err(); err != nil {
		dbError(w, err)
		return
	}

	relRows, err := s.store.ReadRows(r.Context(), store.ReadLocal, `SELECT id,key,version,from_object_type_id,to_object_type_id,cardinality,required FROM relation_definitions WHERE workspace_id=? AND archived_at IS NULL ORDER BY key,id`, workspace)
	if err != nil {
		dbError(w, err)
		return
	}
	defer relRows.Close()
	relations := []any{}
	for relRows.Next() {
		var id, key, from, to, cardinality string
		var version int64
		var required int
		if err := relRows.Scan(&id, &key, &version, &from, &to, &cardinality, &required); err != nil {
			dbError(w, err)
			return
		}
		relations = append(relations, map[string]any{
			"id":                  id,
			"key":                 key,
			"version":             version,
			"from_object_type_id": from,
			"to_object_type_id":   to,
			"cardinality":         cardinality,
			"required":            required == 1,
		})
	}
	if err := relRows.Err(); err != nil {
		dbError(w, err)
		return
	}
	write(w, http.StatusOK, map[string]any{"workspace_id": workspace, "tables": tables, "relations": relations, "links": relations})
}

func objectRoutes(workspace, id, key string) map[string]any {
	base := "/api/v1/workspaces/" + url.PathEscape(workspace)
	routes := func(collection string) []map[string]string {
		return []map[string]string{
			{"method": "GET", "path": collection},
			{"method": "POST", "path": collection},
			{"method": "PATCH", "path": collection + "/{object_id}"},
			{"method": "POST", "path": collection + "/{object_id}/transition"},
			{"method": "DELETE", "path": collection + "/{object_id}"},
		}
	}
	result := map[string]any{"id": routes(base + "/object-types/" + url.PathEscape(id) + "/objects")}
	if key != "" && key != "." && key != ".." {
		result["key"] = routes(base + "/collections/" + url.PathEscape(key))
	}
	return result
}

func schemaColumns(fieldSchema map[string]any) []map[string]any {
	props, _ := fieldSchema["properties"].(map[string]any)
	requiredSet := map[string]bool{}
	if req, ok := fieldSchema["required"].([]any); ok {
		for _, item := range req {
			if name, ok := item.(string); ok {
				requiredSet[name] = true
			}
		}
	}
	names := make([]string, 0, len(props))
	for name := range props {
		names = append(names, name)
	}
	sort.Strings(names)
	columns := make([]map[string]any, 0, len(names))
	for _, name := range names {
		prop, _ := props[name].(map[string]any)
		col := map[string]any{"name": name, "required": requiredSet[name]}
		for _, key := range []string{"type", "field_type", "format", "enum", "items", "uniqueItems", "readOnly"} {
			if val, exists := prop[key]; exists {
				col[key] = val
			}
		}
		columns = append(columns, col)
	}
	return columns
}

func (s *Server) executeTypedObjectCommand(w http.ResponseWriter, r *http.Request, command kernel.Command) {
	// Match the ledger scope without delimiter ambiguity or cross-principal ID collisions.
	scope, _ := json.Marshal([]string{command.WorkspaceID, principal(r), command.IdempotencyKey})
	command.CommandID = fmt.Sprintf("cmd_typed_%x", sha256.Sum256(scope))
	receipt, err := s.kernel.Execute(r.Context(), principal(r), command)
	if err != nil {
		commandError(w, err)
		return
	}
	s.wakeWorkflow()
	write(w, http.StatusOK, map[string]any{"command_id": receipt.CommandID, "outcome": receipt.Outcome, "aggregate": receipt.Aggregate, "projection": map[string]any{"workspace_id": receipt.WorkspaceID, "projection_sequence": receipt.ProjectionSequence}})
}
