package server

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/mrchypark/compos/internal/jsonvalue"
	"github.com/mrchypark/compos/internal/kernel"
	"github.com/mrchypark/compos/internal/store"
	"github.com/mrchypark/rhiza"
)

const (
	executorLeaseDuration = 2 * time.Minute
	executorMaxAttempts   = 8
	executorClaimBatch    = 32
	executorMaxBackoff    = 5 * time.Minute
	executorWorkspaceHdr  = "X-Compos-Workspace-Id"
	executorTimeFormat    = "2006-01-02T15:04:05.000000000Z"
)

func executorTimestamp(t time.Time) string {
	return t.UTC().Format(executorTimeFormat)
}

// ExecutorClient dispatches outbox execution requests to an external workflow executor.
type ExecutorClient interface {
	Dispatch(ctx context.Context, events []executorOutboxEvent) error
}

type httpExecutorClient struct {
	baseURL string
	token   string
	client  *http.Client
}

func newHTTPExecutorClient(baseURL, token string) (*httpExecutorClient, error) {
	parsed, err := url.Parse(strings.TrimSpace(baseURL))
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return nil, errors.New("executor URL must be an absolute HTTP(S) URL")
	}
	return &httpExecutorClient{
		baseURL: strings.TrimRight(parsed.String(), "/"),
		token:   token,
		client:  &http.Client{Timeout: 30 * time.Second},
	}, nil
}

func (c *httpExecutorClient) Dispatch(ctx context.Context, events []executorOutboxEvent) error {
	body, err := json.Marshal(map[string]any{"events": events})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/v1/events", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	response, err := c.client.Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		detail, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
		return fmt.Errorf("executor returned %s: %s", response.Status, strings.TrimSpace(string(detail)))
	}
	return validateExecutorAcknowledgement(response.Body, events)
}

func (s *Server) EnableExecutor(baseURL, token string) error {
	client, err := newHTTPExecutorClient(baseURL, token)
	if err != nil {
		return err
	}
	s.executorClient = client
	if s.executorLeaseOwner == "" {
		s.executorLeaseOwner = "exec_" + uuid.NewString()
	}
	s.executorWake = make(chan struct{}, 1)
	s.executorDone = make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	s.executorCancel = cancel
	go s.runExecutorDispatcher(ctx)
	return nil
}

type executorCallback struct {
	CallbackID         string          `json:"callback_id"`
	WorkspaceID        string          `json:"workspace_id"`
	ExecutionRequestID string          `json:"execution_request_id"`
	ExecutionID        string          `json:"execution_id"`
	ProviderKey        string          `json:"provider_key"`
	ProviderRunRef     string          `json:"provider_run_ref"`
	HandlerVersion     string          `json:"handler_version"`
	RuntimeStatus      string          `json:"runtime_status"`
	AttemptCount       int             `json:"attempt_count"`
	Result             json.RawMessage `json:"result"`
	ErrorClass         *string         `json:"error_class"`
	ErrorDetail        *string         `json:"error_detail"`
	TaskID             string          `json:"task_id,omitempty"`
	WorkflowInstanceID string          `json:"workflow_instance_id,omitempty"`
	CorrelationID      string          `json:"correlation_id,omitempty"`
	CausationID        string          `json:"causation_id,omitempty"`
	OccurredAt         string          `json:"occurred_at"`
}

func (s *Server) appendExecutorCallback(w http.ResponseWriter, r *http.Request) {
	var callback executorCallback
	if !decodeLimit(w, r, &callback, 8<<20) {
		return
	}
	if strings.TrimSpace(callback.CallbackID) == "" || strings.TrimSpace(callback.WorkspaceID) == "" || strings.TrimSpace(callback.ExecutionRequestID) == "" || strings.TrimSpace(callback.ExecutionID) == "" || strings.TrimSpace(callback.ProviderKey) == "" || strings.TrimSpace(callback.ProviderRunRef) == "" || strings.TrimSpace(callback.HandlerVersion) == "" || callback.AttemptCount < 1 || !map[string]bool{"succeeded": true, "failed": true, "cancelled": true}[callback.RuntimeStatus] {
		problem(w, http.StatusBadRequest, "validation_failed", "request", false, "callback, workspace, execution request, execution, provider, positive attempt, and terminal status are required")
		return
	}
	if _, err := time.Parse(time.RFC3339Nano, callback.OccurredAt); err != nil {
		problem(w, http.StatusBadRequest, "validation_failed", "request", false, "occurred_at must be RFC3339")
		return
	}
	streamID, principalID, requestKind, err := s.executorInvocation(r.Context(), callback)
	if errors.Is(err, sql.ErrNoRows) {
		problem(w, http.StatusNotFound, "not_found", "request", false, "function invocation does not exist")
		return
	}
	if errors.Is(err, errExecutorIdentity) {
		problem(w, http.StatusConflict, "execution_identity_conflict", "conflict", false, err.Error())
		return
	}
	if err != nil {
		dbError(w, err)
		return
	}
	payload, err := canonicalExecutorCallback(callback)
	if err != nil {
		problem(w, http.StatusBadRequest, "validation_failed", "request", false, "result must be valid JSON")
		return
	}
	var intent any
	if err := decodeNumberJSON([]byte(payload), &intent); err != nil {
		dbError(w, err)
		return
	}
	hash, err := jsonvalue.DigestV2(intent)
	if err != nil {
		dbError(w, err)
		return
	}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	id := "ain_" + uuid.NewString()
	created := false
	adapterID := kernel.DefaultExecutorAdapter
	if s.store.Kind() == "rhiza" {
		id, now, created, err = s.appendAdapterEventRhiza(r.Context(), id, callback.WorkspaceID, adapterID, callback.CallbackID, hash, payload, now)
	} else {
		err = s.store.Exec(r.Context(), "executor-inbound:"+callback.WorkspaceID+":"+callback.CallbackID, `INSERT INTO adapter_inbound_events VALUES(?,?,?,?,?,?,'appended',?)`, id, callback.WorkspaceID, adapterID, callback.CallbackID, hash, payload, now)
		if err != nil {
			var existingID, existingHash, existingAt string
			lookupErr := s.store.ReadRow(r.Context(), store.ReadLinearizable, `SELECT id,payload_hash,received_at FROM adapter_inbound_events WHERE workspace_id=? AND adapter_id=? AND inbound_event_id=?`, callback.WorkspaceID, adapterID, callback.CallbackID).Scan(&existingID, &existingHash, &existingAt)
			if lookupErr == nil && !strings.HasPrefix(existingHash, "sha256:v2:") {
				err = errors.New("legacy callback intent is unresolved")
			} else if lookupErr == nil && existingHash == hash {
				id, now, err = existingID, existingAt, nil
			} else if lookupErr == nil {
				err = errors.New("adapter event idempotency conflict")
			}
		} else {
			created = true
		}
	}
	if err != nil {
		if err.Error() == "adapter event idempotency conflict" {
			problem(w, http.StatusConflict, "idempotency_conflict", "conflict", false, "callback id was already used for different content")
			return
		}
		dbError(w, err)
		return
	}
	if !created {
		status, err := s.resolveExecutorCallback(r.Context(), callback, streamID, principalID, requestKind)
		if err != nil {
			commandError(w, err)
			return
		}
		write(w, http.StatusOK, map[string]any{"data": map[string]any{"id": id, "workspace_id": callback.WorkspaceID, "adapter_id": adapterID, "inbound_event_id": callback.CallbackID, "stream_id": streamID, "status": status, "received_at": now}})
		return
	}
	if !s.reduceExecutorCallback(w, r, callback, streamID, principalID, requestKind) {
		return
	}
	write(w, http.StatusAccepted, map[string]any{"data": map[string]any{"id": id, "workspace_id": callback.WorkspaceID, "adapter_id": adapterID, "inbound_event_id": callback.CallbackID, "stream_id": streamID, "status": "reduced", "received_at": now}})
}

func canonicalExecutorCallback(callback executorCallback) (string, error) {
	if len(callback.Result) == 0 {
		return canonical(callback), nil
	}
	decoder := json.NewDecoder(bytes.NewReader(callback.Result))
	decoder.UseNumber()
	var result any
	if err := decoder.Decode(&result); err != nil {
		return "", err
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return "", errors.New("result must contain a single JSON value")
	}
	normalized, err := json.Marshal(result)
	if err != nil {
		return "", err
	}
	callback.Result = normalized
	return canonical(callback), nil
}

func (s *Server) executorInvocation(ctx context.Context, callback executorCallback) (streamID, principalID, requestKind string, err error) {
	var handlerKey, handlerVersion string
	err = s.store.ReadRow(ctx, store.ReadLinearizable, `
		SELECT j.stream_id,j.principal_id,j.kind,json_extract(o.payload_json,'$._compos.handler_key'),json_extract(o.payload_json,'$._compos.handler_version')
		FROM journal_records j
		JOIN outbox_events o ON o.workspace_id=j.workspace_id AND o.command_id=j.command_id
		WHERE j.workspace_id=? AND j.correlation_id=? AND j.kind IN ('function.requested','agent.requested')
		  AND (j.kind='agent.requested' OR json_extract(j.payload_json,'$.binding_kind') IN ('connector','native'))
		  AND json_extract(o.payload_json,'$._compos.execution_request_id')=?
		ORDER BY j.stream_sequence LIMIT 1`, callback.WorkspaceID, callback.ExecutionRequestID, callback.ExecutionRequestID).Scan(&streamID, &principalID, &requestKind, &handlerKey, &handlerVersion)
	if err == nil && (callback.ProviderKey != handlerKey || callback.HandlerVersion != handlerVersion) {
		err = errExecutorIdentity
	}
	return
}

var errExecutorIdentity = errors.New("callback does not match the pinned handler identity")
var errExecutorTerminalConflict = errors.New("callback conflicts with the existing terminal result")

func (s *Server) reduceExecutorCallback(w http.ResponseWriter, r *http.Request, callback executorCallback, streamID, principalID, requestKind string) bool {
	status, err := s.reduceExecutorCallbackCore(r.Context(), callback, streamID, principalID, requestKind)
	if err != nil {
		if errors.Is(err, errExecutorTerminalConflict) {
			_ = s.rejectExecutorCallback(r.Context(), callback)
			problem(w, http.StatusConflict, "terminal_result_conflict", "conflict", false, err.Error())
			return false
		}
		var commandErr *kernel.CommandError
		if errors.As(err, &commandErr) {
			if definitiveCommandRejection(commandErr) {
				_ = s.rejectExecutorCallback(r.Context(), callback)
			}
			commandError(w, err)
		} else {
			dbError(w, err)
		}
		return false
	}
	if status == "rejected" {
		write(w, http.StatusOK, map[string]any{"data": map[string]any{"workspace_id": callback.WorkspaceID, "adapter_id": kernel.DefaultExecutorAdapter, "inbound_event_id": callback.CallbackID, "status": "rejected"}})
		return false
	}
	s.wakeWorkflow()
	return true
}

func (s *Server) reduceExecutorCallbackCore(ctx context.Context, callback executorCallback, streamID, principalID, requestKind string) (string, error) {
	var status string
	if err := s.store.ReadRow(ctx, store.ReadLinearizable, `SELECT status FROM adapter_inbound_events WHERE workspace_id=? AND adapter_id=? AND inbound_event_id=?`, callback.WorkspaceID, kernel.DefaultExecutorAdapter, callback.CallbackID).Scan(&status); err != nil {
		return "", err
	}
	if status == "reduced" || status == "rejected" {
		return status, nil
	}
	var workTerminal int
	if err := s.store.ReadRow(ctx, store.ReadLinearizable, `SELECT COUNT(*) FROM journal_records WHERE workspace_id=? AND stream_id=? AND kind IN ('work.satisfied','work.cancelled')`, callback.WorkspaceID, streamID).Scan(&workTerminal); err != nil {
		return "", err
	}
	if workTerminal != 0 {
		return "", &kernel.CommandError{Outcome: "precondition_failed", Message: "work stream is already terminal"}
	}
	command, output, runtimeStatus, errorClass, errorDetail := executorResultCommand(callback, streamID, requestKind)
	if converged, err := s.convergeTerminalCallback(ctx, callback, requestKind, output, runtimeStatus, errorClass, errorDetail); err != nil || converged {
		if err != nil {
			return "", err
		}
		return "reduced", nil
	}
	execute := s.kernel.Execute
	if s.executorExecute != nil {
		execute = s.executorExecute
	}
	_, err := execute(ctx, principalID, command)
	if err != nil {
		var commandErr *kernel.CommandError
		if errors.As(err, &commandErr) && commandErr.Outcome == "commit_unknown" {
			status, _, lookupErr := kernel.ResolveCommittedCommand(ctx, s.store, principalID, command)
			if lookupErr == nil && status == "committed" {
				return "reduced", nil
			}
		}
		return "", err
	}
	return "reduced", nil
}

func executorResultCommand(callback executorCallback, streamID, requestKind string) (kernel.Command, map[string]any, string, string, string) {
	output := map[string]any{}
	runtimeStatus := callback.RuntimeStatus
	errorClass, errorDetail := stringValue(callback.ErrorClass), stringValue(callback.ErrorDetail)
	if len(callback.Result) != 0 && string(callback.Result) != "null" {
		if err := decodeNumberJSON(callback.Result, &output); err != nil {
			runtimeStatus, errorClass, errorDetail = "failed", "output_contract_mismatch", "Executor result must be a JSON object"
		}
	} else if runtimeStatus == "succeeded" {
		runtimeStatus, errorClass, errorDetail = "failed", "output_contract_mismatch", "Executor result must be a JSON object"
	}
	payload := map[string]any{
		"invocation_id": callback.ExecutionRequestID, "callback_id": callback.CallbackID,
		"runtime_status": runtimeStatus, "output": output, "adapter_inbound_event_id": callback.CallbackID,
		"execution_id": callback.ExecutionID, "provider_key": callback.ProviderKey, "provider_run_ref": callback.ProviderRunRef, "handler_version": callback.HandlerVersion, "attempt_count": callback.AttemptCount,
	}
	if errorClass != "" {
		payload["error_class"] = errorClass
	}
	if errorDetail != "" {
		payload["error_detail"] = errorDetail
	}
	digest := strings.TrimPrefix(sha([]byte(callback.WorkspaceID+":"+callback.CallbackID)), "sha256:")[:32]
	eventID := callback.CallbackID
	commandType := "function.record_result"
	if requestKind == "agent.requested" {
		commandType = "agent.record_result"
	}
	command := kernel.Command{
		CommandID: "cmd_executor_" + digest, IdempotencyKey: "executor:" + callback.CallbackID,
		WorkspaceID: callback.WorkspaceID, CommandType: commandType,
		Target:        kernel.Target{AggregateType: "work_stream", AggregateID: &streamID},
		Preconditions: []kernel.Precondition{}, Payload: json.RawMessage(canonical(payload)),
		Causation: kernel.Causation{Source: "adapter_reducer", EventID: &eventID},
	}
	return command, output, runtimeStatus, errorClass, errorDetail
}

// Existing appended callbacks may have been submitted before a process died.
// Resolve them by ledger only; absence is not permission to submit again.
func (s *Server) resolveExecutorCallback(ctx context.Context, callback executorCallback, streamID, principalID, requestKind string) (string, error) {
	var state string
	if err := s.store.ReadRow(ctx, store.ReadLinearizable, `SELECT status FROM adapter_inbound_events WHERE workspace_id=? AND adapter_id=? AND inbound_event_id=?`, callback.WorkspaceID, kernel.DefaultExecutorAdapter, callback.CallbackID).Scan(&state); err != nil {
		return "", err
	}
	if state == "reduced" {
		return state, nil
	}
	command, _, _, _, _ := executorResultCommand(callback, streamID, requestKind)
	status, _, err := kernel.ResolveCommittedCommand(ctx, s.store, principalID, command)
	if err == nil && status == "committed" {
		return "reduced", nil
	}
	return "", &kernel.CommandError{Outcome: "commit_unknown", Message: "Callback outcome unresolved; do not resubmit", Retryable: false}
}

func definitiveCommandRejection(err *kernel.CommandError) bool {
	if err == nil || err.Retryable || err.RecoveryRequired {
		return false
	}
	switch err.Outcome {
	case "validation_failed", "schema_mismatch", "forbidden", "precondition_failed", "idempotency_conflict", "unsupported_storage", "automation_recursion_limit":
		return true
	default:
		return false
	}
}

func (s *Server) convergeTerminalCallback(ctx context.Context, callback executorCallback, requestKind string, output map[string]any, runtimeStatus, errorClass, errorDetail string) (bool, error) {
	kinds := "'function.succeeded','function.failed'"
	if requestKind == "agent.requested" {
		kinds = "'agent.succeeded','agent.failed'"
	}
	var raw string
	err := s.store.ReadRow(ctx, store.ReadLinearizable, `SELECT payload_json FROM journal_records WHERE workspace_id=? AND correlation_id=? AND kind IN (`+kinds+`) ORDER BY stream_sequence LIMIT 1`, callback.WorkspaceID, callback.ExecutionRequestID).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var terminal map[string]any
	if err := decodeNumberJSON([]byte(raw), &terminal); err != nil {
		return false, err
	}
	digest := callbackResultDigest(runtimeStatus, output, errorClass, errorDetail)
	storedDigest := stringValueAny(terminal["result_digest"])
	same, err := compareCallbackDigest(storedDigest, digest)
	if err != nil {
		return false, err
	}
	if !same {
		return false, errExecutorTerminalConflict
	}
	err = s.store.Exec(ctx, "executor-converged:"+callback.WorkspaceID+":"+callback.CallbackID, `UPDATE adapter_inbound_events SET status='reduced' WHERE workspace_id=? AND adapter_id=? AND inbound_event_id=? AND status='appended'`, callback.WorkspaceID, kernel.DefaultExecutorAdapter, callback.CallbackID)
	return err == nil, err
}

func compareCallbackDigest(stored, current string) (bool, error) {
	if !strings.HasPrefix(stored, "sha256:v2:") {
		return false, errors.New("legacy callback result is unresolved")
	}
	return stored == current, nil
}

func callbackResultDigest(runtimeStatus string, output map[string]any, errorClass, errorDetail string) string {
	digest, _ := jsonvalue.DigestV2(map[string]any{"runtime_status": runtimeStatus, "output": output, "error_class": errorClass, "error_detail": errorDetail})
	return digest
}

func (s *Server) rejectExecutorCallback(ctx context.Context, callback executorCallback) error {
	return s.store.Exec(ctx, "executor-rejected:"+callback.WorkspaceID+":"+callback.CallbackID, `UPDATE adapter_inbound_events SET status='rejected' WHERE workspace_id=? AND adapter_id=? AND inbound_event_id=? AND status='appended'`, callback.WorkspaceID, kernel.DefaultExecutorAdapter, callback.CallbackID)
}

func stringValue(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

func stringValueAny(value any) string {
	text, _ := value.(string)
	return text
}

func (s *Server) authorizeExecutor(w http.ResponseWriter, r *http.Request) (string, bool) {
	workspaceID := strings.TrimSpace(r.Header.Get(executorWorkspaceHdr))
	if workspaceID == "" {
		problem(w, http.StatusBadRequest, "validation_failed", "request", false, executorWorkspaceHdr+" is required")
		return "", false
	}
	return workspaceID, true
}

func (s *Server) executorObjectRecord(w http.ResponseWriter, r *http.Request) {
	workspaceID, ok := s.authorizeExecutor(w, r)
	if !ok {
		return
	}
	item, err := s.object(r.Context(), workspaceID, r.PathValue("record_id"))
	if errors.Is(err, sql.ErrNoRows) || err == nil && item["object_type_key"] != r.PathValue("object_key") {
		problem(w, http.StatusNotFound, "not_found", "request", false, "record not found")
		return
	}
	if err != nil {
		dbError(w, err)
		return
	}
	write(w, http.StatusOK, item)
}

func (s *Server) executorObjectSchema(w http.ResponseWriter, r *http.Request) {
	workspaceID, ok := s.authorizeExecutor(w, r)
	if !ok {
		return
	}
	var id, fieldSchema, relationSchema string
	var schemaVersion int64
	var stateMachine sql.NullString
	err := s.store.ReadRow(r.Context(), store.ReadLinearizable, `SELECT id,schema_version,field_schema_json,relation_schema_json,state_machine_id FROM object_types WHERE workspace_id=? AND key=? AND archived_at IS NULL`, workspaceID, r.PathValue("object_key")).Scan(&id, &schemaVersion, &fieldSchema, &relationSchema, &stateMachine)
	if errors.Is(err, sql.ErrNoRows) {
		problem(w, http.StatusNotFound, "not_found", "request", false, "object schema not found")
		return
	}
	if err != nil {
		dbError(w, err)
		return
	}
	write(w, http.StatusOK, map[string]any{"id": id, "key": r.PathValue("object_key"), "schema_version": schemaVersion, "field_schema": raw(fieldSchema), "relation_schema": raw(relationSchema), "state_machine_id": nullString(stateMachine)})
}

func (s *Server) wakeExecutor() {
	if s.executorWake == nil {
		return
	}
	select {
	case s.executorWake <- struct{}{}:
	default:
	}
}

func (s *Server) runExecutorDispatcher(ctx context.Context) {
	defer close(s.executorDone)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var cursor executorCursor
	for {
		if err := s.reducePendingExecutorCallbacks(ctx, &cursor); err != nil && !errors.Is(err, context.Canceled) {
			log.Printf("executor callback reduction failed: %v", err)
		}
		if err := s.dispatchExecutorOutbox(ctx); err != nil && !errors.Is(err, context.Canceled) {
			log.Printf("executor outbox delivery failed: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-s.executorWake:
		}
	}
}

// Keep the cursor local to the dispatcher. It is a scheduling hint, never
// evidence of completion. Restarting the process just restarts the scan.
type executorCursor struct{ received, id string }

func (s *Server) reducePendingExecutorCallbacks(ctx context.Context, cursor *executorCursor) error {
	const batch = 100
	rows, err := s.store.ReadRows(ctx, store.ReadLinearizable, `SELECT received_at,id,payload_json FROM adapter_inbound_events
 WHERE adapter_id=? AND status='appended' AND (received_at,id) > (?,?)
 ORDER BY received_at,id LIMIT ?`, kernel.DefaultExecutorAdapter, cursor.received, cursor.id, batch)
	if err != nil {
		return err
	}
	var next executorCursor
	var payloads []string
	for rows.Next() {
		var payload string
		if err := rows.Scan(&next.received, &next.id, &payload); err != nil {
			rows.Close()
			return err
		}
		payloads = append(payloads, payload)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	var first error
	failed := 0
	for _, payload := range payloads {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := s.checkPendingExecutorCallback(ctx, payload); err != nil {
			failed++
			if first == nil {
				first = err
			}
		}
	}
	*cursor = next
	if len(payloads) < batch {
		*cursor = executorCursor{}
	}
	if first != nil {
		return fmt.Errorf("%d unresolved callbacks: %w", failed, first)
	}
	return nil
}

func (s *Server) checkPendingExecutorCallback(ctx context.Context, payload string) error {
	var callback executorCallback
	if err := json.Unmarshal([]byte(payload), &callback); err != nil {
		return err
	}
	streamID, principalID, requestKind, err := s.executorInvocation(ctx, callback)
	if errors.Is(err, sql.ErrNoRows) {
		return &kernel.CommandError{Outcome: "commit_unknown", Message: "Callback invocation unresolved; do not resubmit", Retryable: false}
	}
	if err != nil {
		return err
	}
	_, err = s.resolveExecutorCallback(ctx, callback, streamID, principalID, requestKind)
	return err
}

type executorOutboxEvent struct {
	ID             string          `json:"id"`
	Name           string          `json:"name"`
	IdempotencyKey string          `json:"idempotency_key"`
	Data           json.RawMessage `json:"data"`
}

type claimedOutboxEvent struct {
	event    executorOutboxEvent
	attempts int
}

type executorAcknowledgement struct {
	Accepted bool `json:"accepted"`
	Events   []struct {
		EventID            json.RawMessage `json:"event_id"`
		ExecutionID        string          `json:"execution_id"`
		ExecutionRequestID string          `json:"execution_request_id"`
		Status             string          `json:"status"`
	} `json:"events"`
}

func executorBackoff(attempts int) time.Duration {
	if attempts <= 1 {
		return time.Second
	}
	shift := attempts - 1
	if shift > 9 {
		shift = 9
	}
	delay := time.Second << shift
	if delay > executorMaxBackoff {
		return executorMaxBackoff
	}
	return delay
}

func (s *Server) dispatchExecutorOutbox(ctx context.Context) error {
	if s.executorClient == nil {
		return nil
	}
	owner := s.executorLeaseOwner
	nowTime := time.Now().UTC()
	now := executorTimestamp(nowTime)
	leaseUntil := executorTimestamp(nowTime.Add(executorLeaseDuration))

	rows, err := s.store.ReadRows(ctx, store.ReadLinearizable, `
		SELECT id,command_id,event_type,payload_json,attempt_count
		FROM outbox_events
		WHERE status='pending'
		  AND json_type(payload_json,'$._compos.execution_request_id')='text'
		  AND (next_attempt_at IS NULL OR next_attempt_at <= ?)
		  AND (lease_until IS NULL OR lease_until < ?)
		ORDER BY created_at,id LIMIT ?`, now, now, executorClaimBatch)
	if err != nil {
		return err
	}
	var candidates []claimedOutboxEvent
	for rows.Next() {
		var item claimedOutboxEvent
		var data string
		if err := rows.Scan(&item.event.ID, &item.event.IdempotencyKey, &item.event.Name, &data, &item.attempts); err != nil {
			rows.Close()
			return err
		}
		item.event.Data = json.RawMessage(data)
		candidates = append(candidates, item)
	}
	if err := errors.Join(rows.Err(), rows.Close()); err != nil {
		return err
	}
	if len(candidates) == 0 {
		return nil
	}

	claimed := make([]claimedOutboxEvent, 0, len(candidates))
	for _, candidate := range candidates {
		ok, err := s.claimOutboxEvent(ctx, candidate.event.ID, owner, now, leaseUntil)
		if err != nil {
			if len(claimed) > 0 {
				releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
				releaseErr := s.abortPreDispatchClaims(releaseCtx, claimed, owner)
				cancel()
				return errors.Join(err, releaseErr)
			}
			return err
		}
		if ok {
			candidate.attempts++
			claimed = append(claimed, candidate)
		}
	}
	if len(claimed) == 0 {
		return nil
	}

	events := make([]executorOutboxEvent, len(claimed))
	for i, item := range claimed {
		events[i] = item.event
	}
	if err := s.executorClient.Dispatch(ctx, events); err != nil {
		releaseCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		releaseErr := s.releaseClaimedOutboxEvents(releaseCtx, claimed, owner, time.Now().UTC(), err)
		cancel()
		if releaseErr != nil {
			return errors.Join(err, releaseErr)
		}
		return err
	}
	pubCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	return s.markOutboxEventsPublished(pubCtx, claimed, owner, executorTimestamp(time.Now().UTC()))
}

func (s *Server) claimOutboxEvent(ctx context.Context, eventID, owner, now, leaseUntil string) (bool, error) {
	if s.store.Kind() == "rhiza" {
		one := int64(1)
		err := s.store.ApplyStatements(ctx, "executor-claim:"+owner+":"+eventID+":"+uuid.NewString(), []rhiza.SQLStatement{{
			SQL: `UPDATE outbox_events
				SET lease_owner=?, lease_until=?, attempt_count=attempt_count+1, updated_at=?
				WHERE id=? AND status='pending'
				  AND (next_attempt_at IS NULL OR next_attempt_at <= ?)
				  AND (lease_until IS NULL OR lease_until < ?)`,
			Args:                 []any{owner, leaseUntil, now, eventID, now, now},
			ExpectedRowsAffected: &one,
		}})
		if err != nil {
			if errors.Is(err, store.ErrMutationPreconditionFailed) {
				return false, nil
			}
			return false, err
		}
		return true, nil
	}
	claimed := false
	err := s.store.Transact(ctx, "executor-claim:"+eventID, func(tx store.Tx) error {
		res, err := tx.ExecContext(ctx, `UPDATE outbox_events
			SET lease_owner=?, lease_until=?, attempt_count=attempt_count+1, updated_at=?
			WHERE id=? AND status='pending'
			  AND (next_attempt_at IS NULL OR next_attempt_at <= ?)
			  AND (lease_until IS NULL OR lease_until < ?)`,
			owner, leaseUntil, now, eventID, now, now)
		if err != nil {
			return err
		}
		rows, err := res.RowsAffected()
		if err != nil {
			return err
		}
		claimed = rows == 1
		return nil
	})
	return claimed, err
}

func (s *Server) abortPreDispatchClaims(ctx context.Context, claimed []claimedOutboxEvent, owner string) error {
	now := executorTimestamp(time.Now().UTC())
	if s.store.Kind() == "rhiza" {
		statements := make([]rhiza.SQLStatement, 0, len(claimed))
		for _, item := range claimed {
			statements = append(statements, rhiza.SQLStatement{
				SQL:  `UPDATE outbox_events SET lease_owner=NULL, lease_until=NULL, attempt_count=CASE WHEN attempt_count>0 THEN attempt_count-1 ELSE 0 END, updated_at=? WHERE id=? AND status='pending' AND lease_owner=?`,
				Args: []any{now, item.event.ID, owner},
			})
		}
		return s.store.ApplyStatements(ctx, "executor-abort-claim:"+uuid.NewString(), statements)
	}
	return s.store.Transact(ctx, "executor-abort-claim:"+claimed[0].event.ID, func(tx store.Tx) error {
		for _, item := range claimed {
			if _, err := tx.ExecContext(ctx, `UPDATE outbox_events SET lease_owner=NULL, lease_until=NULL, attempt_count=CASE WHEN attempt_count>0 THEN attempt_count-1 ELSE 0 END, updated_at=? WHERE id=? AND status='pending' AND lease_owner=?`, now, item.event.ID, owner); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Server) markOutboxEventsPublished(ctx context.Context, claimed []claimedOutboxEvent, owner, now string) error {
	if s.store.Kind() == "rhiza" {
		one := int64(1)
		for _, item := range claimed {
			err := s.store.ApplyStatements(ctx, "executor-published:"+owner+":"+item.event.ID, []rhiza.SQLStatement{{
				SQL:                  `UPDATE outbox_events SET status='published', lease_owner=NULL, lease_until=NULL, next_attempt_at=NULL, updated_at=? WHERE id=? AND status='pending' AND lease_owner=?`,
				Args:                 []any{now, item.event.ID, owner},
				ExpectedRowsAffected: &one,
			}})
			if err != nil {
				if errors.Is(err, store.ErrMutationPreconditionFailed) {
					log.Printf("executor outbox lease lost before publish mark: event=%s owner=%s", item.event.ID, owner)
					continue
				}
				return err
			}
		}
		return nil
	}
	return s.store.Transact(ctx, "executor-published:"+claimed[0].event.ID, func(tx store.Tx) error {
		for _, item := range claimed {
			res, err := tx.ExecContext(ctx, `UPDATE outbox_events SET status='published', lease_owner=NULL, lease_until=NULL, next_attempt_at=NULL, updated_at=? WHERE id=? AND status='pending' AND lease_owner=?`, now, item.event.ID, owner)
			if err != nil {
				return err
			}
			if rows, err := res.RowsAffected(); err == nil && rows == 0 {
				log.Printf("executor outbox lease lost before publish mark: event=%s owner=%s", item.event.ID, owner)
			}
		}
		return nil
	})
}

func (s *Server) releaseClaimedOutboxEvents(ctx context.Context, claimed []claimedOutboxEvent, owner string, nowTime time.Time, dispatchErr error) error {
	now := executorTimestamp(nowTime)
	if s.store.Kind() == "rhiza" {
		one := int64(1)
		for _, item := range claimed {
			var stmt rhiza.SQLStatement
			if item.attempts >= executorMaxAttempts {
				log.Printf("executor outbox event quarantined as failed after %d attempts: event=%s err=%v", item.attempts, item.event.ID, dispatchErr)
				stmt = rhiza.SQLStatement{
					SQL:                  `UPDATE outbox_events SET status='failed', lease_owner=NULL, lease_until=NULL, next_attempt_at=NULL, updated_at=? WHERE id=? AND status='pending' AND lease_owner=?`,
					Args:                 []any{now, item.event.ID, owner},
					ExpectedRowsAffected: &one,
				}
			} else {
				nextAt := executorTimestamp(nowTime.Add(executorBackoff(item.attempts)))
				stmt = rhiza.SQLStatement{
					SQL:                  `UPDATE outbox_events SET lease_owner=NULL, lease_until=NULL, next_attempt_at=?, updated_at=? WHERE id=? AND status='pending' AND lease_owner=?`,
					Args:                 []any{nextAt, now, item.event.ID, owner},
					ExpectedRowsAffected: &one,
				}
			}
			if err := s.store.ApplyStatements(ctx, "executor-release:"+owner+":"+item.event.ID+":"+uuid.NewString(), []rhiza.SQLStatement{stmt}); err != nil {
				if errors.Is(err, store.ErrMutationPreconditionFailed) {
					log.Printf("executor outbox lease lost before release: event=%s owner=%s", item.event.ID, owner)
					continue
				}
				return err
			}
		}
		return nil
	}
	return s.store.Transact(ctx, "executor-release:"+claimed[0].event.ID, func(tx store.Tx) error {
		for _, item := range claimed {
			var res sql.Result
			var err error
			if item.attempts >= executorMaxAttempts {
				log.Printf("executor outbox event quarantined as failed after %d attempts: event=%s err=%v", item.attempts, item.event.ID, dispatchErr)
				res, err = tx.ExecContext(ctx, `UPDATE outbox_events SET status='failed', lease_owner=NULL, lease_until=NULL, next_attempt_at=NULL, updated_at=? WHERE id=? AND status='pending' AND lease_owner=?`, now, item.event.ID, owner)
			} else {
				nextAt := executorTimestamp(nowTime.Add(executorBackoff(item.attempts)))
				res, err = tx.ExecContext(ctx, `UPDATE outbox_events SET lease_owner=NULL, lease_until=NULL, next_attempt_at=?, updated_at=? WHERE id=? AND status='pending' AND lease_owner=?`, nextAt, now, item.event.ID, owner)
			}
			if err != nil {
				return err
			}
			if rows, err := res.RowsAffected(); err == nil && rows == 0 {
				log.Printf("executor outbox lease lost before release: event=%s owner=%s", item.event.ID, owner)
			}
		}
		return nil
	})
}

func validateExecutorAcknowledgement(body io.Reader, events []executorOutboxEvent) error {
	const acknowledgementLimit = 1 << 20
	payload, err := io.ReadAll(io.LimitReader(body, acknowledgementLimit+1))
	if err != nil {
		return fmt.Errorf("read executor acknowledgment: %w", err)
	}
	if len(payload) > acknowledgementLimit {
		return errors.New("executor acknowledgment exceeds 1 MiB")
	}
	var acknowledgement executorAcknowledgement
	if err := json.Unmarshal(payload, &acknowledgement); err != nil {
		return fmt.Errorf("decode executor acknowledgment: %w", err)
	}
	if !acknowledgement.Accepted {
		return errors.New("executor did not accept event batch")
	}
	expected := make(map[string]string, len(events))
	for _, event := range events {
		var data struct {
			Compos struct {
				ExecutionRequestID string `json:"execution_request_id"`
			} `json:"_compos"`
		}
		if err := json.Unmarshal(event.Data, &data); err != nil || data.Compos.ExecutionRequestID == "" {
			return fmt.Errorf("invalid executor event %s", event.ID)
		}
		if _, exists := expected[data.Compos.ExecutionRequestID]; exists {
			return fmt.Errorf("duplicate executor invocation %s", data.Compos.ExecutionRequestID)
		}
		expected[data.Compos.ExecutionRequestID] = event.ID
	}
	for _, event := range acknowledgement.Events {
		if event.ExecutionRequestID == "" || event.ExecutionID == "" || !executorExecutionStatus(event.Status) {
			return errors.New("invalid executor event acknowledgment")
		}
		expectedEventID, ok := expected[event.ExecutionRequestID]
		if !ok {
			return errors.New("foreign or duplicate executor event acknowledgment")
		}
		if len(event.EventID) != 0 {
			var eventID string
			if json.Unmarshal(event.EventID, &eventID) != nil || eventID != expectedEventID {
				return errors.New("executor event acknowledgment has mismatched event_id")
			}
		}
		delete(expected, event.ExecutionRequestID)
	}
	if len(expected) != 0 {
		return errors.New("missing executor event acknowledgment")
	}
	return nil
}

func executorExecutionStatus(status string) bool {
	return map[string]bool{"queued": true, "running": true, "retry_wait": true, "succeeded": true, "failed": true, "timed_out": true, "cancelled": true}[status]
}
