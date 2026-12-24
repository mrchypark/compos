package kernel

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/mrchypark/compos/internal/store"
	"github.com/mrchypark/rhiza"
)

type Executor struct {
	store          *store.Store
	now            func() time.Time
	rhizaCommit    func(context.Context, string, Actor, Command, []rhiza.SQLStatement, effect, string) (Receipt, error)
	rhizaSecondary []effect
	workObjects    map[string]*workPendingObject
	workSequences  *workSequenceReservations
	workResults    map[string]WorkChangeResult
}

func NewStoreExecutor(s *store.Store) *Executor {
	return &Executor{now: time.Now, store: s}
}

type effect struct {
	aggregate     Aggregate
	event         string
	payload       map[string]any
	journal       []journalFact
	outboxEvent   string
	outboxPayload map[string]any
}

func (e *Executor) Execute(ctx context.Context, principal string, c Command) (Receipt, error) {
	if err := validateExecution(principal, c); err != nil {
		return Receipt{}, err
	}
	actor, err := resolveActor(principal, c)
	if err != nil {
		return Receipt{}, err
	}
	return e.executeRhiza(ctx, principal, actor, c)
}

func validateExecution(principal string, c Command) error {
	if err := ValidateCommand(c); err != nil {
		return err
	}
	if _, err := intentDigestV2(c.Payload); err != nil {
		return reject("validation_failed", "payload must be unambiguous JSON")
	}
	if principal == "" {
		return reject("unauthenticated", "authenticated principal is required")
	}
	if (c.CommandType == "function.record_result" || c.CommandType == "agent.record_result") && c.Causation.Source != "adapter_reducer" {
		return reject("forbidden", "external runtime result commands require adapter_reducer causation")
	}
	return nil
}

func checkRequiredPreconditions(c Command) error {
	d, _ := definition(c.CommandType)
	for _, required := range d.RequiredPreconditions {
		found := false
		for _, p := range c.Preconditions {
			if p.AggregateType == required && (required != c.Target.AggregateType || c.Target.AggregateID == nil || p.AggregateID == *c.Target.AggregateID) {
				found = true
			}
		}
		if !found {
			return reject("precondition_failed", c.CommandType+" requires a "+required+" precondition")
		}
	}
	return nil
}

func validateAutomationStringList(name string, value any) error {
	values, ok := value.([]any)
	if !ok || len(values) > 64 {
		return reject("schema_mismatch", "automation trigger "+name+" must be an array of at most 64 strings")
	}
	for _, raw := range values {
		text, ok := raw.(string)
		if !ok || strings.TrimSpace(text) == "" {
			return reject("schema_mismatch", "automation trigger "+name+" must contain non-empty strings")
		}
		if name == "allowed_causation_sources" && !map[string]bool{"api": true, "automation": true, "adapter_reducer": true}[text] {
			return reject("schema_mismatch", "automation trigger allowed_causation_sources contains an unsupported source")
		}
	}
	return nil
}

func cardinalitySides(c string) []string {
	switch c {
	case "one_to_one":
		return []string{"from", "to"}
	case "one_to_many":
		return []string{"to"}
	case "many_to_one":
		return []string{"from"}
	}
	return nil
}

func makeEffect(id, kind string, version int64, event string, payload map[string]any) effect {
	return effect{aggregate: Aggregate{kind, id, version}, event: event, payload: payload}
}

func timestamp(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }
func newID(prefix string) string   { return prefix + "_" + uuid.NewString() }
func aggregateID(prefix, commandID string) string {
	return prefix + "_" + strings.ReplaceAll(commandID, "-", "")
}

func digestJSON(raw []byte) string {
	var v any
	if json.Unmarshal(raw, &v) == nil {
		raw = []byte(canonical(v))
	}
	sum := sha256.Sum256(raw)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func schemaDigest(version int64, field, relation, state string) string {
	return digestJSON([]byte(canonical(map[string]any{"schema_version": version, "field_schema": jsonValue(field), "relation_schema": jsonValue(relation), "state_machine_id": nullable(state)})))
}

func nullable(s string) any {
	if s == "" {
		return nil
	}
	return s
}

func jsonValue(raw string) any { var v any; _ = json.Unmarshal([]byte(raw), &v); return v }
func canonical(v any) string   { b, _ := json.Marshal(v); return string(b) }

func mapSQLError(err error) error {
	message := strings.ToLower(err.Error())
	if strings.Contains(message, "unique") || strings.Contains(message, "constraint") {
		return reject("validation_failed", "database constraint rejected the command")
	}
	return err
}
