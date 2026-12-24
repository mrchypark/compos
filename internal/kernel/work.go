package kernel

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/mrchypark/compos/internal/jsonvalue"
)

type journalFact struct {
	streamID      string
	kind          string
	specRevision  string
	participant   *Actor
	correlationID string
	causationID   string
	payload       map[string]any
}

func validateSpec(kind string, spec map[string]any) error {
	switch kind {
	case "task":
		if err := onlyKeys("task spec", spec, "name", "goal", "input_schema", "output_schema", "constraints", "completion", "capability_policy", "ontology_context", "failure_policy", "data_bindings"); err != nil {
			return err
		}
		if err := validateDataBindings(spec); err != nil {
			return err
		}
		name, nameOK := spec["name"].(string)
		if !nameOK || strings.TrimSpace(name) == "" {
			return reject("schema_mismatch", "task spec.name is required")
		}
		goal, goalOK := spec["goal"].(string)
		if !goalOK || strings.TrimSpace(goal) == "" {
			return reject("schema_mismatch", "task spec.goal is required")
		}
		for _, field := range []string{"input_schema", "output_schema"} {
			schema, ok := spec[field].(map[string]any)
			if !ok || schema["type"] != "object" {
				return reject("schema_mismatch", "task spec."+field+" must be an object schema")
			}
			if err := validateRegisteredSchema("task spec."+field, schema, 0); err != nil {
				return err
			}
		}
		if constraints, exists := spec["constraints"]; exists {
			if err := validateBoundedStringList("task spec.constraints", constraints, 64); err != nil {
				return err
			}
		}
		completion, ok := spec["completion"].(map[string]any)
		if !ok {
			return reject("schema_mismatch", "task spec.completion must be an object")
		}
		if err := onlyKeys("task spec.completion", completion, "kind", "state"); err != nil {
			return err
		}
		switch completion["kind"] {
		case "object_state_equals":
			state, stateOK := completion["state"].(string)
			if !stateOK || strings.TrimSpace(state) == "" {
				return reject("schema_mismatch", "object_state_equals completion requires state")
			}
			if err := requireSchemaFields(spec["input_schema"].(map[string]any), map[string]string{"object_id": "string"}); err != nil {
				return reject("schema_mismatch", "object_state_equals task input_schema must require object_id as string")
			}
		case "submission_valid":
			if _, exists := completion["state"]; exists {
				return reject("schema_mismatch", "submission_valid completion does not accept state")
			}
		default:
			return reject("schema_mismatch", "task completion kind must be object_state_equals or submission_valid")
		}
		if policy, exists := spec["capability_policy"]; exists {
			value, ok := policy.(map[string]any)
			if !ok || onlyKeys("task spec.capability_policy", value, "allowed_function_revision_ids") != nil {
				return reject("schema_mismatch", "task spec.capability_policy must contain only allowed_function_revision_ids")
			}
			refs, exists := value["allowed_function_revision_ids"]
			if !exists {
				return reject("schema_mismatch", "task spec.capability_policy.allowed_function_revision_ids is required")
			}
			if err := validateBoundedStringList("task spec.capability_policy.allowed_function_revision_ids", refs, 128); err != nil {
				return err
			}
			if len(refs.([]any)) == 0 {
				return reject("schema_mismatch", "task spec.capability_policy.allowed_function_revision_ids must not be empty")
			}
		}
		if context, exists := spec["ontology_context"]; exists {
			value, ok := context.(map[string]any)
			if !ok || onlyKeys("task spec.ontology_context", value, "ontology_revision_ids", "concept_refs") != nil {
				return reject("schema_mismatch", "task spec.ontology_context supports ontology_revision_ids and concept_refs")
			}
			for _, field := range []string{"ontology_revision_ids", "concept_refs"} {
				if refs, exists := value[field]; exists {
					if err := validateBoundedStringList("task spec.ontology_context."+field, refs, 128); err != nil {
						return err
					}
				}
			}
		}
		if policy, exists := spec["failure_policy"]; exists {
			value, ok := policy.(map[string]any)
			if !ok || onlyKeys("task spec.failure_policy", value, "on_function_failed", "on_agent_failed") != nil {
				return reject("schema_mismatch", "task spec.failure_policy supports on_function_failed and on_agent_failed")
			}
			for _, name := range []string{"on_function_failed", "on_agent_failed"} {
				raw, exists := value[name]
				if !exists {
					continue
				}
				action, ok := raw.(map[string]any)
				if !ok || onlyKeys("task spec.failure_policy."+name, action, "action", "participant", "reason") != nil {
					return reject("schema_mismatch", "task failure policy is invalid")
				}
				switch action["action"] {
				case "route":
					participant, err := participantFrom(action["participant"])
					if err != nil || participant.Type != "human" {
						return reject("schema_mismatch", "route failure policy requires a human participant")
					}
				case "cancel":
					if _, exists := action["participant"]; exists {
						return reject("schema_mismatch", "cancel failure policy does not accept participant")
					}
				default:
					return reject("schema_mismatch", "failure policy action must be route or cancel")
				}
			}
		}
	case "function":
		if err := onlyKeys("function spec", spec, "name", "input_schema", "output_schema", "binding", "emits"); err != nil {
			return err
		}
		name, nameOK := spec["name"].(string)
		if !nameOK || strings.TrimSpace(name) == "" {
			return reject("schema_mismatch", "function spec.name is required")
		}
		inputSchema, ok := spec["input_schema"].(map[string]any)
		if !ok || inputSchema["type"] != "object" {
			return reject("schema_mismatch", "function spec.input_schema must be an object schema")
		}
		if err := validateRegisteredSchema("function spec.input_schema", inputSchema, 0); err != nil {
			return err
		}
		if output, exists := spec["output_schema"]; exists {
			outputSchema, ok := output.(map[string]any)
			if !ok || outputSchema["type"] != "object" {
				return reject("schema_mismatch", "function spec.output_schema must be an object schema")
			}
			if err := validateRegisteredSchema("function spec.output_schema", outputSchema, 0); err != nil {
				return err
			}
		}
		binding, ok := spec["binding"].(map[string]any)
		if !ok {
			return reject("schema_mismatch", "function spec.binding must be an object")
		}
		if err := validateFunctionBinding(inputSchema, binding); err != nil {
			return err
		}
		if emits, exists := spec["emits"]; exists {
			items, ok := emits.([]any)
			if !ok || len(items) > 64 {
				return reject("schema_mismatch", "function spec.emits must be an array of at most 64 Event revision IDs")
			}
			for _, item := range items {
				if value, ok := item.(string); !ok || strings.TrimSpace(value) == "" {
					return reject("schema_mismatch", "function spec.emits must contain non-empty Event revision IDs")
				}
			}
		}
	case "workflow":
		return validateWorkflowSpec(spec)
	case "participant":
		return validateAgentDefinition(spec)
	case "event":
		if err := onlyKeys("event spec", spec, "name", "payload_schema"); err != nil {
			return err
		}
		if name, ok := spec["name"].(string); !ok || strings.TrimSpace(name) == "" {
			return reject("schema_mismatch", "event spec.name is required")
		}
		payloadSchema, ok := spec["payload_schema"].(map[string]any)
		if !ok || payloadSchema["type"] != "object" {
			return reject("schema_mismatch", "event spec.payload_schema must be an object schema")
		}
		return validateRegisteredSchema("event spec.payload_schema", payloadSchema, 0)
	case "ontology":
		return validateOntologySpec(spec)
	default:
		return reject("schema_mismatch", "unsupported spec kind")
	}
	return nil
}

func validateAgentDefinition(spec map[string]any) error {
	if err := onlyKeys("agent definition", spec, "name", "instructions", "model_policy", "context_policy", "tools", "permissions", "memory_policy", "execution_policy"); err != nil {
		return err
	}
	if err := requireNonEmptyStrings(spec, "name", "instructions"); err != nil {
		return err
	}
	for _, name := range []string{"model_policy", "context_policy", "permissions", "memory_policy"} {
		if value, exists := spec[name]; exists {
			if object, ok := value.(map[string]any); !ok || len(object) > 64 {
				return reject("schema_mismatch", "agent definition."+name+" must be an object with at most 64 entries")
			}
		}
	}
	if tools, exists := spec["tools"]; exists {
		if err := validateBoundedStringList("agent definition.tools", tools, 128); err != nil {
			return err
		}
	}
	execution, ok := spec["execution_policy"].(map[string]any)
	if !ok || onlyKeys("agent definition.execution_policy", execution, "handler_key", "handler_version", "connection_id", "credential_revision", "timeout_seconds", "retry_policy") != nil {
		return reject("schema_mismatch", "agent definition.execution_policy is required")
	}
	if err := requireNonEmptyStrings(execution, "handler_key", "handler_version"); err != nil {
		return err
	}
	if err := validateCredentialPin("agent definition.execution_policy", execution); err != nil {
		return err
	}
	return validateExecutionPolicy(execution)
}

func validateFunctionBinding(inputSchema, binding map[string]any) error {
	kind, _ := binding["kind"].(string)
	switch kind {
	case "kernel_command":
		if err := onlyKeys("function spec.binding", binding, "kind", "command_type", "to_state", "force"); err != nil {
			return err
		}
		if err := requireSchemaFields(inputSchema, map[string]string{"object_id": "string", "expected_version": "integer"}); err != nil {
			return err
		}
		switch binding["command_type"] {
		case "object.move":
			toState, stateOK := binding["to_state"].(string)
			if !stateOK || strings.TrimSpace(toState) == "" {
				return reject("schema_mismatch", "object.move binding requires to_state")
			}
			if force, exists := binding["force"]; exists {
				if _, ok := force.(bool); !ok {
					return reject("schema_mismatch", "function spec.binding.force must be boolean")
				}
			}
		case "object.update":
			if _, exists := binding["to_state"]; exists {
				return reject("schema_mismatch", "object.update binding does not accept to_state")
			}
			if _, exists := binding["force"]; exists {
				return reject("schema_mismatch", "object.update binding does not accept force")
			}
			properties, _ := inputSchema["properties"].(map[string]any)
			title, hasTitle := properties["title"].(map[string]any)
			values, hasValues := properties["values"].(map[string]any)
			if !hasTitle && !hasValues {
				return reject("schema_mismatch", "object.update input requires title or values")
			}
			if hasTitle && title["type"] != "string" {
				return reject("schema_mismatch", "object.update input.title must be a string")
			}
			if hasValues && values["type"] != "object" {
				return reject("schema_mismatch", "object.update input.values must be an object")
			}
		default:
			return reject("schema_mismatch", "kernel command binding must target allowlisted object.move or object.update")
		}
	case "connector":
		if err := onlyKeys("function spec.binding", binding, "kind", "handler_version", "provider", "operation", "connection_id", "credential_revision", "timeout_seconds", "retry_policy"); err != nil {
			return err
		}
		if err := requireNonEmptyStrings(binding, "handler_version", "provider", "operation"); err != nil {
			return err
		}
		if err := validateCredentialPin("function spec.binding", binding); err != nil {
			return err
		}
		if err := validateExecutionPolicy(binding); err != nil {
			return err
		}
	case "native":
		if err := onlyKeys("function spec.binding", binding, "kind", "handler_key", "handler_version", "operation", "timeout_seconds", "retry_policy"); err != nil {
			return err
		}
		if err := requireNonEmptyStrings(binding, "handler_key", "handler_version"); err != nil {
			return err
		}
		if operation, exists := binding["operation"]; exists {
			if value, ok := operation.(string); !ok || strings.TrimSpace(value) == "" {
				return reject("schema_mismatch", "function spec.binding.operation must be a non-empty string")
			}
		}
		if err := validateExecutionPolicy(binding); err != nil {
			return err
		}
	case "composite":
		if err := onlyKeys("function spec.binding", binding, "kind", "workflow_revision_id"); err != nil {
			return err
		}
		return requireNonEmptyStrings(binding, "workflow_revision_id")
	default:
		return reject("schema_mismatch", "function spec.binding.kind must be kernel_command, connector, native, or composite")
	}
	return nil
}

func validateCredentialPin(scope string, value map[string]any) error {
	connection, hasConnection := value["connection_id"]
	if hasConnection {
		if text, ok := connection.(string); !ok || strings.TrimSpace(text) == "" {
			return reject("schema_mismatch", scope+".connection_id must be a non-empty string")
		}
	}
	if revision, supplied := value["credential_revision"]; supplied {
		if number, ok := integer(revision); !ok || number < 1 || number > maxCredentialRevision {
			return reject("schema_mismatch", scope+".credential_revision must be a positive safe integer")
		}
		if !hasConnection {
			return reject("schema_mismatch", scope+".credential_revision requires connection_id")
		}
	}
	return nil
}

const maxCredentialRevision int64 = 9007199254740991

func validateWorkflowSpec(spec map[string]any) error {
	if err := onlyKeys("workflow spec", spec, "name", "steps"); err != nil {
		return err
	}
	if name, ok := spec["name"].(string); !ok || strings.TrimSpace(name) == "" {
		return reject("schema_mismatch", "workflow spec.name is required")
	}
	steps, ok := spec["steps"].([]any)
	if !ok || len(steps) == 0 {
		return reject("schema_mismatch", "workflow spec.steps must not be empty")
	}
	count := 0
	return validateWorkflowSteps(steps, map[string]bool{}, &count, 0)
}

func validateWorkflowSteps(steps []any, ids map[string]bool, count *int, depth int) error {
	if depth > 8 {
		return reject("schema_mismatch", "workflow nesting exceeds 8 levels")
	}
	for _, raw := range steps {
		*count++
		if *count > 128 {
			return reject("schema_mismatch", "workflow may contain at most 128 steps")
		}
		step, ok := raw.(map[string]any)
		if !ok {
			return reject("schema_mismatch", "workflow step must be an object")
		}
		id, _ := step["id"].(string)
		kind, _ := step["kind"].(string)
		if !workflowIdentifier(id) || ids[id] {
			return reject("schema_mismatch", "workflow step IDs must be unique ASCII identifiers")
		}
		ids[id] = true
		switch kind {
		case "route":
			if err := onlyKeys("workflow route step", step, "id", "kind", "participant", "reason", "output_schema", "output_mapping", "data_binding_ids"); err != nil {
				return err
			}
			if _, err := participantFrom(step["participant"]); err != nil {
				return err
			}
			if output, exists := step["output_schema"]; exists {
				schema, ok := output.(map[string]any)
				if !ok || schema["type"] != "object" {
					return reject("schema_mismatch", "workflow route step.output_schema must be an object schema")
				}
				if err := validateRegisteredSchema("workflow route step.output_schema", schema, 0); err != nil {
					return err
				}
			}
			if err := validateWorkflowMapping(step, "output_mapping"); err != nil {
				return err
			}
			if raw, exists := step["data_binding_ids"]; exists {
				ids, ok := raw.([]any)
				if !ok || len(ids) == 0 || len(ids) > 32 {
					return reject("schema_mismatch", "workflow route step.data_binding_ids must contain 1 to 32 IDs")
				}
				seen := map[string]bool{}
				for _, rawID := range ids {
					bindingID, ok := rawID.(string)
					if !ok || !workflowIdentifier(bindingID) || seen[bindingID] {
						return reject("schema_mismatch", "workflow route step.data_binding_ids must be unique identifiers")
					}
					seen[bindingID] = true
				}
			}
		case "invoke":
			if err := onlyKeys("workflow invoke step", step, "id", "kind", "function_revision_id", "input_mapping", "output_mapping"); err != nil {
				return err
			}
			if value, ok := step["function_revision_id"].(string); !ok || strings.TrimSpace(value) == "" {
				return reject("schema_mismatch", "workflow invoke step.function_revision_id is required")
			}
			if err := validateWorkflowMapping(step, "input_mapping"); err != nil {
				return err
			}
			if err := validateWorkflowMapping(step, "output_mapping"); err != nil {
				return err
			}
		case "branch":
			if err := onlyKeys("workflow branch step", step, "id", "kind", "condition", "then", "else", "output_mapping"); err != nil {
				return err
			}
			if err := validateWorkflowCondition(step["condition"]); err != nil {
				return err
			}
			thenSteps, ok := step["then"].([]any)
			if !ok || len(thenSteps) == 0 {
				return reject("schema_mismatch", "workflow branch step.then must not be empty")
			}
			elseSteps, ok := step["else"].([]any)
			if !ok {
				return reject("schema_mismatch", "workflow branch step.else must be an array")
			}
			if err := validateWorkflowSteps(thenSteps, ids, count, depth+1); err != nil {
				return err
			}
			if err := validateWorkflowSteps(elseSteps, ids, count, depth+1); err != nil {
				return err
			}
			if err := validateWorkflowMapping(step, "output_mapping"); err != nil {
				return err
			}
		case "parallel":
			if err := onlyKeys("workflow parallel step", step, "id", "kind", "branches", "output_mapping"); err != nil {
				return err
			}
			branches, ok := step["branches"].([]any)
			if !ok || len(branches) < 2 || len(branches) > 16 {
				return reject("schema_mismatch", "workflow parallel step.branches must contain 2 to 16 branches")
			}
			branchIDs := map[string]bool{}
			for _, rawBranch := range branches {
				branch, ok := rawBranch.(map[string]any)
				if !ok || onlyKeys("workflow parallel branch", branch, "id", "steps") != nil {
					return reject("schema_mismatch", "workflow parallel branches require id and steps")
				}
				branchID, _ := branch["id"].(string)
				branchSteps, ok := branch["steps"].([]any)
				if !workflowIdentifier(branchID) || branchIDs[branchID] || !ok || len(branchSteps) == 0 {
					return reject("schema_mismatch", "workflow parallel branch IDs must be unique and steps must not be empty")
				}
				branchIDs[branchID] = true
				if err := validateWorkflowSteps(branchSteps, ids, count, depth+1); err != nil {
					return err
				}
			}
			if err := validateWorkflowMapping(step, "output_mapping"); err != nil {
				return err
			}
		default:
			return reject("schema_mismatch", "workflow step.kind must be route, invoke, branch, or parallel")
		}
	}
	return nil
}

func validateWorkflowMapping(step map[string]any, name string) error {
	raw, exists := step[name]
	if !exists {
		return nil
	}
	mapping, ok := raw.(map[string]any)
	if !ok || len(mapping) == 0 || len(mapping) > 128 {
		return reject("schema_mismatch", "workflow "+name+" must be a non-empty object with at most 128 entries")
	}
	for key, value := range mapping {
		if strings.TrimSpace(key) == "" {
			return reject("schema_mismatch", "workflow mapping keys must not be empty")
		}
		if selector, ok := value.(string); ok && strings.HasPrefix(selector, "$") && !strings.HasPrefix(selector, "$.") {
			return reject("schema_mismatch", "workflow selectors must start with $.")
		}
	}
	return nil
}

// WorkflowRouteContract is the pinned submission contract of one Workflow route.
// It is derived from the immutable Workflow spec, never from a work.route payload.
type WorkflowRouteContract struct {
	OutputSchema   map[string]any
	DataBindingIDs []string
}

// WorkflowRouteContractForSpec finds a route by its deterministic command identity.
// The bool is false when this Workflow invocation did not create that route.
func WorkflowRouteContractForSpec(spec map[string]any, invocationID, stepID, routeID string) (WorkflowRouteContract, bool) {
	if workflowRouteCommandID(invocationID, stepID) != routeID {
		return WorkflowRouteContract{}, false
	}
	return workflowRouteContractByStep(spec["steps"], stepID)
}

func workflowRouteContractByStep(steps any, stepID string) (WorkflowRouteContract, bool) {
	for _, raw := range anySlice(steps) {
		step, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if step["kind"] == "route" && step["id"] == stepID {
			contract := WorkflowRouteContract{}
			contract.OutputSchema, _ = step["output_schema"].(map[string]any)
			for _, rawID := range anySlice(step["data_binding_ids"]) {
				if bindingID, ok := rawID.(string); ok {
					contract.DataBindingIDs = append(contract.DataBindingIDs, bindingID)
				}
			}
			return contract, true
		}
		if step["kind"] == "branch" {
			if contract, found := workflowRouteContractByStep(step["then"], stepID); found {
				return contract, true
			}
			if contract, found := workflowRouteContractByStep(step["else"], stepID); found {
				return contract, true
			}
		}
		if step["kind"] == "parallel" {
			for _, rawBranch := range anySlice(step["branches"]) {
				branch, _ := rawBranch.(map[string]any)
				if contract, found := workflowRouteContractByStep(branch["steps"], stepID); found {
					return contract, true
				}
			}
		}
	}
	return WorkflowRouteContract{}, false
}

func workflowRouteCommandID(invocation, step string) string {
	sum := sha256.Sum256([]byte(invocation + "\x00" + step + "\x00route"))
	return "cmd_wf_" + hex.EncodeToString(sum[:16])
}

func validateWorkflowCondition(raw any) error {
	condition, ok := raw.(map[string]any)
	if !ok || onlyKeys("workflow condition", condition, "left", "operator", "right") != nil {
		return reject("schema_mismatch", "workflow condition must contain left, operator, and optional right")
	}
	left, _ := condition["left"].(string)
	operator, _ := condition["operator"].(string)
	if !strings.HasPrefix(left, "$.") || !map[string]bool{"eq": true, "not_eq": true, "exists": true, "not_exists": true}[operator] {
		return reject("schema_mismatch", "workflow condition uses an invalid selector or operator")
	}
	_, hasRight := condition["right"]
	if (operator == "eq" || operator == "not_eq") != hasRight {
		return reject("schema_mismatch", "workflow eq/not_eq conditions require right and exists conditions forbid it")
	}
	return nil
}

func workflowIdentifier(value string) bool {
	if value == "" || len(value) > 64 {
		return false
	}
	for _, char := range value {
		if (char < 'a' || char > 'z') && (char < 'A' || char > 'Z') && (char < '0' || char > '9') && char != '_' && char != '-' {
			return false
		}
	}
	return true
}

func validateOntologySpec(spec map[string]any) error {
	if err := onlyKeys("ontology spec", spec, "name", "concepts", "relations"); err != nil {
		return err
	}
	if name, ok := spec["name"].(string); !ok || strings.TrimSpace(name) == "" {
		return reject("schema_mismatch", "ontology spec.name is required")
	}
	concepts, ok := spec["concepts"].([]any)
	if !ok || len(concepts) == 0 || len(concepts) > 1000 {
		return reject("schema_mismatch", "ontology spec.concepts must contain 1 to 1000 concepts")
	}
	ids := map[string]bool{}
	for _, raw := range concepts {
		concept, ok := raw.(map[string]any)
		if !ok || onlyKeys("ontology concept", concept, "id", "description") != nil {
			return reject("schema_mismatch", "ontology concepts must contain only id and description")
		}
		id, _ := concept["id"].(string)
		if strings.TrimSpace(id) == "" || ids[id] {
			return reject("schema_mismatch", "ontology concept IDs must be non-empty and unique")
		}
		ids[id] = true
		if description, exists := concept["description"]; exists {
			if value, ok := description.(string); !ok || strings.TrimSpace(value) == "" {
				return reject("schema_mismatch", "ontology concept descriptions must be non-empty strings")
			}
		}
	}
	relations, ok := spec["relations"].([]any)
	if !ok || len(relations) > 5000 {
		return reject("schema_mismatch", "ontology spec.relations must be an array of at most 5000 relations")
	}
	for _, raw := range relations {
		relation, ok := raw.(map[string]any)
		if !ok || onlyKeys("ontology relation", relation, "source", "predicate", "target", "cardinality") != nil {
			return reject("schema_mismatch", "ontology relations have an invalid shape")
		}
		source, _ := relation["source"].(string)
		target, _ := relation["target"].(string)
		predicate, _ := relation["predicate"].(string)
		if !ids[source] || !ids[target] || strings.TrimSpace(predicate) == "" {
			return reject("schema_mismatch", "ontology relations must reference declared concepts and a predicate")
		}
		if cardinality, exists := relation["cardinality"]; exists && !map[string]bool{"one_to_one": true, "one_to_many": true, "many_to_one": true, "many_to_many": true}[fmt.Sprint(cardinality)] {
			return reject("schema_mismatch", "ontology relation cardinality is invalid")
		}
	}
	return nil
}

func executionGraphReferences(kind string, spec map[string]any) map[string]string {
	refs := map[string]string{}
	if kind == "workflow" {
		collectWorkflowReferences(spec["steps"].([]any), refs)
		for id, refKind := range refs {
			if refKind != "function" {
				delete(refs, id)
			}
		}
	} else if kind == "function" {
		binding := spec["binding"].(map[string]any)
		if binding["kind"] == "composite" {
			refs[binding["workflow_revision_id"].(string)] = "workflow"
		}
	}
	return refs
}

func validateBoundedStringList(path string, raw any, limit int) error {
	values, ok := raw.([]any)
	if !ok || len(values) > limit {
		return reject("schema_mismatch", path+" must be an array of at most "+fmt.Sprint(limit)+" strings")
	}
	for _, value := range values {
		text, ok := value.(string)
		if !ok || strings.TrimSpace(text) == "" {
			return reject("schema_mismatch", path+" must contain non-empty strings")
		}
	}
	return nil
}

func anySlice(raw any) []any {
	values, _ := raw.([]any)
	return values
}

func collectWorkflowReferences(steps []any, refs map[string]string) {
	for _, raw := range steps {
		step := raw.(map[string]any)
		switch step["kind"] {
		case "invoke":
			refs[step["function_revision_id"].(string)] = "function"
		case "route":
			participant := step["participant"].(map[string]any)
			if participant["kind"] == "agent" {
				refs[participant["id"].(string)] = "participant"
			}
		case "branch":
			collectWorkflowReferences(step["then"].([]any), refs)
			collectWorkflowReferences(step["else"].([]any), refs)
		case "parallel":
			for _, rawBranch := range step["branches"].([]any) {
				collectWorkflowReferences(rawBranch.(map[string]any)["steps"].([]any), refs)
			}
		}
	}
}

func requireNonEmptyStrings(value map[string]any, names ...string) error {
	for _, name := range names {
		text, ok := value[name].(string)
		if !ok || strings.TrimSpace(text) == "" {
			return reject("schema_mismatch", "function spec.binding."+name+" is required")
		}
	}
	return nil
}

func validateExecutionPolicy(binding map[string]any) error {
	if timeout, exists := binding["timeout_seconds"]; exists {
		seconds, ok := integer(timeout)
		if !ok || seconds < 1 || seconds > 86400 {
			return reject("schema_mismatch", "function spec.binding.timeout_seconds must be an integer from 1 to 86400")
		}
	}
	if raw, exists := binding["retry_policy"]; exists {
		policy, ok := raw.(map[string]any)
		if !ok {
			return reject("schema_mismatch", "function spec.binding.retry_policy must be an object")
		}
		if err := onlyKeys("function spec.binding.retry_policy", policy, "max_attempts", "backoff"); err != nil {
			return err
		}
		attempts, ok := integer(policy["max_attempts"])
		if !ok || attempts < 1 {
			return reject("schema_mismatch", "function spec.binding.retry_policy.max_attempts must be a positive integer")
		}
		if backoff, exists := policy["backoff"]; exists {
			switch value := backoff.(type) {
			case string:
				if strings.TrimSpace(value) == "" {
					return reject("schema_mismatch", "function spec.binding.retry_policy.backoff must not be empty")
				}
			case float64:
				if value < 0 {
					return reject("schema_mismatch", "function spec.binding.retry_policy.backoff must not be negative")
				}
			case json.Number:
				n, err := value.Float64()
				if err != nil || n < 0 {
					return reject("schema_mismatch", "function spec.binding.retry_policy.backoff must not be negative")
				}
			default:
				return reject("schema_mismatch", "function spec.binding.retry_policy.backoff must be a string or number")
			}
		}
	}
	return nil
}

func onlyKeys(path string, value map[string]any, allowed ...string) error {
	set := make(map[string]bool, len(allowed))
	for _, key := range allowed {
		set[key] = true
	}
	for key := range value {
		if !set[key] {
			return reject("schema_mismatch", path+" uses unsupported property "+key)
		}
	}
	return nil
}

func requireSchemaFields(schema map[string]any, required map[string]string) error {
	props, _ := schema["properties"].(map[string]any)
	names, _ := schema["required"].([]any)
	for name, kind := range required {
		field, ok := props[name].(map[string]any)
		if !ok || field["type"] != kind {
			return reject("schema_mismatch", "function input_schema must declare "+name+" as "+kind)
		}
		found := false
		for _, raw := range names {
			found = found || raw == name
		}
		if !found {
			return reject("schema_mismatch", "function input_schema must require "+name)
		}
	}
	return nil
}

// Work binding contexts are record identities, not arbitrary strings. Checking
// them when the Work opens prevents an immutable, but unusable, Work context.
type workContextRow interface{ Scan(...any) error }

func validateWorkBindingContexts(read func(string, ...any) workContextRow, guard func(string, ...any), workspace string, task, contextValue map[string]any) error {
	for _, raw := range anySlice(task["data_bindings"]) {
		binding := raw.(map[string]any)
		key := binding["context_key"].(string)
		rootID, _ := contextValue[key].(string)
		if rootID == "" {
			return reject("precondition_failed", "Work has no binding context record")
		}
		rootType := binding["object_type_id"].(string)
		for i := len(anySlice(binding["relation_path"])) - 1; i >= 0; i-- {
			hop := anySlice(binding["relation_path"])[i].(map[string]any)
			var fromType, toType string
			if err := read(`SELECT from_object_type_id,to_object_type_id FROM relation_definitions WHERE workspace_id=? AND id=? AND version=? AND archived_at IS NULL`, workspace, hop["relation_definition_id"], hop["version"]).Scan(&fromType, &toType); err != nil {
				return reject("precondition_failed", "binding relation definition does not exist at pinned version")
			}
			if guard != nil {
				guard(`SELECT 1 FROM relation_definitions WHERE workspace_id=? AND id=? AND version=? AND from_object_type_id=? AND to_object_type_id=? AND archived_at IS NULL`, workspace, hop["relation_definition_id"], hop["version"], fromType, toType)
			}
			if hop["direction"] == "incoming" {
				fromType, toType = toType, fromType
			}
			if rootType != toType {
				return reject("precondition_failed", "binding relation path is incompatible")
			}
			rootType = fromType
		}
		var version int64
		if err := read(`SELECT version FROM object_instances WHERE workspace_id=? AND id=? AND object_type_id=? AND archived_at IS NULL`, workspace, rootID, rootType).Scan(&version); err != nil {
			return reject("precondition_failed", "Work binding context record does not exist or is incompatible")
		}
		if guard != nil {
			guard(`SELECT 1 FROM object_instances WHERE workspace_id=? AND id=? AND object_type_id=? AND archived_at IS NULL AND version=?`, workspace, rootID, rootType, version)
		}
	}
	return nil
}

func requestExternalFunction(streamID string, workVersion int64, taskID, functionID, kind string, binding, input, contextValue map[string]any, actor *Actor, c Command) (effect, error) {
	invocationID := aggregateID("inv", c.CommandID)
	handlerKey := "connector.invoke"
	if kind == "native" {
		handlerKey, _ = binding["handler_key"].(string)
	}
	handlerInput := make(map[string]any, len(input)+2)
	for key, value := range input {
		handlerInput[key] = value
	}
	if kind == "connector" {
		handlerInput["provider"] = binding["provider"]
		handlerInput["operation"] = binding["operation"]
	}
	operation, _ := binding["operation"].(string)
	compos := map[string]any{
		"workspace_id": c.WorkspaceID, "execution_request_id": invocationID,
		"handler_key": handlerKey, "handler_version": binding["handler_version"],
		"operation": operation, "workflow_instance_id": streamID, "task_id": streamID,
		"actor": map[string]any{"type": externalActorType(actor.Type), "id": actor.ID},
	}
	for _, name := range []string{"connection_id", "credential_revision", "timeout_seconds", "retry_policy"} {
		if value, exists := binding[name]; exists {
			compos[name] = value
		}
	}
	data := make(map[string]any, len(handlerInput)+2)
	for key, value := range handlerInput {
		data[key] = value
	}
	data["_compos"] = compos
	data["subject_ref"] = contextValue
	payload := map[string]any{
		"work_stream_id": streamID, "task_revision_id": taskID,
		"function_revision_id": functionID, "invocation_id": invocationID,
		"binding_kind": kind, "status": "requested",
	}
	eff := makeEffect(streamID, "work_stream", workVersion, "function.requested", payload)
	journalPayload := map[string]any{"function_revision_id": functionID, "input": input, "binding_kind": kind, "handler_key": handlerKey, "handler_version": binding["handler_version"]}
	for _, name := range []string{"connection_id", "credential_revision"} {
		if value, exists := binding[name]; exists {
			journalPayload[name] = value
		}
	}
	eff.journal = []journalFact{{streamID: streamID, kind: "function.requested", specRevision: functionID, participant: actor, correlationID: invocationID, payload: journalPayload}}
	eff.outboxEvent = handlerKey
	eff.outboxPayload = data
	return eff, nil
}

// DefaultExecutorAdapter is the default adapter_id recorded for external
// workflow/function executor callbacks in adapter_inbound_events.
const DefaultExecutorAdapter = "executor"

func externalActorType(kind string) string {
	if kind == "human" {
		return "user"
	}
	return kind
}

func externalResultDigest(runtimeStatus string, output map[string]any, errorClass, errorDetail string) string {
	digest, _ := jsonvalue.DigestV2(map[string]any{"runtime_status": runtimeStatus, "output": output, "error_class": errorClass, "error_detail": errorDetail})
	return digest
}

func participantFrom(raw any) (*Actor, error) {
	value, ok := raw.(map[string]any)
	if !ok {
		return nil, reject("schema_mismatch", "participant must be an object")
	}
	if err := onlyKeys("participant", value, "kind", "id"); err != nil {
		return nil, err
	}
	kind, _ := value["kind"].(string)
	id, _ := value["id"].(string)
	if !map[string]bool{"human": true, "agent": true, "automation": true}[kind] || strings.TrimSpace(id) == "" {
		return nil, reject("schema_mismatch", "participant requires kind human, agent, or automation and a non-empty id")
	}
	return &Actor{Type: kind, ID: id}, nil
}

func commandParticipant(c Command, principal string) *Actor {
	if c.RequestedActor == nil {
		return &Actor{Type: "human", ID: principal}
	}
	switch c.RequestedActor.Type {
	case "user", "human":
		return &Actor{Type: "human", ID: c.RequestedActor.ID}
	case "automation":
		return &Actor{Type: "automation", ID: c.RequestedActor.ID}
	default:
		return &Actor{Type: "agent", ID: c.RequestedActor.ID}
	}
}

func nullableDB(value string) any {
	if value == "" {
		return nil
	}
	return value
}
