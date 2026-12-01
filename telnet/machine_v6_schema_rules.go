// File role: Strict GO rule decoding with the caller's wire-version slot bound.
package telnet

import (
	"errors"
	"strconv"

	"dxcluster/filter"
	"dxcluster/filter/expr"
	"gopkg.in/yaml.v3"
)

func decodeMachineRules(node *yaml.Node, path string, slotLimit int, resolve func(string) (int, error)) (*filter.PreparedRuleSet, error) {
	if node.Kind != yaml.SequenceNode || node.Tag != "!!seq" {
		return nil, schemaError(path, "expected a sequence")
	}
	if len(node.Content) > slotLimit {
		return nil, schemaError(path, "exceeds "+strconv.Itoa(slotLimit)+"-rule limit")
	}
	// Check all identities before WithRule, whose normal editing semantics
	// deliberately replace an existing slot. A wire list may not do so.
	var seen [filter.MaxRuleSlots]bool
	var definitions [filter.MaxRuleSlots]filter.RuleDefinition
	for i, item := range node.Content {
		itemPath := path + "[" + strconv.Itoa(i) + "]"
		fields, err := machineObject(item, itemPath, []string{"slot", "action", "expr"}, true)
		if err != nil {
			return nil, err
		}
		slot, err := machineInteger(fields["slot"], itemPath+".slot")
		if err != nil {
			return nil, err
		}
		if slot < 0 || slot >= slotLimit {
			return nil, schemaError(itemPath+".slot", "expected slot 0.."+strconv.Itoa(slotLimit-1))
		}
		if seen[slot] {
			return nil, schemaError(itemPath+".slot", "duplicate rule slot")
		}
		seen[slot] = true
		action, err := machineString(fields["action"], itemPath+".action")
		if err != nil {
			return nil, err
		}
		if action != string(filter.RulePass) && action != string(filter.RuleReject) {
			return nil, schemaError(itemPath+".action", "expected lowercase pass or reject")
		}
		source, err := machineString(fields["expr"], itemPath+".expr")
		if err != nil {
			return nil, err
		}
		if len(source) > expr.MaxBytes {
			return nil, schemaError(itemPath+".expr", "col 1025: exceeds 1024-byte expression limit")
		}
		definitions[i] = filter.RuleDefinition{Slot: slot, Action: filter.RuleAction(action), Expr: source}
	}
	var set *filter.PreparedRuleSet
	rawValues := 0
	for i := range node.Content {
		next, err := set.WithRuleDXCCResolver(definitions[i], resolve)
		if err != nil {
			reason := "col 1: " + err.Error()
			var syntax *expr.SyntaxError
			if errors.As(err, &syntax) {
				reason = syntax.Error()
			}
			return nil, schemaError(path+"["+strconv.Itoa(i)+"].expr", reason)
		}
		// Count this successfully prepared row's raw operands before publishing
		// the proposal. Parsing all rows up front would let a later syntax error
		// preempt an earlier domain error; identities also retain first refusal.
		syntax, err := expr.Parse(definitions[i].Expr)
		if err != nil {
			return nil, schemaError(path+"["+strconv.Itoa(i)+"].expr", err.Error())
		}
		for _, node := range syntax.Nodes {
			rawValues += len(node.Atom.Values)
		}
		if rawValues > filter.MaxTotalRuleValues {
			return nil, schemaError(path+"["+strconv.Itoa(i)+"].expr", "col 1: rules exceed total value limit 512 before meta expansion")
		}
		set = next
	}
	return set, nil
}
