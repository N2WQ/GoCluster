// File role: Prepare offline Club Log set-asides through the persisted v7
// codecs. The caller owns all filesystem reads, staging, and publication.
package filter

import (
	"errors"
	"fmt"
	"io"
	"slices"

	"dxcluster/filter/expr"
)

// ClubLogRuleSetAside describes a changed GO bank and the whole rules removed
// from it. A preset name is present for a shared preset or an applied baseline.
type ClubLogRuleSetAside struct {
	Owner                  string           `json:"owner"`
	Preset                 string           `json:"preset,omitempty"`
	PassRequirementRemoved bool             `json:"pass_requirement_removed"`
	Rules                  []RuleDefinition `json:"rules"`
}

// ReadClubLogRollbackFile applies the same physical limits to copied upgrade
// backups and to records that will undergo strict decoding.
func ReadClubLogRollbackFile(r io.Reader, library bool) ([]byte, error) {
	if !library {
		return readUserRecordBytes(r)
	}
	data, err := io.ReadAll(io.LimitReader(r, maxPresetCollectionBytes+1))
	if err == nil && len(data) > maxPresetCollectionBytes {
		err = storageAdmissionf("preset collection exceeds byte limit")
	}
	return data, err
}

// PrepareClubLogRollback returns nil replacement when the original is already
// suitable for the previous node. It never resets a bank or translates rules.
func PrepareClubLogRollback(original []byte, library bool) ([]byte, []ClubLogRuleSetAside, error) {
	if library {
		return prepareClubLogLibraryRollback(original)
	}
	node, state, err := parseUpgradeDocument(original, MaxUserRecordBytes, maxUserRecordWork)
	if err != nil {
		return nil, nil, err
	}
	if err := admitV7UpgradeNodes(node, v7ProfileNodes); err != nil {
		return nil, nil, err
	}
	version, err := v7UpgradeVersion(node)
	if err != nil {
		return nil, nil, err
	}
	if version != V7ConfigurationVersion {
		_, _, _, err := decodeV7DiscardProfile(node, version, state)
		return nil, nil, err
	}
	record, err := DecodeV7UserRecord(original)
	if err != nil {
		return nil, nil, err
	}
	var changes []ClubLogRuleSetAside
	owner := "active_go_bank"
	if record.Configuration.Settings.Dialect == "cc" {
		owner = "inactive_go_bank"
	}
	if err := stripClubLogRules(&record.Configuration.Filters.GO, owner, "", &changes); err != nil {
		return nil, nil, err
	}
	if ref := record.Presets.GO; ref != nil {
		if err := stripClubLogRules(ref.Baseline.GO, "applied_go_baseline", ref.Name, &changes); err != nil {
			return nil, nil, err
		}
	}
	if len(changes) == 0 {
		return nil, nil, nil
	}
	replacement, err := EncodeV7UserRecord(record)
	return replacement, changes, err
}

func prepareClubLogLibraryRollback(original []byte) ([]byte, []ClubLogRuleSetAside, error) {
	collection, strictErr := DecodeV7PresetCollection(original)
	if strictErr != nil {
		// Never rewrite a legitimately old library or silently discard its
		// entries when encountering a mixed, unnormalized library.
		legacy, _, dropped, err := prepareV7LibraryReset(original)
		if err != nil {
			return nil, nil, strictErr
		}
		if !dropped && len(legacy.Presets) != 0 {
			return nil, nil, strictErr
		}
		for name, set := range legacy.Presets {
			var changes []ClubLogRuleSetAside
			if err := stripClubLogRules(set.GO, "shared_go_preset", name, &changes); err != nil {
				return nil, nil, err
			}
			if len(changes) != 0 {
				return nil, nil, errors.New("mixed legacy library contains Club Log rules and must first be normalized by the current node")
			}
		}
		return nil, nil, nil
	}
	names := make([]string, 0, len(collection.Presets))
	for name := range collection.Presets {
		names = append(names, name)
	}
	slices.Sort(names)
	var changes []ClubLogRuleSetAside
	for _, name := range names {
		if err := stripClubLogRules(collection.Presets[name].GO, "shared_go_preset", name, &changes); err != nil {
			return nil, nil, err
		}
	}
	if len(changes) == 0 {
		return nil, nil, nil
	}
	replacement, err := EncodeV7PresetCollection(collection)
	return replacement, changes, err
}

func stripClubLogRules(bank *V6FilterConfiguration, owner, name string, changes *[]ClubLogRuleSetAside) error {
	if bank == nil {
		return nil
	}
	var kept, removed []RuleDefinition
	var keptPass, removedPass bool
	for _, rule := range bank.Rules {
		parsed, err := expr.Parse(rule.Expr)
		if err != nil {
			return fmt.Errorf("inspect stored rule in slot %d: %w", rule.Slot, err)
		}
		if slices.ContainsFunc(parsed.Nodes, func(node expr.Node) bool {
			return node.Kind == expr.AtomKind && node.Atom.Field == "CLUBLOG"
		}) {
			removed = append(removed, rule)
			removedPass = removedPass || rule.Action == RulePass
		} else {
			kept = append(kept, rule)
			keptPass = keptPass || rule.Action == RulePass
		}
	}
	if len(removed) != 0 {
		bank.Rules = kept // A definition edit invalidates preparation at encoding.
		*changes = append(*changes, ClubLogRuleSetAside{
			Owner: owner, Preset: name, PassRequirementRemoved: removedPass && !keptPass, Rules: removed,
		})
	}
	return nil
}
