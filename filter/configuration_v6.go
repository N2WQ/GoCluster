// File role: Authoritative v6 personal-rule snapshots and immutable preparation.
package filter

import (
	"fmt"
	"slices"

	"dxcluster/filter/expr"
)

// V6FilterConfiguration owns public definitions; only preparation attests that
// these still correspond to the private immutable programs after a caller edit.
type V6FilterConfiguration struct {
	Rules          []RuleDefinition `yaml:"rules"`
	IncludeBeacons DefaultBool      `yaml:"include_beacons"`
	AllowWWV       DefaultBool      `yaml:"allow_wwv"`
	AllowWCY       DefaultBool      `yaml:"allow_wcy"`
	AllowAnnounce  DefaultBool      `yaml:"allow_announce"`
	AllowSelf      DefaultBool      `yaml:"allow_self"`
	AllowToxic     DefaultBool      `yaml:"allow_toxic"`
	preparedRules  *PreparedRuleSet `yaml:"-"`
}

// V6Configuration preserves exact settings and controls, without new-user defaults.
type V6Configuration struct {
	Filters  V6FilterConfiguration `yaml:"filters"`
	Settings SettingsConfiguration `yaml:"settings"`
}

// MarshalYAML keeps the frozen v6 codec independent of v7-only preferences.
func (c V6Configuration) MarshalYAML() (any, error) {
	if err := c.Filters.validateLegacyRuleSlots(); err != nil {
		return nil, err
	}
	type plainV6Configuration V6Configuration
	c.Settings.CWSpeed = false
	return plainV6Configuration(c), nil
}

// PreparedRules returns the immutable personal rule set. Nil is valid absence.
func (f *Filter) PreparedRules() *PreparedRuleSet {
	if f == nil {
		return nil
	}
	return f.preparedRules
}

// WithRuleSet returns detached canonical definitions while retaining prepared
// programs, including unchanged programs shared by a changed-slot edit.
func (c V6FilterConfiguration) WithRuleSet(s *PreparedRuleSet) V6FilterConfiguration {
	c.Rules = s.Definitions()
	c.preparedRules = s
	return c
}

// UsesClubLog is structural: ALL still names the field, even when its
// compiled comparison is a constant. Legacy editing uses this predicate.
func (c V6FilterConfiguration) UsesClubLog() bool {
	if c.hasPreparedDefinitions() {
		return c.preparedRules.UsesClubLog()
	}
	for _, rule := range c.Rules {
		tree, err := expr.Parse(rule.Expr)
		if err != nil {
			continue // Admission reports malformed expressions separately.
		}
		for _, node := range tree.Nodes {
			if node.Kind == expr.AtomKind && node.Atom.Field == "CLUBLOG" {
				return true
			}
		}
	}
	return false
}

// FitsLegacyRuleSlots reports whether the complete bank is representable at a
// frozen v6 boundary, including sparse banks with only one higher slot.
func (c V6FilterConfiguration) FitsLegacyRuleSlots() bool {
	if len(c.Rules) > MaxLegacyRuleSlots {
		return false
	}
	for _, rule := range c.Rules {
		if rule.Slot < 0 || rule.Slot >= MaxLegacyRuleSlots {
			return false
		}
	}
	return true
}

func (c V6FilterConfiguration) validateLegacyRuleSlots() error {
	if len(c.Rules) > MaxLegacyRuleSlots {
		return storageAdmissionf("rules exceed slot limit %d", MaxLegacyRuleSlots)
	}
	if !c.FitsLegacyRuleSlots() {
		return storageAdmissionf("v6 rule slots must be 0..%d", MaxLegacyRuleSlots-1)
	}
	return nil
}

// PrepareV6Configuration validates a configuration for the frozen legacy
// one-bank interface, including configurations with attested rule programs.
func PrepareV6Configuration(c V6Configuration) (V6Configuration, Filter, error) {
	if err := c.Filters.validateLegacyRuleSlots(); err != nil {
		return V6Configuration{}, Filter{}, err
	}
	return PrepareGOConfiguration(c)
}

// V6ConfigurationFromFilter detaches rule definitions, shares immutable programs,
// and captures controls by value. It never prepares or installs default rules.
func V6ConfigurationFromFilter(f *Filter, settings SettingsConfiguration) V6Configuration {
	c := V6Configuration{Settings: settings}
	if f == nil {
		return c
	}
	c.Filters = V6FilterConfiguration{
		IncludeBeacons: DefaultBoolFromPointer(f.IncludeBeacons),
		AllowWWV:       DefaultBoolFromPointer(f.AllowWWV),
		AllowWCY:       DefaultBoolFromPointer(f.AllowWCY),
		AllowAnnounce:  DefaultBoolFromPointer(f.AllowAnnounce),
		AllowSelf:      DefaultBoolFromPointer(f.AllowSelf),
		AllowToxic:     DefaultBoolFromPointer(f.AllowToxic),
	}.WithRuleSet(f.preparedRules)
	return c
}

// PrepareGOConfiguration validates before allocating a detached snapshot or
// converting controls to pointers. Public edits invalidate the cached attestation;
// no registry or unbounded cache is retained. Location is owned by the client.
// Current GO reuses the legacy DTO shape with an expanded slot namespace.
func PrepareGOConfiguration(c V6Configuration) (V6Configuration, Filter, error) {
	for i, value := range c.Filters.toggles() {
		if value > DefaultBoolTrue {
			name := [6]string{"include_beacons", "allow_wwv", "allow_wcy", "allow_announce", "allow_self", "allow_toxic"}[i]
			return V6Configuration{}, Filter{}, fmt.Errorf("filters.%s must be DEFAULT, false or true", name)
		}
	}
	set := c.Filters.preparedRules
	if !c.Filters.hasPreparedDefinitions() {
		var err error
		// PrepareRuleSet checks slot count before copying or compiling input.
		set, err = PrepareRuleSet(c.Filters.Rules)
		if err != nil {
			return V6Configuration{}, Filter{}, err
		}
	}
	c.Filters = c.Filters.WithRuleSet(set)
	f := c.Filters
	return c, Filter{
		preparedRules:  set,
		IncludeBeacons: f.IncludeBeacons.Pointer(),
		AllowWWV:       f.AllowWWV.Pointer(),
		AllowWCY:       f.AllowWCY.Pointer(),
		AllowAnnounce:  f.AllowAnnounce.Pointer(),
		AllowSelf:      f.AllowSelf.Pointer(),
		AllowToxic:     f.AllowToxic.Pointer(),
	}, nil
}

func (c V6FilterConfiguration) hasPreparedDefinitions() bool {
	if len(c.Rules) > MaxRuleSlots {
		return false
	}
	var prepared []preparedRule
	if c.preparedRules != nil {
		prepared = c.preparedRules.rules
	}
	if len(c.Rules) != len(prepared) {
		return false
	}
	for i := range c.Rules {
		if c.Rules[i] != prepared[i].definition {
			return false
		}
	}
	return true
}

func (c V6FilterConfiguration) toggles() [6]DefaultBool {
	return [6]DefaultBool{c.IncludeBeacons, c.AllowWWV, c.AllowWCY, c.AllowAnnounce, c.AllowSelf, c.AllowToxic}
}

// Clone detaches definitions and shares only immutable programs. As with
// Configuration.Clone, callers must establish preparation bounds before cloning
// untrusted input; this operation does not validate or recompile public edits.
func (c V6Configuration) Clone() V6Configuration {
	c.Filters.Rules = slices.Clone(c.Filters.Rules)
	return c
}
