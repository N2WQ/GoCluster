// File role: Club Log editor admission and read-only operator status.
package telnet

import (
	"errors"
	"fmt"
	"slices"
	"time"

	"dxcluster/filter"
)

var errClubLogEditorRequired = errors.New("reload the console to edit Club Log rules or presets")

func (c *Client) legacyClubLogEditor() bool {
	return c.web != nil && !c.clubLogEditor.Load()
}

func (c *Client) checkClubLogEdit(before, after filter.V6FilterConfiguration) error {
	if c.legacyClubLogEditor() && !slices.Equal(before.Rules, after.Rules) &&
		(before.UsesClubLog() || after.UsesClubLog()) {
		return errClubLogEditorRequired
	}
	return nil
}

func (c *Client) checkClubLogPreset(preset *filter.V7SavedPreset) error {
	if c.legacyClubLogEditor() && preset != nil && preset.GO != nil && preset.GO.UsesClubLog() {
		return errClubLogEditorRequired
	}
	return nil
}

func (s *Server) clubLogStatus() string {
	if s.clubLog == nil {
		return "Club Log: disabled.\n"
	}
	status := s.clubLog.Status()
	age := "no rankings"
	if !status.Oldest.IsZero() {
		days := max(0, int(s.now().Sub(status.Oldest)/(24*time.Hour)))
		age = fmt.Sprintf("oldest list age %d days (fetched %s)", days, status.Oldest.UTC().Format(time.RFC3339))
	}
	if status.Reason != "" {
		return fmt.Sprintf("Club Log: %s (%s), %d lists, %s.\n", status.State, status.Reason, status.Lists, age)
	}
	return fmt.Sprintf("Club Log: %s, %d lists, %s.\n", status.State, status.Lists, age)
}
