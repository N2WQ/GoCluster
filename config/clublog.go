package config

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
)

// ClubLogConfig is optional. An enabled node can serve a validated cache with
// no credential; loading the secret is the runtime owner's responsibility.
type ClubLogConfig struct {
	Enabled  bool   `yaml:"enabled"`
	Callsign string `yaml:"callsign"`
	StateDir string `yaml:"state_dir"`
}

var clubLogBaseCall = regexp.MustCompile(`^[A-Z0-9]{3,12}\z`)

func validateRawClubLog(raw map[string]any) error {
	value, present := raw["clublog"]
	if !present {
		return nil
	}
	values, ok := value.(map[string]any)
	if !ok {
		return errors.New("clublog must be a mapping")
	}
	on, ok := values["enabled"].(bool)
	if !ok {
		return errors.New("clublog.enabled must be a boolean")
	}
	for key, value := range values {
		switch key {
		case "enabled":
		case "callsign", "state_dir":
			if _, ok := value.(string); !ok {
				return fmt.Errorf("clublog.%s must be a string", key)
			}
		default:
			return errors.New("clublog contains an unknown setting")
		}
	}
	if !on {
		return nil
	}
	if call, ok := values["callsign"].(string); !ok || !clubLogBaseCall.MatchString(call) || !strings.ContainsAny(call, "0123456789") ||
		!strings.ContainsAny(call, "ABCDEFGHIJKLMNOPQRSTUVWXYZ") {
		return errors.New("clublog.callsign must be the token owner's uppercase base callsign without an SSID")
	}
	if directory, ok := values["state_dir"].(string); !ok || strings.TrimSpace(directory) == "" {
		return errors.New("clublog.state_dir must name a private directory")
	}
	return nil
}
