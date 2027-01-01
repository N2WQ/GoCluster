package config

import "testing"

const ipLimitKey = "max_sessions_per_ip"

func TestLoadTelnetIPSessionLimit(t *testing.T) { checkSessionLimit(t, ipLimitKey) }

func TestLoadRejectsInvalidTelnetIPSessionLimit(t *testing.T) {
	checkInvalidSessionLimit(t, ipLimitKey)
}
