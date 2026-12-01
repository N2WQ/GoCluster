package cluster

import (
	"fmt"
	"testing"
)

func TestTelnetIPSessionLimitRuntimeWiring(t *testing.T) {
	for _, limit := range []int{10, 0, 3} {
		t.Run(fmt.Sprintf("limit_%d", limit), func(t *testing.T) {
			cfg := loadTelnetWiringConfig(t, telnetRuntimeEdit{key: "max_sessions_per_ip", shipped: 10, value: limit})
			runtime := &clusterRuntime{cfg: cfg}
			opts := runtime.buildTelnetServerOptions()
			if opts.MaxSessionsPerIP != limit {
				t.Fatalf("Telnet server option MaxSessionsPerIP = %d, want %d", opts.MaxSessionsPerIP, limit)
			}
			if opts.MaxConnections != cfg.Telnet.MaxConnections || opts.MaxSessionsPerBaseCall != cfg.Telnet.MaxSessionsPerBaseCall {
				t.Fatalf("other session limits changed: global=%d station=%d", opts.MaxConnections, opts.MaxSessionsPerBaseCall)
			}
		})
	}
}
