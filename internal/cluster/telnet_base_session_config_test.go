package cluster

import (
	"fmt"
	"testing"
)

func TestTelnetBaseSessionLimitRuntimeWiring(t *testing.T) {
	for _, limit := range []int{10, 0, 3} {
		t.Run(fmt.Sprintf("limit_%d", limit), func(t *testing.T) {
			cfg := loadTelnetWiringConfig(t, telnetRuntimeEdit{key: "max_sessions_per_base_call", shipped: 10, value: limit})
			runtime := &clusterRuntime{cfg: cfg}
			opts := runtime.buildTelnetServerOptions()
			if opts.MaxSessionsPerBaseCall != limit {
				t.Fatalf("Telnet server option MaxSessionsPerBaseCall = %d, want %d", opts.MaxSessionsPerBaseCall, limit)
			}
			if opts.MaxConnections != cfg.Telnet.MaxConnections {
				t.Fatalf("global limit option = %d, want %d", opts.MaxConnections, cfg.Telnet.MaxConnections)
			}
		})
	}
}
