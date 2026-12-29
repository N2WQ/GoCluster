//go:build qualification

// File role: Shows that the delivery verdict accepts complete runs and names the
// cause of incomplete ones, using hand-written totals.
package cluster

import (
	"context"
	"errors"
	"net"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"dxcluster/config"
	"dxcluster/peer"
)

func qualificationFloodRails(cfg *config.FloodControlConfig) map[string]*config.FloodRailConfig {
	return map[string]*config.FloodRailConfig{"spotter": &cfg.Rails.DECall, "node": &cfg.Rails.SourceNode, "address": &cfg.Rails.SpotterIP, "dx": &cfg.Rails.DXCall}
}

// The comparison runs through the function the service uses to configure itself.
func TestQualificationFloodSettings(t *testing.T) {
	repo, err := filepath.Abs(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	load := func() *config.Config {
		cfg, err := config.Load(filepath.Join(repo, "data", "config"))
		if err != nil {
			t.Fatal(err)
		}
		return cfg
	}
	matches := func(got config.FloodControlConfig, observe bool) bool {
		want := load().FloodControl
		for _, rail := range qualificationFloodRails(&want) {
			if rail.Action != config.FloodActionSuppress {
				t.Fatalf("shipped action is %q, so observe no longer changes it", rail.Action)
			}
			if observe {
				rail.Action = config.FloodActionObserve
			}
		}
		return reflect.DeepEqual(got, want)
	}
	profiles := []struct {
		name    string
		observe bool
	}{{"preflight", true}, {"peer-license", true}, {"diagnostic-full", true}, {"warm-diagnostic", true}, {"q1", true}, {"q2", true}, {"q3", true}, {"q4", true}, {"peer-copies", false}, {"shipped-q1", false}}
	for _, tc := range profiles {
		t.Run(tc.name, func(t *testing.T) {
			p := q4QualificationProfile()
			if tc.name != "q4" {
				if p, err = runtimeQualificationProfile(tc.name); err != nil {
					t.Fatal(err)
				}
			}
			cfg := load()
			configureRuntimeQualification(t, cfg, repo, p)
			if !matches(cfg.FloodControl, tc.observe) {
				t.Fatalf("flood settings differ from the shipped file beyond observe=%t: %+v", tc.observe, cfg.FloodControl)
			}
			if matches(cfg.FloodControl, !tc.observe) {
				t.Fatal("the comparison cannot tell observe from the shipped action")
			}
		})
	}
	for name, change := range map[string]func(*config.FloodControlConfig){
		"raised limit": func(c *config.FloodControlConfig) { c.Rails.DECall.ThresholdsPerSourceType["PEER"]++ },
		"no limit":     func(c *config.FloodControlConfig) { c.Rails.SourceNode.ThresholdsPerSourceType["PEER"] = 0 },
		"disabled":     func(c *config.FloodControlConfig) { c.Enabled = false },
		"table size":   func(c *config.FloodControlConfig) { c.Rails.SpotterIP.MaxEntriesPerPartition++ },
		"one rail":     func(c *config.FloodControlConfig) { c.Rails.DXCall.Action = config.FloodActionObserve },
	} {
		cfg := load()
		change(&cfg.FloodControl)
		if matches(cfg.FloodControl, false) {
			t.Errorf("%s was not noticed", name)
		}
	}
}

func TestQualificationDeliveryPlan(t *testing.T) {
	for name, want := range map[string]qualificationDeliveryPlan{
		"preflight":       {3334, 33340, 333400, 50010},
		"peer-license":    {3334, 33340, 333400, 50010},
		"peer-copies":     {2500, 25000, 250000, 12500},
		"diagnostic-full": {1667, 16670, 166700, 105021},
		"warm-diagnostic": {150000, 1500000, 15000000, 2250000},
		"q1":              {450000, 4500000, 45000000, 6750000},
		"shipped-q1":      {450000, 4500000, 45000000, 6750000},
		"q2":              {300000, 3000000, 30000000, 18900000},
		"q3":              {300000, 3000000, 30000000, 18420000},
	} {
		p, err := runtimeQualificationProfile(name)
		if err != nil {
			t.Fatal(err)
		}
		if got := planQualificationDelivery(p); got != want {
			t.Errorf("%s plan=%+v want %+v", name, got, want)
		}
	}
}

// Only spots count: messages and weather reach users even when every spot is lost.
func TestQualificationRowsSeparateSpotsFromMessages(t *testing.T) {
	o := newQualificationOracle(4, 1, 2, 1)
	o.epoch = time.Now()
	send := func(spot bool, required uint64) string {
		_, token, err := o.add(spot, -1, required, required)
		if err != nil {
			t.Fatal(err)
		}
		return token
	}
	first, _, message := send(true, 2), send(true, 2), send(false, 0)
	o.observed(o.clients[0], first, "", o.epoch.Add(time.Millisecond), false)
	o.observed(o.clients[0], message, "", o.epoch.Add(time.Millisecond), false)
	o.observed(o.peers[1], first, "", o.epoch.Add(time.Millisecond), false)
	rows := o.results(false)
	for i, want := range [][2]int{{2, 1}, {0, 0}, {2, 1}} {
		if got := [2]int{rows[i].RequiredSpots, rows[i].ReceivedSpots}; got != want {
			t.Errorf("%s spots required/received=%v want %v", rows[i].Name, got, want)
		}
	}
	p := qualificationProfile{name: "preflight", peers: 16, load: 12 * time.Millisecond}
	report := newQualificationDeliveryReport(p, 2, 20, rows, 1, &qualificationFloodTotals{OverLimit: 1})
	if report.UserRequired != 2 || report.UserReceived != 1 || report.PartnerRequired != 2 || report.PartnerReceived != 1 {
		t.Fatalf("rows were not summed by side: %+v", report)
	}
}

func TestQualificationDeliveryVerdict(t *testing.T) {
	type report = qualificationDeliveryReport
	for _, tc := range []struct {
		name, profile string
		change        func(*report)
		want          string // Empty accepts the run.
	}{
		{"complete", "preflight", func(*report) {}, ""},
		{"complete with refused copies and a full table", "preflight", func(d *report) { d.Flood.PartnerQueueRefused, d.Flood.TableFull = 103, 40 }, ""},
		{"none delivered", "preflight", func(d *report) { d.UserReceived, d.PartnerReceived, d.Flood.Blocked = 0, 0, 36674 },
			"DELIVERY FAILED: users received 0 of 333400 required spots; partners received 0 of 50010 required spots; flood control blocked 36674 arrivals; the partner queue refused 0"},
		{"two spots delivered", "preflight", func(d *report) { d.UserReceived, d.Flood.Blocked = 200, 36662 },
			"DELIVERY FAILED: users received 200 of 333400 required spots; flood control blocked 36662 arrivals; the partner queue refused 0"},
		{"one user missed one spot", "preflight", func(d *report) { d.UserReceived--; d.Flood.PartnerQueueRefused = 7 },
			"DELIVERY FAILED: users received 333399 of 333400 required spots; the partner queue refused 7"},
		{"one partner missed one spot", "preflight", func(d *report) { d.PartnerReceived-- }, "DELIVERY FAILED: partners received 50009 of 50010 required spots"},
		{"every partner excused", "preflight", func(d *report) { d.PartnerRequired, d.PartnerReceived = 0, 0 }, "DELIVERY FAILED: partners received 0 of 50010 required spots"},
		{"more required than planned", "preflight", func(d *report) { d.UserRequired++ }, "DELIVERY FAILED: users were due 333401 required spots but the plan has 333400"},
		{"no repeats", "preflight", func(d *report) { d.OfferedRepeats = 0 }, "DELIVERY FAILED: 0 of 33340 planned repeats were sent"},
		{"short offer", "preflight", func(d *report) { d.OfferedNewSpots-- }, "DELIVERY FAILED: 3333 of 3334 planned new spots were sent"},
		{"blocked but delivered", "preflight", func(d *report) { d.Flood.Blocked = 5 }, "DELIVERY FAILED: flood control blocked 5 arrivals"},
		{"flood control not counting", "preflight", func(d *report) { d.Flood.OverLimit = 0 }, "DELIVERY FAILED: flood control found nothing over a limit"},
		{"totals missing", "preflight", func(d *report) { d.Flood = nil }, "DELIVERY FAILED: flood control totals are missing"},
		{"next queue full", "preflight", func(d *report) { d.UserReceived--; d.Flood.NextQueueFull = 9 }, "the queue after flood control turned away 9"},

		{"copies complete", "peer-copies", func(*report) {}, ""},
		{"one copy refused at the queue", "peer-copies", func(d *report) { d.Flood.Arrivals--; d.Flood.FreeCopies--; d.Flood.PartnerQueueRefused = 1 }, ""},
		{"one copy charged", "peer-copies", func(d *report) { d.Flood.FreeCopies-- }, "DELIVERY FAILED: 2501 arrivals were charged for 2500 spots"},
		{"one copy untracked", "peer-copies", func(d *report) { d.Flood.FreeCopies--; d.Flood.UntrackedCopies = 1 }, "DELIVERY FAILED: 1 copies could not be tracked"},
		{"copy sharing off", "peer-copies", func(d *report) { d.Flood.FreeCopies = 0 }, "DELIVERY FAILED: 27500 arrivals were charged for 2500 spots"},
		{"a limit reached", "peer-copies", func(d *report) { d.Flood.OverLimit, d.Flood.Blocked = 1, 1 }, "DELIVERY FAILED: flood control blocked 1 arrivals; 1 arrivals were over a flood limit"},
		{"a table full", "peer-copies", func(d *report) { d.Flood.TableFull = 1 }, "1 checks found a full flood table"},
		{"one spot wholly refused", "peer-copies", func(d *report) {
			d.UserReceived, d.PartnerReceived = d.UserReceived-100, d.PartnerReceived-5
			d.Flood.Arrivals, d.Flood.FreeCopies, d.Flood.PartnerQueueRefused = d.Flood.Arrivals-11, d.Flood.FreeCopies-10, 11
		}, "DELIVERY FAILED: users received 249900 of 250000 required spots; partners received 12495 of 12500 required spots; 2499 arrivals were charged for 2500 spots; the partner queue refused 11"},

		{"shipped limits with nothing over", "shipped-q1", func(d *report) { d.Flood.OverLimit = 0 }, ""},
		{"shipped limits blocking", "shipped-q1", func(d *report) { d.UserReceived, d.Flood.Blocked = 200, 109988 }, "DELIVERY FAILED: users received 200 of 45000000 required spots; flood control blocked 109988 arrivals"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := runtimeQualificationProfile(tc.profile)
			if err != nil {
				t.Fatal(err)
			}
			plan := planQualificationDelivery(p)
			d := report{Planned: plan, OfferedNewSpots: plan.NewSpots, OfferedRepeats: plan.Repeats, UserRequired: plan.UserDeliveries, UserReceived: plan.UserDeliveries,
				PartnerRequired: plan.PartnerDeliveries, PartnerReceived: plan.PartnerDeliveries, Flood: &qualificationFloodTotals{Arrivals: 36674, OverLimit: 36662}}
			if p.copies {
				d.Flood = &qualificationFloodTotals{Arrivals: 27500, FreeCopies: 25000}
			}
			tc.change(&d)
			got := d.failure(p)
			if (tc.want == "") != (got == "") || !strings.Contains(got, tc.want) {
				t.Fatalf("verdict %q want %q", got, tc.want)
			}
		})
	}
}

func TestQualificationDeliveryLineComesFirst(t *testing.T) {
	o := newQualificationOracle(1, 1, 0, 1)
	for range 40 {
		o.fail("late consequence")
	}
	o.lead("DELIVERY FAILED: cause")
	if o.failures.Load() != 41 || len(o.examples) != 32 || o.examples[0] != "DELIVERY FAILED: cause" || o.examples[31] != "late consequence" {
		t.Fatalf("failures=%d examples=%d first=%q", o.failures.Load(), len(o.examples), o.examples[0])
	}
}

// qualificationStandIn answers the control protocol with fixed totals.
func qualificationStandIn(t *testing.T, flood *qualificationFloodTotals, state peer.QualificationState) *qualificationService {
	t.Helper()
	near, far := net.Pipe()
	done := make(chan struct{})
	t.Cleanup(func() { near.Close(); far.Close(); <-done })
	go func() {
		defer close(done)
		for {
			var request qualificationRequest
			if qualificationReadPacket(far, &request) != nil {
				return
			}
			reply := qualificationReply{State: state}
			if request.Kind == "flood" {
				reply.Flood = flood
			}
			if qualificationWritePacket(far, reply) != nil {
				return
			}
		}
	}()
	return &qualificationService{conn: near}
}

func TestQualificationStopsWhenFloodControlBlocks(t *testing.T) {
	p := qualificationProfile{name: "q1", load: 45 * time.Minute, drain: 11 * time.Minute}
	run := func(flood *qualificationFloodTotals, state peer.QualificationState) (*qualificationDriver, error) {
		d := &qualificationDriver{t: t, profile: p, service: qualificationStandIn(t, flood, state), oracle: newQualificationOracle(1, 1, 0, 1), ctx: t.Context()}
		return d, d.sampleMinute(1)
	}
	d, err := run(&qualificationFloodTotals{Blocked: 1}, peer.QualificationState{})
	if !errors.Is(err, errQualificationBlocked) {
		t.Fatalf("one blocked arrival did not stop the run: %v", err)
	}
	if len(d.samples) != 1 {
		t.Fatal("the last minute sample was lost")
	}
	// Losses without blocking are evidence and must not end the run.
	if _, err := run(&qualificationFloodTotals{OverLimit: 9, TableFull: 9, NextQueueFull: 9, PartnerQueueRefused: 9}, peer.QualificationState{}); err != nil {
		t.Fatalf("missing spots alone stopped the run: %v", err)
	}
	if _, err := run(nil, peer.QualificationState{}); err == nil || errors.Is(err, errQualificationBlocked) {
		t.Fatalf("missing totals: %v", err)
	}
	refused := peer.QualificationState{}
	refused.SpotRefused = 1
	if _, err := run(&qualificationFloodTotals{}, refused); err == nil || errors.Is(err, errQualificationBlocked) {
		t.Fatalf("capacity refusal: %v", err)
	}
	// Blocking explains a simultaneous refusal and decides whether to drain.
	if _, err := run(&qualificationFloodTotals{Blocked: 1}, refused); !errors.Is(err, errQualificationBlocked) {
		t.Fatalf("blocking was hidden by a capacity refusal: %v", err)
	}
	for _, tc := range []struct {
		name        string
		elapsed     time.Duration
		err         error
		load, drain time.Duration
	}{
		{"complete", 45*time.Minute + time.Second, nil, 45 * time.Minute, 11 * time.Minute},
		{"blocked", 61 * time.Second, errors.Join(errors.New("minute 1"), errQualificationBlocked), 61 * time.Second, 0},
		{"other early end", 90 * time.Second, context.Canceled, 90 * time.Second, 11 * time.Minute},
	} {
		if load, drain := qualificationDurations(p, tc.elapsed, tc.err); load != tc.load || drain != tc.drain {
			t.Errorf("%s load=%s drain=%s want %s/%s", tc.name, load, drain, tc.load, tc.drain)
		}
	}
}
