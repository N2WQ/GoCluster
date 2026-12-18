package main

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

const valid = "id: flood-events\ntitle: Flood diagnostics\naudience: [server, configuration]\nsummary: >\n  Événements\n  by source.\nreason: Investigate suppressed traffic.\noperator_action: optional\nrecommendation: Restrict access.\n"

const options = "configuration:\n  - file: app.yaml\n    setting: logging.flood_events.enabled\n    change: added\n    shipped: 'true'\n    omitted: 'false'\n    activation: restart\nreferences: [ADR-0425, TSR-0160]\n"

func fenced(text string) string {
	return "## Release impact\n\n```yaml\n" + text + "```\n"
}

func TestEnvelope(t *testing.T) {
	src := strings.ReplaceAll("## Details\nPrivate incident evidence.\n"+fenced(valid+options)+"## Links\nPrivate URL", "\n", "\r\n")
	env := request{Entries: map[string]string{"report.md": src, "old.md": "## Root cause\nprivate"}}
	data, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	if err := run(bytes.NewReader(data), &output); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(strings.ToLower(output.String()), "private") || strings.Contains(output.String(), "old.md") ||
		!strings.Contains(output.String(), `"summary":"Événements by source."`) ||
		!strings.Contains(output.String(), `"omitted":"false"`) {
		t.Fatal(output.String())
	}
	env.Entries["old/report.md"] = src
	data, err = json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	if err := run(bytes.NewReader(data), io.Discard); err != nil {
		t.Fatalf("old-to-current comparison: %v", err)
	}
	env.Entries["another.yaml"] = valid
	data, err = json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	if err := run(bytes.NewReader(data), io.Discard); err == nil {
		t.Fatal("duplicate outcome")
	}
}

func TestRejectInvalid(t *testing.T) {
	for _, input := range []string{
		strings.Replace(valid, "recommendation: Restrict access.", "", 1), valid + "title: duplicate\n", valid + "extra: x\n", valid + "---\n{}\n",
		valid + "impact: &a text\nreferences: [*a]\n",
		valid + "impact: !!str text\n", valid + "impact: '<script>'\n",
		valid + "impact: '[x](javascript:alert)'\n", valid + "impact: 'Password: test123'\n",
		valid + "impact: " + strings.Repeat("[", 40) + "x" + strings.Repeat("]", 40) + "\n",
		valid + "references: [ADR-9999, ADR-9999]\n", valid + "supersedes: [flood-events]\n",
		valid + "supersedes: [a]\n" + strings.Repeat(" ", maxImpact),
		valid + strings.Replace(options, "'false'", "false", 1), valid + strings.Replace(options, "app.yaml", "openai.yaml", 1),
		strings.Replace(valid, "optional", "sometimes", 1), strings.Replace(valid, "server", "random", 1),
	} {
		if _, err := extract("source.yaml", input); err == nil {
			t.Fatalf("accepted %.240s", input)
		}
	}
	for _, src := range []string{fenced(valid) + fenced(valid), fenced(""), fenced("\n"), "<!--\n" + fenced(valid) + "-->", "## Release impact\n```yaml\n" + valid} {
		if _, err := extract("record.md", src); err == nil {
			t.Fatal("accepted bad fence")
		}
	}
	if entry, err := extract("example.md", "~~~~md\n"+fenced(valid)+"~~~~"); err != nil || entry != nil {
		t.Fatal("published a sample")
	}
	for _, src := range []string{"{} {}", "{}\xff", strings.Repeat(" ", maxRequest+1)} {
		if err := run(strings.NewReader(src), io.Discard); err == nil {
			t.Fatal("invalid envelope")
		}
	}
}

func TestInventory(t *testing.T) {
	for _, tc := range []struct {
		old, next string
		want      []string
	}{
		{"x: true\n", "x: 'true'\n", []string{"x"}},
		{"x: true\n", "x: true # documented\n", []string{"@text"}},
		{"x: true\n", "x: true\r\n", nil},
		{"x: [a,b]", "x: [b,a]", []string{"x"}},
		{"x: {a: 1,b: 2}", "x: {b: 2,a: 1}", []string{"@text"}},
		{"", "x: {one: 1, two: 2}", []string{"x.one", "x.two"}},
		{"x: false", "", []string{"x"}},
		{"10: false", "'10': false", []string{"10"}},
		{"", "{}", []string{"@file"}},
	} {
		before, after := map[string]string{}, map[string]string{}
		if tc.old != "" {
			before["a.yml"] = tc.old
		}
		if tc.next != "" {
			after["a.yml"] = tc.next
		}
		got, err := compare("a.yml", before, after)
		if err != nil || !slices.Equal(got, tc.want) {
			t.Errorf("%v: got %v, %v", tc, got, err)
		}
	}
	for _, bad := range []string{"x: a\nx: b", "a.b: 1", "x: &x v\ny: *x"} {
		if _, err := compare("a.yml", nil, map[string]string{"a.yml": bad}); err == nil {
			t.Errorf("accepted %s", bad)
		}
	}
}

func TestPublicYAML(t *testing.T) {
	files, err := filepath.Glob("../../data/config/*.yaml")
	if err != nil || len(files) == 0 {
		t.Fatal("missing public config")
	}
	for _, path := range files {
		name := filepath.Base(path)
		if !publicFile(name) {
			continue
		}
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		keys, err := compare(name, nil, map[string]string{name: string(data)})
		if err != nil || len(keys) == 0 {
			t.Errorf("%s: %v", name, err)
		}
		if name == "app.yaml" && !slices.Contains(keys, "logging.flood_events.enabled") {
			t.Error("missing flood diagnostics")
		}
	}
}

func FuzzImpact(f *testing.F) {
	f.Add(valid)
	f.Add("x: &x [*x]")
	f.Fuzz(func(t *testing.T, text string) {
		entry, err := extract("note.yaml", text)
		if err == nil {
			if entry == nil || entry["id"] == nil {
				t.Fatal("missing id")
			}
			if _, err := extract("note.yaml", text+"\n---\na: b"); err == nil {
				t.Fatal("trailing document accepted")
			}
		}
		_, _ = extract("note.md", text)
	})
}
