package main

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"unicode"
)

// Only a literal level-two heading outside another code example can own
// publication text. Never copy surrounding troubleshooting evidence.
func block(src string) (string, error) {
	lines := strings.Split(strings.ReplaceAll(src, "\r\n", "\n"), "\n")
	var body, fence string
	comment := false
	for i := 0; i < len(lines); i++ {
		line := strings.TrimSpace(lines[i])
		if fence != "" {
			if strings.HasPrefix(line, fence) && strings.Trim(line, fence[:1]) == "" {
				fence = ""
			}
			continue
		}
		// Do not turn a hidden draft into a publication. Reject ambiguous
		// headings so a commented block cannot satisfy an entry requirement.
		if comment || strings.Contains(line, "<!--") {
			if strings.EqualFold(line, "## Release impact") {
				return "", errors.New("release heading inside comment")
			}
			comment = strings.LastIndex(line, "<!--") > strings.LastIndex(line, "-->") ||
				(comment && !strings.Contains(line, "-->"))
			continue
		}
		if strings.HasPrefix(line, "~~~") || strings.HasPrefix(line, "```") {
			fence = line[:len(line)-len(strings.TrimLeft(line, line[:1]))]
			continue
		}
		if !strings.EqualFold(line, "## Release impact") {
			continue
		}
		if body != "" || lines[i] != "## Release impact" {
			return "", errors.New("duplicate or malformed Release impact heading")
		}
		i++
		for i < len(lines) && strings.TrimSpace(lines[i]) == "" {
			i++
		}
		if i >= len(lines) || lines[i] != "```yaml" {
			return "", errors.New("missing YAML release fence")
		}
		i++
		start := i
		for i < len(lines) && lines[i] != "```" {
			i++
		}
		if i >= len(lines) || i == start {
			return "", errors.New("empty or unterminated release fence")
		}
		body = strings.Join(lines[start:i], "\n")
		if strings.TrimSpace(body) == "" {
			return "", errors.New("blank release fence")
		}
	}
	return body, nil
}

var (
	outcomeID = regexp.MustCompile("^[a-z][a-z0-9]*(-[a-z0-9]+)*$")
	reference = regexp.MustCompile("^(ADR|TSR)-[0-9]{4}$")
	setting   = regexp.MustCompile("^(@(file|text)|[a-zA-Z0-9_-]+([.][a-zA-Z0-9_-]+)*)$")
	unsafe    = regexp.MustCompile("(?i)(@[^ ]+|://|www[.]|[<>|`\\[\\]\\\\]|github_pat_|gh[pousr]_|bearer +|-----begin |(password|secret|token|api[_ -]?key) *[:=])")
)

func cleanText(raw any) (string, error) {
	value, ok := raw.(string)
	value = strings.TrimSpace(value)
	if !ok || len(value) == 0 || len(value) > 1024 || unsafe.MatchString(value) ||
		strings.IndexFunc(value, func(r rune) bool { return unicode.IsControl(r) || unicode.Is(unicode.Cf, r) }) >= 0 {
		return "", errors.New("expected short plain text without markup or credentials")
	}
	return value, nil
}

func checkList(name string, value any, id string) error {
	list, ok := value.([]any)
	if !ok || len(list) == 0 || len(list) > 128 {
		return fmt.Errorf("invalid %s list", name)
	}
	seen := map[string]bool{}
	for _, raw := range list {
		key, ok := raw.(string)
		if name == "configuration" {
			var err error
			key, err = checkSetting(raw)
			if err != nil {
				return err
			}
		} else if !ok || !validItem(name, key, id) {
			return fmt.Errorf("invalid %s item", name)
		}
		if seen[key] {
			return fmt.Errorf("duplicate %s item", name)
		}
		seen[key] = true
	}
	return nil
}

func validItem(name, key, id string) bool {
	switch name {
	case "audience":
		return slices.Contains([]string{"server", "console", "website", "configuration", "internal"}, key)
	case "references":
		return reference.MatchString(key)
	case "supersedes":
		return len(key) <= 96 && outcomeID.MatchString(key) && key != id
	}
	return false
}

func checkSetting(raw any) (string, error) {
	cfg, ok := raw.(map[string]any)
	if !ok || len(cfg) != 6 {
		return "", errors.New("expected six configuration fields")
	}
	name, nameOK := cfg["file"].(string)
	key, keyOK := cfg["setting"].(string)
	if !nameOK || !keyOK || !publicFile(name) || len(key) > 256 || !setting.MatchString(key) {
		return "", errors.New("invalid file or setting")
	}
	for _, field := range []string{"change", "shipped", "omitted", "activation"} {
		value, err := cleanText(cfg[field])
		if err != nil {
			return "", fmt.Errorf("configuration %s: %w", field, err)
		}
		cfg[field] = value
	}
	return name + ":" + key, nil
}

func extract(name, src string) (map[string]any, error) {
	if len(src) > maxSource {
		return nil, errors.New("document too large")
	}
	if strings.HasSuffix(name, ".md") {
		body, err := block(src)
		if err != nil || body == "" {
			return nil, err
		}
		src = body
	} else if !strings.HasSuffix(name, ".yaml") {
		return nil, errors.New("unknown source extension")
	}
	if len(src) > maxImpact {
		return nil, errors.New("release entry too large")
	}
	doc, err := document(src, true)
	if err != nil {
		return nil, err
	}
	var entry map[string]any
	if doc.Decode(&entry) != nil {
		return nil, errors.New("invalid release entry")
	}
	id, idOK := entry["id"].(string)
	if !idOK || len(id) > 96 || !outcomeID.MatchString(id) {
		return nil, errors.New("invalid outcome id")
	}
	for _, field := range []string{"title", "summary", "reason", "audience", "operator_action"} {
		if _, ok := entry[field]; !ok {
			return nil, fmt.Errorf("missing %s", field)
		}
	}
	for field, raw := range entry {
		switch field {
		case "id":
		case "audience", "references", "supersedes", "configuration":
			if err := checkList(field, raw, id); err != nil {
				return nil, err
			}
		case "operator_action":
			action, actionOK := raw.(string)
			if !actionOK || !slices.Contains([]string{"none", "optional", "recommended", "required"}, action) {
				return nil, errors.New("invalid operator_action")
			}
			if action != "none" && entry["recommendation"] == nil {
				return nil, errors.New("operator action needs a recommendation")
			}
		case "title", "summary", "reason", "impact", "recommendation":
			text, err := cleanText(raw)
			if err != nil {
				return nil, fmt.Errorf("%s: %w", field, err)
			}
			entry[field] = text
		default:
			return nil, errors.New("unknown release field")
		}
	}
	return entry, nil
}
