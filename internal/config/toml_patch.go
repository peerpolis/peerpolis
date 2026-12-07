package config

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

func formatTOMLStringArray(values []string) string {
	quoted := make([]string, 0, len(values))
	for _, v := range values {
		v = strings.TrimSpace(v)
		if v == "" {
			continue
		}
		quoted = append(quoted, quoteTOMLString(v))
	}
	return "[" + strings.Join(quoted, ", ") + "]"
}

func writePatchResult(path string, joined, preImage []byte, mode os.FileMode, exists bool) error {
	if !exists {
		dir := filepath.Dir(path)
		if err := os.MkdirAll(dir, 0o750); err != nil {
			return fmt.Errorf("create config dir %q: %w", dir, err)
		}
		if err := os.WriteFile(path, joined, 0o600); err != nil {
			return fmt.Errorf("write config %q: %w", path, err)
		}
		return nil
	}
	return writeConfigFileAtomic(path, joined, preImage, mode)
}

// patchTableKeys patches desired key/value pairs inside the top-level [tableName]
// TOML table, preserving comments, blank lines, key ordering, inline comments,
// multiline values in other keys, and all unrelated tables verbatim. If the table
// is absent, it is appended cleanly at the end of the document.
func patchTableKeys(lines []configLine, tableName string, desired [][2]string) ([]configLine, error) {
	states := make([]tomlMultilineState, len(lines))
	state := tomlMultilineNone
	for i := range lines {
		states[i] = state
		state = scanMultilineState(lines[i].text, state)
	}

	eol := preferredLineEnding(lines)
	span, found := findTableSpan(lines, states, tableName)
	if !found {
		texts := []string{"[" + tableName + "]"}
		for _, kv := range desired {
			texts = append(texts, kv[0]+" = "+kv[1])
		}
		if len(lines) > 0 && strings.TrimSpace(lines[len(lines)-1].text) != "" {
			texts = append([]string{""}, texts...)
		}
		return appendLinesAtEnd(lines, texts, eol), nil
	}

	type valueReplacement struct {
		text       string
		start, end int
	}
	replacements := make(map[int]valueReplacement, len(desired))
	replaced := make(map[string]struct{}, len(desired))

	for _, kv := range desired {
		key, value := kv[0], kv[1]
		keyLine := -1
		for i := span.header + 1; i < span.end; i++ {
			if states[i] != tomlMultilineNone {
				continue
			}
			if _, ok := matchStorageKeyLine(lines[i].text, key); ok {
				keyLine = i
				break
			}
		}
		if keyLine < 0 {
			continue
		}
		eq, _ := matchStorageKeyLine(lines[keyLine].text, key)
		valueStart := eq + 1
		for valueStart < len(lines[keyLine].text) &&
			(lines[keyLine].text[valueStart] == ' ' || lines[keyLine].text[valueStart] == '\t') {
			valueStart++
		}
		endLine, endCol, err := scanTOMLValueEnd(lines, keyLine, valueStart)
		if err != nil {
			return nil, fmt.Errorf("%s.%s: %w", tableName, key, err)
		}
		replacements[keyLine] = valueReplacement{
			text:  lines[keyLine].text[:valueStart] + value + lines[endLine].text[endCol:],
			start: keyLine,
			end:   endLine,
		}
		replaced[key] = struct{}{}
	}

	inserts := make([]string, 0, len(desired))
	for _, kv := range desired {
		if _, ok := replaced[kv[0]]; ok {
			continue
		}
		inserts = append(inserts, kv[0]+" = "+kv[1])
	}

	out := make([]configLine, 0, len(lines)+len(inserts))
	inserted := len(inserts) == 0
	insertAt := len(lines)
	if !inserted {
		insertAt = storageInsertionPoint(lines, states, span)
		for _, r := range replacements {
			if insertAt > r.start && insertAt <= r.end {
				insertAt = r.end + 1
			}
		}
	}
	emitInserts := func() {
		for _, text := range inserts {
			out = append(out, configLine{text: text, eol: eol})
		}
		inserted = true
	}

	for i := 0; i < len(lines); i++ {
		if i == insertAt && !inserted {
			emitInserts()
		}
		if r, ok := replacements[i]; ok {
			out = append(out, configLine{text: r.text, eol: lines[r.end].eol})
			i = r.end
			continue
		}
		out = append(out, lines[i])
	}
	if !inserted {
		out = appendLinesAtEnd(out, inserts, eol)
	}
	return out, nil
}
