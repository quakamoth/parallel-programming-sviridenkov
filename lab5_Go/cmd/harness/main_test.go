package main

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

func runJSON(t *testing.T, args ...string) map[string]any {
	t.Helper()
	var stdout bytes.Buffer
	if err := run(args, &stdout); err != nil {
		t.Fatalf("harness %v: %v", args, err)
	}
	text := stdout.String()
	if strings.Count(text, "\n") != 1 || !strings.HasPrefix(text, "{") {
		t.Fatalf("ожидалась одна строка JSON, получено %q", text)
	}
	var payload map[string]any
	if err := json.Unmarshal(stdout.Bytes(), &payload); err != nil {
		t.Fatalf("некорректный JSON: %v", err)
	}
	return payload
}

func TestProtocolInfoAndRequiredFields(t *testing.T) {
	info := runJSON(t, "info")
	if info["lab"] != float64(5) || info["language"] != "go" || info["reclamation"] != "gc" {
		t.Fatalf("неверный info: %#v", info)
	}

	stack := runJSON(t, "stack", "2", "100")
	if _, ok := stack["freed"]; !ok {
		t.Fatal("stack обязан печатать freed")
	}
	if _, ok := stack["recycled"]; ok {
		t.Fatal("recycled не заменяет обязательный freed")
	}

	bench := runJSON(t, "bench", "2", "100")
	if _, ok := bench["operations"]; !ok {
		t.Fatal("bench обязан печатать operations")
	}
	if _, ok := bench["ops"]; ok {
		t.Fatal("старое имя ops не должно появляться в JSON")
	}
}

func TestProtocolRejectsInvalidArguments(t *testing.T) {
	for _, args := range [][]string{
		{"stack", "0", "1"},
		{"stack", "257", "1"},
		{"bench", "257", "1"},
		{"stack", "1", "1", "guarded"},
		{"aba"},
		{"info", "extra"},
	} {
		var stdout bytes.Buffer
		if err := run(args, &stdout); err == nil {
			t.Fatalf("команда %v должна быть отвергнута", args)
		}
		if stdout.Len() != 0 {
			t.Fatalf("команда %v напечатала stdout при ошибке: %q", args, stdout.String())
		}
	}
}
