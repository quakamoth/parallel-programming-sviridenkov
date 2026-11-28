package main

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"
	"testing"
)

func success(t *testing.T, args ...string) map[string]json.RawMessage {
	t.Helper()
	var stdout bytes.Buffer
	if err := run(args, &stdout); err != nil {
		t.Fatalf("harness %q: %v", args, err)
	}
	text := stdout.String()
	if strings.Count(text, "\n") != 1 || !strings.HasSuffix(text, "\n") {
		t.Fatalf("harness %q: не одна строка JSON: %q", args, text)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(stdout.Bytes(), &fields); err != nil || fields == nil {
		t.Fatalf("harness %q: неверный JSON: %v, %q", args, err, text)
	}
	return fields
}

func failure(t *testing.T, args ...string) {
	t.Helper()
	var stdout bytes.Buffer
	if err := run(args, &stdout); err == nil {
		t.Fatalf("harness %q: ожидалась ошибка", args)
	}
	if stdout.Len() != 0 {
		t.Fatalf("harness %q: stdout при ошибке не пуст: %q", args, stdout.String())
	}
}

func number(t *testing.T, fields map[string]json.RawMessage, name string) uint64 {
	t.Helper()
	raw, ok := fields[name]
	if !ok {
		t.Fatalf("нет поля %q", name)
	}
	value, err := strconv.ParseUint(string(raw), 10, 64)
	if err != nil {
		t.Fatalf("поле %q=%q не число: %v", name, raw, err)
	}
	return value
}

func boolean(t *testing.T, fields map[string]json.RawMessage, name string) bool {
	t.Helper()
	raw, ok := fields[name]
	if !ok {
		t.Fatalf("нет поля %q", name)
	}
	if string(raw) != "true" && string(raw) != "false" {
		t.Fatalf("поле %q=%q не bool", name, raw)
	}
	return string(raw) == "true"
}

func TestInfoAndAllCommandsEmitSingleJSONLines(t *testing.T) {
	info := success(t, "info")
	if number(t, info, "lab") != 7 {
		t.Fatal("неверный номер работы")
	}
	if string(info["language"]) != `"go"` {
		t.Fatalf("language=%s", info["language"])
	}
	if string(info["schedules"]) != `["static","dynamic","guided"]` {
		t.Fatalf("schedules=%s", info["schedules"])
	}

	for command, expected := range map[string]uint64{
		"map":  2_188_655_159_847_384_115,
		"skew": 1_350_831_451_508_887_918,
	} {
		for _, schedule := range []string{"static", "dynamic", "guided"} {
			fields := success(t, command, "7", "8", schedule)
			if number(t, fields, "checksum") != expected || number(t, fields, "expected") != expected {
				t.Fatalf("%s/%s: неверный checksum", command, schedule)
			}
			if number(t, fields, "elements") != 7 || number(t, fields, "threads") != 8 {
				t.Fatalf("%s/%s: неверные elements/threads", command, schedule)
			}
			if string(fields["schedule"]) != `"`+schedule+`"` {
				t.Fatalf("schedule=%s", fields["schedule"])
			}
		}
	}
	stress := success(t, "stress", "7", "8")
	if number(t, stress, "checksum") != 2_188_655_159_847_384_115 || string(stress["schedule"]) != `"static"` {
		t.Fatal("неверный stress")
	}
	reference := success(t, "reference", "7")
	if number(t, reference, "checksum") != 2_188_655_159_847_384_115 || boolean(t, reference, "skew") {
		t.Fatal("неверный reference")
	}
	referenceSkew := success(t, "reference", "7", "skew")
	if number(t, referenceSkew, "checksum") != 1_350_831_451_508_887_918 || !boolean(t, referenceSkew, "skew") {
		t.Fatal("неверный reference skew")
	}
	speedup := success(t, "speedup", "1000", "3")
	if !boolean(t, speedup, "checksums_match") || speedup["one_thread_sec"] == nil || speedup["many_threads_sec"] == nil || speedup["speedup"] == nil {
		t.Fatal("неверный speedup")
	}
	for _, schedule := range []string{"static", "dynamic", "guided"} {
		bench := success(t, "bench", "1000", "3", schedule)
		if number(t, bench, "elements") != 1000 || bench["seconds"] == nil || bench["elements_per_sec"] == nil {
			t.Fatalf("неверный bench/%s", schedule)
		}
	}
	empty := success(t, "map", "0", "17", "guided")
	if number(t, empty, "checksum") != 0 || number(t, empty, "min_items") != 0 || number(t, empty, "max_items") != 0 {
		t.Fatal("неверный пустой map")
	}
}

func TestDefaultsAndEmptyMeasurements(t *testing.T) {
	if string(success(t, "map", "7", "2")["schedule"]) != `"static"` {
		t.Fatal("map по умолчанию не static")
	}
	if string(success(t, "skew", "7", "2")["schedule"]) != `"static"` {
		t.Fatal("skew по умолчанию не static")
	}
	bench := success(t, "bench", "0", "2")
	if string(bench["elements_per_sec"]) != "0" {
		t.Fatalf("пустой elements_per_sec=%s", bench["elements_per_sec"])
	}
	speedup := success(t, "speedup", "0", "2")
	if string(speedup["speedup"]) != "0" || !boolean(t, speedup, "checksums_match") {
		t.Fatal("неверный пустой speedup")
	}
}

func TestErrorsProduceNoStdout(t *testing.T) {
	for _, args := range [][]string{
		{"заведомо-неизвестная-команда"},
		{},
		{"map", "10", "0"},
		{"skew", "10", "0"},
		{"stress", "10", "0"},
		{"bench", "10", "0"},
		{"speedup", "10", "0"},
		{"map", "10", "2", "unknown"},
		{"map", "-1", "2"},
		{"map", "abc", "2"},
		{"reference", "10", "uniform"},
		{"stress", "10", "2", "dynamic"},
		{"info", "extra"},
		{"map", "18446744073709551615", "1"},
		{"map", "10", "18446744073709551615"},
	} {
		failure(t, args...)
	}
}
