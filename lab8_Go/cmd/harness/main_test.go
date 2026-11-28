package main

import (
	"bytes"
	"encoding/json"
	"math"
	"strings"
	"testing"
)

func runHarness(t *testing.T, args ...string) (string, error) {
	t.Helper()
	var stdout bytes.Buffer
	err := run(args, &stdout)
	return stdout.String(), err
}

func TestHarnessSuccessProtocol(t *testing.T) {
	cases := []struct {
		args []string
		want string
	}{
		{[]string{"info"}, `{"lab":8,"language":"go","features":["reduce","kahan","scan-inclusive","scan-exclusive","stress","benchmarks"]}`},
		{[]string{"reduce", "0", "17"}, `{"sum":0,"expected":0,"elements":0,"threads":17}`},
		{[]string{"reduce", "1000000", "17"}, `{"sum":500500000,"expected":500500000,"elements":1000000,"threads":17}`},
		{[]string{"reduce-float", "1000000", "1", "naive"}, `{"parallel":10000000000000000,"sequential":10000000000000000,"exact":10000000001000000,"parallel_error":1000000,"sequential_error":1000000,"kahan":false}`},
		{[]string{"reduce-float", "1000000", "8", "naive"}, `{"parallel":10000000000875000,"sequential":10000000000000000,"exact":10000000001000000,"parallel_error":125000,"sequential_error":1000000,"kahan":false}`},
		{[]string{"reduce-float", "1000000", "8", "kahan"}, `{"parallel":10000000001000000,"sequential":10000000000000000,"exact":10000000001000000,"parallel_error":0,"sequential_error":1000000,"kahan":true}`},
		{[]string{"reduce-float", "0", "8"}, `{"parallel":0,"sequential":0,"exact":0,"parallel_error":0,"sequential_error":0,"kahan":false}`},
		{[]string{"scan", "7", "3"}, `{"checksum":84,"expected":84,"mismatches":0,"mode":"inclusive"}`},
		{[]string{"scan", "7", "3", "exclusive"}, `{"checksum":56,"expected":56,"mismatches":0,"mode":"exclusive"}`},
		{[]string{"stress", "200000", "8"}, `{"checksum":9993383400000,"expected":9993383400000,"mismatches":0,"mode":"inclusive"}`},
	}
	for _, test := range cases {
		stdout, err := runHarness(t, test.args...)
		if err != nil {
			t.Fatalf("%v: %v", test.args, err)
		}
		if stdout != test.want+"\n" {
			t.Fatalf("%v: got %q, want %q", test.args, stdout, test.want+"\n")
		}
		if strings.Count(stdout, "\n") != 1 {
			t.Fatalf("%v: expected exactly one line", test.args)
		}
		var object map[string]any
		if err := json.Unmarshal([]byte(stdout), &object); err != nil {
			t.Fatalf("%v: invalid JSON: %v", test.args, err)
		}
	}

	for _, command := range []string{"bench-reduce", "bench-scan"} {
		stdout, err := runHarness(t, command, "1000", "3")
		if err != nil {
			t.Fatalf("%s: %v", command, err)
		}
		if strings.Count(stdout, "\n") != 1 {
			t.Fatalf("%s: expected exactly one line", command)
		}
		var result benchmarkOutput
		if err := json.Unmarshal([]byte(stdout), &result); err != nil {
			t.Fatalf("%s: %v", command, err)
		}
		if result.Elements != 1000 || result.Seconds <= 0 || math.IsNaN(result.Seconds) ||
			result.ElementsPerSec <= 0 || math.IsInf(result.ElementsPerSec, 0) {
			t.Fatalf("%s: invalid result %+v", command, result)
		}
	}
}

func TestHarnessErrorsProduceNoStdout(t *testing.T) {
	cases := [][]string{
		{}, {"unknown"}, {"info", "extra"},
		{"reduce", "7", "0"}, {"reduce-float", "7", "0", "kahan"},
		{"scan", "7", "0", "exclusive"}, {"stress", "7", "0"},
		{"bench-reduce", "7", "0"}, {"bench-scan", "7", "0"},
		{"reduce", "-1", "2"}, {"reduce", "7"},
		{"reduce-float", "7", "2", "other"}, {"scan", "7", "2", "other"},
		{"stress", "7", "2", "inclusive"},
	}
	for _, args := range cases {
		stdout, err := runHarness(t, args...)
		if err == nil {
			t.Fatalf("%v: expected error", args)
		}
		if stdout != "" {
			t.Fatalf("%v: error wrote stdout %q", args, stdout)
		}
	}
}
