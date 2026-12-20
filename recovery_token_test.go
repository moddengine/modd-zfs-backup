package main

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestRecursiveRestartTokenPath(t *testing.T) {
	cfg := Config{Name: "test", Source: Source{Dataset: "tank/data"}, Dest: "backup/data", Recursive: true}
	snaps := []snapshot{{Name: "mzb-test-new", GUID: 4}}
	const send = "send -nP -t token"
	for _, tc := range []struct {
		path    string
		expired bool
	}{
		{"@manual", false},
		{"/child@manual", false},
		{"/child@mzb-test-new", false},
		{"/child@hourly", true},
	} {
		t.Run(tc.path, func(t *testing.T) {
			dataset, _, _ := strings.Cut(tc.path, "@")
			resume := resumeState{Token: "token", Dest: cfg.Dest + dataset}
			name := cfg.Source.Dataset + tc.path
			src := &fakeRunner{output: map[string]string{send: "toname = " + name + "\n"}}
			wantPath := tc.path
			if tc.expired {
				wantPath = ""
				src.errors = map[string]error{send: &commandError{Stderr: "cannot resume send: '" + name + "' used in the initial send no longer exists"}}
			}
			_, _, err := validateResumeToken(context.Background(), src, cfg, snaps, resume)
			var restart *recursiveRestartError
			if !errors.As(err, &restart) || restart.livePath != wantPath || !strings.Contains(err.Error(), name) {
				t.Fatalf("got %#v, want recursive restart for %q with live path %q", err, name, wantPath)
			}
		})
	}
}

func TestValidateRecoveryTarget(t *testing.T) {
	target := &snapshot{Name: "mzb-test-new"}
	sent := map[string]uint64{"@hourly": 1, "/child@hourly": 2, "/child@mzb-test-new": 3}
	for _, tc := range []struct {
		path             string
		skipIntermediate bool
		wantOK           bool
	}{
		{"", false, true},
		{"@hourly", false, true},
		{"/child@hourly", false, true},
		{"/child@mzb-test-new", true, true},
		{"/child@manual", false, false},
		{"/other@hourly", false, false},
		{"/child@hourly", true, false},
		{"@hourly", true, false},
	} {
		err := validateRecoveryTarget(tc.path, sent, target, tc.skipIntermediate)
		if (err == nil) != tc.wantOK {
			t.Errorf("path=%q skipIntermediate=%t: err=%v, wantOK=%t", tc.path, tc.skipIntermediate, err, tc.wantOK)
		}
	}
}
