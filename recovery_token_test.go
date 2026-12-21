package main

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestEarlierHourly(t *testing.T) {
	const prefix = "modd/host/caddy@autosnap_2026-12-13_"
	const early = prefix + "03:15:05_hourly"
	const late = prefix + "04:00:05_hourly"
	expired := &recursiveRestartError{targetName: late}
	for _, tc := range []struct {
		restart *recursiveRestartError
		path    string
		want    bool
	}{
		{expired, early, true},
		{expired, "modd/host@autosnap_2026-12-13_03:15:05_hourly", false},
		{expired, "modd/host/other@autosnap_2026-12-13_03:15:05_hourly", false},
		{expired, late, false},
		{expired, prefix + "05:00:05_hourly", false},
		{expired, prefix + "02:65:05_hourly", false},
		{expired, prefix + "01:00:05_daily", false},
		{expired, early + "-keep", false},
		{expired, "modd/host/caddy@manual", false},
		{&recursiveRestartError{targetName: late, livePath: "/caddy@live"}, early, false},
		{&recursiveRestartError{targetName: prefix + "04:00:05_daily"}, early, false},
		{nil, early, false},
	} {
		if got := earlierHourly(tc.restart, tc.path); got != tc.want {
			t.Errorf("earlierHourly(%v, %s) = %t, want %t", tc.restart, tc.path, got, tc.want)
		}
	}
}

func TestTokenFieldFormats(t *testing.T) {
	for _, listing := range []string{"fromguid = 0x6\ntoname = tank/data@hourly\n", "  fromguid: 0x6\n  toname: 'tank/data@hourly'\n"} {
		if tokenField([]byte(listing), "fromguid") != "0x6" || tokenField([]byte(listing), "toname") != "tank/data@hourly" {
			t.Errorf("failed to read zstream fields from %q", listing)
		}
	}
}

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
