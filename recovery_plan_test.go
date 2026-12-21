package main

import (
	"errors"
	"io"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
)

func TestRecoveryPinsMissingIntermediateOnIncompleteChild(t *testing.T) {
	cfg := Config{Source: Source{Dataset: "tank/data"}, Dest: "backup/data", Recursive: true}
	target := &snapshot{Name: "end", GUIDs: map[string]uint64{"": 1, "/child": 4}}
	// The inventories start immediately after the held base. Only B made
	// it to the child, so the retry must protect A as well as B.
	sent := map[string]uint64{"@end": 1, "/child@a": 2, "/child@b": 3, "/child@end": 4}
	received := map[string]uint64{"@end": 1, "/child@b": 3}
	plan, err := selectRecoveryRollbacks(cfg, target, sent, received, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(plan.rollback, map[string]uint64{"/child@b": 3}) {
		t.Fatalf("unexpected rollback: %v", plan.rollback)
	}

	source := &recoverySource{t: t, guids: map[string]uint64{}, pins: map[string]string{}}
	for path, guid := range sent {
		source.guids[cfg.Source.Dataset+path] = guid
	}
	var protection recoveryHolds
	defer protection.release()
	if err := protection.pin(t.Context(), source, cfg.Source.Dataset, sent, logger{io.Discard}); err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(protection.snapshots, sent) {
		t.Fatalf("protected %v, want %v", protection.snapshots, sent)
	}
}

func TestSelectRecoveryRollbacks(t *testing.T) {
	const expired = "/child@autosnap_2026-12-13_03:15:05_hourly"
	cfg := Config{Source: Source{Dataset: "tank/data"}, Dest: "backup/data", Recursive: true}
	target := &snapshot{Name: "new", GUIDs: map[string]uint64{"": 1, "/child": 2, "/other": 3}}
	restart := &recursiveRestartError{targetName: "tank/data/child@autosnap_2026-12-13_04:00:05_hourly"}
	sent := map[string]uint64{
		"@new": 1, "/child@new": 2, "/other@new": 3,
		"/child@live": 4, "/other@missing": 5,
	}
	received := map[string]uint64{
		"@new": 1, "@pruned": 6, "/other@new": 3,
		"/child@live": 4, expired: 7,
	}
	before := maps.Clone(received)
	blockers := map[string]error{"": errors.New("bookmark on completed root")}
	plan, err := selectRecoveryRollbacks(cfg, target, sent, received, blockers, restart)
	if err != nil {
		t.Fatal(err)
	}
	if !maps.Equal(received, before) {
		t.Fatalf("changed received inventory from %v to %v", before, received)
	}
	if !maps.Equal(plan.rollback, map[string]uint64{"/child@live": 4, expired: 7, "/other@new": 3}) ||
		!maps.Equal(plan.resend, map[string]uint64{"/child@live": 4, "/other@missing": 5}) ||
		!maps.Equal(plan.expired, map[string]uint64{expired: 7}) {
		t.Fatalf("unexpected recovery plan: %+v", plan)
	}

	blockers["/other"] = errors.New("hold on target with missing intermediate")
	if _, err := selectRecoveryRollbacks(cfg, target, sent, received, blockers, restart); !errors.Is(err, blockers["/other"]) {
		t.Fatalf("expected rollback blocker, got %v", err)
	}
}

func TestRecoveryPlanNewSubtrees(t *testing.T) {
	cfg := Config{Name: "test", Recursive: true, Dest: "backup/data", Source: Source{Dataset: "tank/data"}}
	base := snapshot{Name: "base", GUID: 1, GUIDs: map[string]uint64{"": 1}}
	target := snapshot{Name: "end", GUID: 2, GUIDs: map[string]uint64{"": 2, "/new": 3, "/new/sub": 4}}
	for _, tc := range []struct {
		name    string
		listing string
		token   bool
		reject  bool
	}{
		{"complete", "backup/data/new@end 3 1\nbackup/data/new/sub@end 4 0\n", false, false},
		{"missing descendant", "backup/data/new@end 3 0\n", false, true},
		{"missing new target", "backup/data/new@keep 5 0\n", false, true},
		{"empty without proof", "", false, true},
		{"unrelated descendant", "backup/data/new/sub@keep 6 0\n", true, true},
		{"child bookmark", "backup/data/new#keep 5 -\n", true, true},
		{"empty first stream", "", true, false},
		{"already received", "backup/data/new@end 3 0\n", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inv := recoveryInventory{cfg: cfg, base: &base, target: &target, datasets: map[string]bool{"": true, "/new": true, "/archive": true}}
			if strings.Contains(tc.listing, "/new/sub") {
				inv.datasets["/new/sub"] = true
			}
			if tc.token {
				inv.resume = resumeState{"secret", "backup/data/new"}
				inv.token = hourlyReceive{"tank/data/new@end", 0, 3}
			}
			var err error
			inv.source, err = parseRecoveryTree([]byte("tank/data@base 1 1\ntank/data@end 2 0\ntank/data/new@end 3 0\ntank/data/new/sub@end 4 0\n"), cfg.Source.Dataset, &base, &target, true)
			if err != nil {
				t.Fatal(err)
			}
			inv.destination, err = parseRecoveryTree([]byte("backup/data@base 1 1\nbackup/data/archive#keep 5 -\n"+tc.listing), cfg.Dest, &base, &target, false)
			if err != nil {
				t.Fatal(err)
			}
			before := maps.Clone(inv.destination.stream)
			plan, err := planRecovery(inv)
			if !maps.Equal(before, inv.destination.stream) {
				t.Error("planner modified inventory")
			}
			if tc.reject {
				if err == nil || !reflect.DeepEqual(plan, recoveryPlan{}) {
					t.Errorf("expected refusal with no executable plan, got %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if len(plan.rollback) != 0 || plan.abort != inv.resume || !plan.preserve["/archive"] || !maps.Equal(plan.expected, inv.source.stream) {
				t.Fatal("unsafe plan or missing verification")
			}
			if !tc.token && !slices.Equal(plan.exclude, []string{"tank/data/new"}) {
				t.Fatalf("excluded %v", plan.exclude)
			}
		})
	}
}

func TestRecoveryLiveEndpoints(t *testing.T) {
	for _, tc := range []struct {
		name         string
		from, to     uint64
		skip, reject bool
	}{
		{"consecutive", 2, 3, false, false},
		{"nonconsecutive", 1, 3, false, true},
		{"wrong target", 2, 4, false, true},
		{"skip intermediate", 1, 3, true, false},
		{"skipped predecessor", 2, 3, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inv := recoveryInventory{
				cfg:         Config{Recursive: true, SkipIntermediate: tc.skip, Dest: "backup/data", Source: Source{Dataset: "tank/data"}},
				base:        &snapshot{Name: "base", GUID: 1, GUIDs: map[string]uint64{"": 1}},
				target:      &snapshot{Name: "end", GUID: 3, GUIDs: map[string]uint64{"": 3}},
				source:      recoveryTree{rows: map[string][]snapshot{"": {{Name: "base", GUID: 1}, {Name: "middle", GUID: 2}, {Name: "end", GUID: 3}}}, stream: map[string]uint64{"@middle": 2, "@end": 3}},
				destination: recoveryTree{rows: map[string][]snapshot{"": {{GUID: tc.from}}}},
				datasets:    map[string]bool{"": true}, resume: resumeState{"secret", "backup/data"}, token: hourlyReceive{"tank/data@end", tc.from, tc.to},
			}
			plan, err := planRecovery(inv)
			if (err != nil) != tc.reject {
				t.Errorf("unexpected result %v", err)
			}
			if err == nil && (plan.abort != inv.resume || (plan.expected["@middle"] != 0) == tc.skip) {
				t.Error("wrong token or intermediate policy")
			}
		})
	}
}

func TestRecoveryTreeRejectsAmbiguousRows(t *testing.T) {
	target := &snapshot{Name: "end", GUIDs: map[string]uint64{"": 3}}
	for _, row := range []string{"tank@end 4 0", "tank@other 3 0", "outside@end 5 0", "tank@other 0 0", "tank@bad@name 5 0", "tank/child@end 8 0"} {
		if _, err := parseRecoveryTree([]byte("tank@end 3 0\n"+row), "tank", nil, target, true); err == nil {
			t.Errorf("accepted %q", row)
		}
	}
}
