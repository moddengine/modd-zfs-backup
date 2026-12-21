package main

import (
	"context"
	"io"
	"slices"
	"strings"
	"testing"
	"time"
)

func testHourlyHistory(listing, dataset string, id transferIdentity) (string, error) {
	rows, err := parseHourlyListing([]byte(listing), dataset)
	if err != nil {
		return "", err
	}
	return hourlyHistory(rows, id)
}

func TestExpiredHourlyRequiresSavedHistory(t *testing.T) {
	const older = "@autosnap_2026-12-13_02:15:05_hourly"
	const latest = "@autosnap_2026-12-13_03:15:05_hourly"
	const interrupted = "tank/data@autosnap_2026-12-13_04:00:05_hourly"
	stubZstream(t, "fromguid = 3\ntoguid = 5\ntoname = "+interrupted+"\n")
	cfg := Config{Name: "test", Source: Source{Dataset: "tank/data"}, Dest: "backup/data", Recursive: true}
	base := snapshot{Name: "mzb-test-old", When: time.Unix(100, 0), GUID: 1, GUIDs: map[string]uint64{"": 1}}
	target := snapshot{Name: "mzb-test-new", When: time.Unix(200, 0), GUID: 4, GUIDs: map[string]uint64{"": 4}}
	resume := resumeState{Token: "token", Dest: cfg.Dest}
	restart := &recursiveRestartError{targetName: interrupted}
	for _, tc := range []struct {
		name, savedPredecessor              string
		hasOlder, latestOnSource, wantRetry bool
	}{
		{name: "direct predecessor", savedPredecessor: latest, wantRetry: true},
		{name: "direct predecessor renamed from manual", savedPredecessor: "@manual"},
		{name: "direct predecessor without history"},
		{name: "unrelated hourly before expired predecessor", hasOlder: true},
		{name: "unrelated hourly before live predecessor", hasOlder: true, latestOnSource: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := "tank/data@mzb-test-old 1 1\n"
			held := "tank/data@mzb-test-new"
			guids := "tank/data@mzb-test-new 4\n"
			if tc.latestOnSource {
				src += "tank/data" + latest + " 3 0\n"
				held = "tank/data" + latest + " " + held
				guids += "tank/data" + latest + " 3\n"
			}
			missing := &commandError{ExitCode: 1, Stderr: "dataset does not exist"}
			source := &fakeRunner{output: map[string]string{
				"holds -H -r tank/data@mzb-test-old":                                     "tank/data@mzb-test-old mzb-test\n",
				"list -H -p -t snapshot -o name,guid,userrefs -s createtxg -r tank/data": src + "tank/data@mzb-test-new 4 0\n",
				"get -H -p -o name,value guid " + held:                                   guids,
			}, errors: map[string]error{
				"list -H -o name tank/data" + older:  missing,
				"list -H -o name tank/data" + latest: missing,
			}}
			dst := "backup/data@mzb-test-old 1 1\n"
			times := "backup/data@mzb-test-old 1 100\n"
			if tc.hasOlder {
				dst += "backup/data" + older + " 2 0\n"
				times += "backup/data" + older + " 2 120\n"
			}
			dest := &fakeRunner{output: map[string]string{
				"get -H -p -o value guid backup/data@mzb-test-old":                                  "1",
				"list -H -o name -r backup/data":                                                    "backup/data",
				"holds -H -r backup/data@mzb-test-old":                                              "backup/data@mzb-test-old mzb-test\n",
				"list -H -p -t snapshot,bookmark -o name,guid,userrefs -s createtxg -r backup/data": dst + "backup/data" + latest + " 3 0\n",
				"list -H -p -t snapshot -o name,guid,creation -s createtxg -d 1 backup/data":        times + "backup/data" + latest + " 3 150\n",
				"get -H -o name,value -r receive_resume_token backup/data":                          "backup/data token\n",
				"get -H -p -o value guid backup/data" + older:                                       "2",
				"get -H -p -o value guid backup/data" + latest:                                      "3",
			}}
			if tc.savedPredecessor != "" {
				listing := "tank/data@mzb-test-old 1 100\ntank/data" + tc.savedPredecessor + " 3 150\n"
				id, err := newTransferIdentity(cfg, &base, &target, resume, hourlyReceive{interrupted, 3, 5})
				if err != nil {
					t.Fatal(err)
				}
				history, err := testHourlyHistory(listing, cfg.Source.Dataset, id)
				if err != nil {
					t.Fatal(err)
				}
				dest.output["get -H -s local -o value "+hourlyHistoryProp+" backup/data@mzb-test-old"] = history
			}
			var protection recoveryHolds
			defer protection.release()
			err := restartFromHeldBase(context.Background(), source, dest, cfg, &base, &target, resume, restart, &protection, logger{io.Discard})
			if tc.wantRetry {
				if err != nil || !slices.Contains(dest.calls, "destroy backup/data"+latest) {
					t.Fatalf("direct predecessor was not discarded: %v, calls %q", err, dest.calls)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), "saved source history") {
				t.Errorf("expected saved source history rejection, got %v", err)
			}
			for _, call := range append(source.calls, dest.calls...) {
				switch strings.Fields(call)[0] {
				case "list", "holds", "get":
				default:
					t.Errorf("unexpected mutation %q", call)
				}
			}
		})
	}
}

func TestHourlyHistoryRequiresMatchingTransfer(t *testing.T) {
	resume := resumeState{Token: "token", Dest: "backup/data"}
	const src = "tank/data@base 1 100\ntank/data@older 2 120\ntank/data@latest 3 150\n"
	id := transferIdentity{Backup: "test", Remote: true, Host: "example", Source: "tank/data", Destination: resume.Dest, Recursive: true,
		Base: transferBoundary{"base", 1, 1}, Target: transferBoundary{"target", 4, 4}, Token: resume.Token, ToName: "tank/data@lost", FromGUID: 3, ToGUID: 5}
	want, err := testHourlyHistory(src, "tank/data", id)
	if err != nil {
		t.Fatal(err)
	}
	// Keep compatibility with the history stored on the held base.
	if want != "v2:78fcd54baf34e8e421af508aaa247ef947353db29a3e7d1385881d6d30347d11" {
		t.Fatalf("saved hourly history format changed: %s", want)
	}
	for field, change := range map[string]func(*transferIdentity){
		"backup":         func(id *transferIdentity) { id.Backup = "other" },
		"source":         func(id *transferIdentity) { id.Source = "other/data" },
		"host":           func(id *transferIdentity) { id.Host = "other" },
		"remote":         func(id *transferIdentity) { id.Remote = false },
		"destination":    func(id *transferIdentity) { id.Destination = "other/data" },
		"suffix":         func(id *transferIdentity) { id.Suffix = "/child" },
		"raw":            func(id *transferIdentity) { id.Raw = true },
		"recursive":      func(id *transferIdentity) { id.Recursive = false },
		"skip":           func(id *transferIdentity) { id.SkipIntermediate = true },
		"base name":      func(id *transferIdentity) { id.Base.Name = "other" },
		"base root":      func(id *transferIdentity) { id.Base.Root++ },
		"base dataset":   func(id *transferIdentity) { id.Base.Dataset++ },
		"target name":    func(id *transferIdentity) { id.Target.Name = "other" },
		"target root":    func(id *transferIdentity) { id.Target.Root++ },
		"target dataset": func(id *transferIdentity) { id.Target.Dataset++ },
		"token":          func(id *transferIdentity) { id.Token = "another" },
		"fromguid":       func(id *transferIdentity) { id.FromGUID-- },
		"toguid":         func(id *transferIdentity) { id.ToGUID++ },
		"toname":         func(id *transferIdentity) { id.ToName = "tank/data@other" },
	} {
		changed := id
		change(&changed)
		if got, err := testHourlyHistory(src, "tank/data", changed); err == nil && got == want {
			t.Errorf("history ignored %s", field)
		}
	}
	dst := strings.ReplaceAll(src, "tank/", "backup/")
	for _, tc := range []struct {
		name, listing, token string
		target               uint64
		match                bool
	}{
		{"same chain", dst, "token", 4, true},
		{"different receive", dst, "another", 4, false},
		{"different backup", dst, "token", 9, false},
		{"renamed", strings.Replace(dst, "@older", "@local", 1), "token", 4, false},
		{"different GUID", strings.Replace(dst, " 2 ", " 9 ", 1), "token", 4, false},
		{"missing base", strings.Replace(dst, " 1 ", " 9 ", 1), "token", 4, false},
		{"missing predecessor", strings.Replace(dst, " 3 ", " 9 ", 1), "token", 4, false},
		{"extra snapshot", strings.Replace(dst, "backup/data@latest", "backup/data@local 9 145\nbackup/data@latest", 1), "token", 4, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			changed := id
			changed.Token = tc.token
			changed.Target.Root = tc.target
			got, err := testHourlyHistory(tc.listing, resume.Dest, changed)
			if (err == nil && got == want) != tc.match {
				t.Fatalf("history=%q err=%v want match=%t", got, err, tc.match)
			}
		})
	}
}
