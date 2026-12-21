package main

import (
	"context"
	"io"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestSaveHourlyHistoryRequiresTransferRange(t *testing.T) {
	const (
		to          = "autosnap_2026-12-13_04:15:05_hourly"
		decoded     = "fromguid = 2\ntoguid = 0x4\ntoname = tank/data/child@" + to + "\n"
		start       = "tank/data/child@mzb-test-old 1 100\n"
		previous    = "tank/data/child@previous 2 150\n"
		interrupted = "tank/data/child@" + to + " 4 200\n"
		end         = "tank/data/child@mzb-test-new 3 200\n"
		chain       = start + previous + interrupted + end
	)
	cfg := Config{Name: "test", Source: Source{Dataset: "tank/data"}, Dest: "backup/data", Recursive: true}
	base := snapshot{Name: "mzb-test-old", GUID: 5, GUIDs: map[string]uint64{"": 5, "/child": 1}}
	target := snapshot{Name: "mzb-test-new", GUID: 6}
	for _, tc := range []struct {
		name, listing, token string
		save                 bool
	}{
		{"our failed send", chain, decoded, true},
		{"from held base", start + interrupted + end, strings.Replace(decoded, "fromguid = 2", "fromguid = 1", 1), true},
		{"non-hourly intermediate", strings.Replace(chain, to, "daily", 1), strings.Replace(decoded, to, "daily", 1), true},
		{"token after pending backup", start + previous + end + interrupted, decoded, false},
		{"different interrupted GUID", chain, strings.Replace(decoded, "0x4", "8", 1), false},
		{"ambiguous predecessor", chain, decoded + "fromguid = 2\n", false},
		{"ambiguous target name", chain, decoded + "toname: 'tank/data/child@other'\n", false},
		{"missing interrupted GUID", chain, strings.Replace(decoded, "toguid = 0x4\n", "", 1), false},
		{"different interrupted name", strings.Replace(chain, to, "manual", 1), decoded, false},
		{"different predecessor", start + previous + "tank/data/child@manual 7 150\n" + interrupted + end, decoded, false},
		{"renamed base", strings.Replace(chain, "mzb-test-old", "other", 1), decoded, false},
		{"replaced target", strings.Replace(chain, " 3 200", " 8 200", 1), decoded, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stubZstream(t, tc.token)
			source := &fakeRunner{output: map[string]string{
				"list -H -p -t snapshot -o name,guid,creation -s createtxg -d 1 tank/data/child": tc.listing,
				"list -H -p -t snapshot -o name,guid -r tank/data":                               "tank/data@mzb-test-new 6\ntank/data/child@mzb-test-new 3\n",
			}}
			dest := &fakeRunner{output: map[string]string{
				"get -H -o name,value -r receive_resume_token backup/data": "backup/data/child token\n",
			}}
			pending := target
			err := saveHourlyHistory(context.Background(), source, dest, cfg, &base, &pending)
			saved := slices.ContainsFunc(dest.calls, func(call string) bool {
				return strings.HasPrefix(call, "set "+hourlyHistoryProp+"=") && strings.HasSuffix(call, " backup/data/child@mzb-test-old")
			})
			if saved != tc.save || (tc.save && err != nil) {
				t.Fatalf("saved=%v, want %v, error=%v, calls %q", saved, tc.save, err, dest.calls)
			}
		})
	}
}

func TestPrepareResumePreservesUnrelatedExpiredHourly(t *testing.T) {
	// A manual incremental from A to B can straddle our pending backup.
	// Once both expire on the source, A's GUID and timestamp still match.
	const a = "@autosnap_2026-12-13_02:15:05_hourly"
	const b = "@autosnap_2026-12-13_04:15:05_hourly"
	stubZstream(t, "fromguid = 2\ntoguid = 4\ntoname = tank/data"+b+"\n")
	cfg := Config{Name: "test", Source: Source{Dataset: "tank/data"}, Dest: "backup/data", Recursive: true}
	base := snapshot{Name: "mzb-test-old", When: time.Unix(100, 0), GUID: 1, GUIDs: map[string]uint64{"": 1}}
	pending := snapshot{Name: "mzb-test-new", When: time.Unix(200, 0), GUID: 3, GUIDs: map[string]uint64{"": 3}}
	source := &fakeRunner{output: map[string]string{
		"holds -H -r tank/data@mzb-test-old":                                     "tank/data@mzb-test-old mzb-test\n",
		"list -H -p -t snapshot -o name,guid,userrefs -s createtxg -r tank/data": "tank/data@mzb-test-old 1 1\ntank/data@mzb-test-new 3 0\n",
		"get -H -p -o name,value guid tank/data@mzb-test-new":                    "tank/data@mzb-test-new 3\n",
	}, errors: map[string]error{
		"send -nP -t manual":            &commandError{ExitCode: 1, Stderr: "cannot resume send: 'tank/data" + b + "' used in the initial send no longer exists"},
		"list -H -o name tank/data" + a: &commandError{ExitCode: 1, Stderr: "dataset does not exist"},
	}}
	dest := &fakeRunner{output: map[string]string{
		"list -H -o name -r backup/data":                                                    "backup/data",
		"holds -H -r backup/data@mzb-test-old":                                              "backup/data@mzb-test-old mzb-test\n",
		"list -H -p -t snapshot,bookmark -o name,guid,userrefs -s createtxg -r backup/data": "backup/data@mzb-test-old 1 1\nbackup/data" + a + " 2 0\n",
		"list -H -p -t snapshot -o name,guid,creation -s createtxg -d 1 backup/data":        "backup/data@mzb-test-old 1 100\nbackup/data" + a + " 2 150\n",
		"get -H -o name,value -r receive_resume_token backup/data":                          "backup/data manual\n",
		"get -H -p -o value guid backup/data" + a:                                           "2",
	}}
	var protection recoveryHolds
	defer protection.release()
	resume := resumeState{Token: "manual", Dest: cfg.Dest}
	_, _, _, err := prepareResume(context.Background(), source, dest, cfg, []snapshot{base, pending}, &base, resume, &protection, logger{io.Discard})
	if err == nil || !strings.Contains(err.Error(), "saved source history") {
		t.Errorf("expected refusal for missing saved source history, got %v", err)
	}
	for _, call := range dest.calls {
		switch strings.Fields(call)[0] {
		case "list", "holds", "get":
		default:
			t.Errorf("unexpected destination mutation %q", call)
		}
	}
}
