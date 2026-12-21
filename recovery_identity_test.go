package main

import (
	"context"
	"io"
	"strings"
	"testing"
)

func TestValidateExpiredIdentities(t *testing.T) {
	expired := map[string]uint64{"@early": 1, "/child@early": 2, "/child@later": 3}
	for _, tc := range []struct {
		path    string
		guid    uint64
		wantErr bool
	}{
		{"@renamed", 1, true},
		{"/child@renamed", 2, true},
		{"/child@later", 3, true},
		{"/child@other", 4, false},
		{"/child@renamed", 1, false},
		{"/child/nested@renamed", 2, false},
	} {
		sent := map[string]uint64{tc.path: tc.guid}
		if err := validateExpiredIdentities(sent, expired); (err != nil) != tc.wantErr {
			t.Errorf("sent=%v: err=%v, wantErr=%t", sent, err, tc.wantErr)
		}
	}
}

func TestPrepareResumeRejectsRenamedHourly(t *testing.T) {

	cfg := Config{Name: "test", Source: Source{Dataset: "tank/data"}, Dest: "backup/data", Recursive: true}
	base := snapshot{Name: "mzb-test-old", GUID: 1, GUIDs: map[string]uint64{"": 1, "/child": 2}}
	target := snapshot{Name: "mzb-test-new", GUID: 4, GUIDs: map[string]uint64{"": 4, "/child": 5}}
	resume := resumeState{Token: "token", Dest: "backup/data/child"}
	const hourly = "/child@autosnap_2026-12-13_03:15:05_hourly"
	const missing = "tank/data/child@autosnap_2026-12-13_04:00:05_hourly"
	stubZstream(t, "fromguid = 3\ntoguid = 6\ntoname = "+missing+"\n")
	id, err := newTransferIdentity(cfg, &base, &target, resume, hourlyReceive{missing, 3, 6})
	if err != nil {
		t.Fatal(err)
	}
	rows := "tank/data/child@mzb-test-old 2 100\ntank/data" + hourly + " 3 150\n"
	history, err := testHourlyHistory(rows, "tank/data/child", id)
	if err != nil {
		t.Fatal(err)
	}
	source := &fakeRunner{
		errors: map[string]error{
			"send -nP -t token": &commandError{Stderr: "cannot resume send: '" + missing + "' used in the initial send no longer exists"},
		},
		output: map[string]string{
			"holds -H -r tank/data@mzb-test-old":                                     "tank/data@mzb-test-old mzb-test\ntank/data/child@mzb-test-old mzb-test\n",
			"list -H -p -t snapshot -o name,guid,userrefs -s createtxg -r tank/data": "tank/data@mzb-test-old 1 1\ntank/data/child@mzb-test-old 2 1\ntank/data/child@keep 3 0\ntank/data@mzb-test-new 4 0\ntank/data/child@mzb-test-new 5 0\n",
		},
	}
	dest := &fakeRunner{output: map[string]string{
		"list -H -o name -r backup/data": "backup/data\nbackup/data/child",
		"list -H -p -t snapshot -o name,guid,creation -s createtxg -d 1 backup/data/child":  strings.ReplaceAll(rows, "tank/", "backup/"),
		"get -H -s local -o value " + hourlyHistoryProp + " backup/data/child@mzb-test-old": history,
		"holds -H -r backup/data@mzb-test-old":                                              "backup/data@mzb-test-old mzb-test\nbackup/data/child@mzb-test-old mzb-test\n",
		"list -H -p -t snapshot,bookmark -o name,guid,userrefs -s createtxg -r backup/data": "backup/data@mzb-test-old 1 1\nbackup/data/child@mzb-test-old 2 1\nbackup/data" + hourly + " 3 0\nbackup/data@mzb-test-new 4 0\n",
	}}
	var protection recoveryHolds
	defer protection.release()
	_, _, _, err = prepareResume(context.Background(), source, dest, cfg, []snapshot{base, target}, &base, resume, &protection, logger{io.Discard})
	if err == nil || !strings.Contains(err.Error(), hourly) || !strings.Contains(err.Error(), "/child@keep") {
		t.Fatalf("expected error identifying both names of the renamed hourly, got %v", err)
	}
	for _, call := range dest.calls {
		if strings.HasPrefix(call, "receive ") || strings.HasPrefix(call, "destroy ") || strings.HasPrefix(call, "rollback ") {
			t.Errorf("unexpected destination change: %s", call)
		}
	}
}
