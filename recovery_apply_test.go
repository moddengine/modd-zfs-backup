package main

import (
	"io"
	"maps"
	"slices"
	"strings"
	"testing"
)

const (
	recoverySourceList  = "list -H -p -t snapshot -o name,guid,userrefs -s createtxg -r tank/data"
	recoveryDestList    = "list -H -p -t snapshot,bookmark -o name,guid,userrefs -s createtxg -r backup/data"
	recoveryTokenList   = "get -H -o name,value -r receive_resume_token backup/data"
	recoveryDatasetList = "list -H -o name -r backup/data"
)

func recoveryChanges(calls []string) []string {
	var changes []string
	for _, call := range calls {
		switch strings.Fields(call)[0] {
		case "receive", "destroy", "rollback":
			changes = append(changes, call)
		}
	}
	return changes
}

func TestRecoverySecondDisconnect(t *testing.T) {
	cfg := Config{Name: "test", Recursive: true, Source: Source{Dataset: "tank/data"}, Dest: "backup/data"}
	base := snapshot{Name: "base", GUID: 1, GUIDs: map[string]uint64{"": 1, "/child": 2}}
	target := snapshot{Name: "end", GUID: 4, GUIDs: map[string]uint64{"": 4, "/child": 5}}
	const src = "tank/data@base 1 1\ntank/data/child@base 2 1\ntank/data/child@middle 3 0\ntank/data@end 4 0\ntank/data/child@end 5 0\n"
	const dst = "backup/data@base 1 1\nbackup/data/child@base 2 1\nbackup/data@end 4 0\n"
	for _, tc := range []struct {
		name   string
		change func(*fakeRunner, *fakeRunner)
		reject bool
	}{
		{"same stream", func(*fakeRunner, *fakeRunner) {}, false},
		{"missing intermediate", func(s, d *fakeRunner) {
			s.output[recoverySourceList] = strings.Replace(src, "tank/data/child@middle 3 0\n", "", 1)
		}, true},
		{"changed intermediate", func(s, d *fakeRunner) { s.output[recoverySourceList] = strings.Replace(src, "middle 3", "middle 9", 1) }, true},
		{"lost completed root", func(s, d *fakeRunner) {
			d.output[recoveryDestList] = strings.Replace(d.output[recoveryDestList], "backup/data@end 4 0\n", "", 1)
		}, true},
		{"token changed", func(s, d *fakeRunner) {
			d.outputValues = map[string][]string{recoveryTokenList: {"backup/data/child token", "backup/data/child other"}}
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stubZstream(t, "toname = tank/data/child@end\nfromguid = 3\ntoguid = 5\n")
			s := &fakeRunner{output: map[string]string{
				"holds -H -r tank/data@base": "tank/data@base mzb-test\ntank/data/child@base mzb-test\n",
				recoverySourceList:           src,
				"get -H -p -o name,value guid tank/data/child@end tank/data/child@middle tank/data@end": "tank/data@end 4\ntank/data/child@middle 3\ntank/data/child@end 5\n",
			}}
			d := &fakeRunner{output: map[string]string{
				"holds -H -r backup/data@base": "backup/data@base mzb-test\nbackup/data/child@base mzb-test\n",
				recoveryDatasetList:            "backup/data\nbackup/data/child\n", recoveryDestList: dst,
				recoveryTokenList: "backup/data -\nbackup/data/child -\n",
				"get -H -p -o value guid backup/data/child@middle": "3",
				"get -H -p -o value guid backup/data/child@base":   "2",
			}}
			var protection recoveryHolds
			defer func() { protection.release(); checkRecoveryReleases(t, s.calls) }()
			reset := func() error {
				return resetRecursiveReceive(t.Context(), s, d, cfg, &base, target, &protection, logger{io.Discard})
			}
			if err := reset(); err != nil {
				t.Fatal(err)
			}
			want := map[string]uint64{"@end": 4, "/child@middle": 3, "/child@end": 5}
			if !maps.Equal(protection.snapshots, want) || len(recoveryChanges(d.calls)) != 0 {
				t.Fatal("wrong initial recovery")
			}
			d.output[recoveryDestList] += "backup/data/child@middle 3 0\n"
			d.output[recoveryTokenList] = "backup/data/child token"
			tc.change(s, d)
			if err := reset(); (err != nil) != tc.reject {
				t.Errorf("unexpected retry result %v", err)
			}
			if !maps.Equal(protection.snapshots, want) {
				t.Error("lost original verification requirements")
			}
			var commands []string
			if !tc.reject {
				commands = []string{"receive -A backup/data/child", "destroy backup/data/child@middle", "rollback backup/data/child@base"}
			}
			if got := recoveryChanges(d.calls); !slices.Equal(got, commands) {
				t.Errorf("commands %q, want %q", got, commands)
			}
		})
	}
}

func TestResetRecursiveFullReceive(t *testing.T) {
	cfg := Config{Name: "test", Recursive: true, Source: Source{Dataset: "tank/data"}, Dest: "backup/data"}
	target := snapshot{Name: "end", GUID: 2, GUIDs: map[string]uint64{"": 2}}
	for _, tc := range []struct {
		name, token, listing, child string
		reject                      bool
	}{
		{"no token", "-", "", "", false},
		{"empty unfinished root", "token", "", "", false},
		{"with snapshots", "token", "backup/data@keep 3 0", "", true},
		{"with descendants", "token", "", "backup/data/local", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stubZstream(t, "toname = tank/data@end\ntoguid = 2\n")
			s := &fakeRunner{output: map[string]string{
				recoverySourceList:                           "tank/data@end 2 0",
				"get -H -p -o name,value guid tank/data@end": "tank/data@end 2\n",
			}}
			d := &fakeRunner{output: map[string]string{
				recoveryTokenList:   "backup/data " + tc.token,
				recoveryDatasetList: "backup/data\n" + tc.child, recoveryDestList: tc.listing,
			}}
			var protection recoveryHolds
			defer func() { protection.release(); checkRecoveryReleases(t, s.calls) }()
			err := resetRecursiveReceive(t.Context(), s, d, cfg, nil, target, &protection, logger{io.Discard})
			if (err != nil) != tc.reject {
				t.Errorf("unexpected retry result %v", err)
			}
			var want []string
			if !tc.reject && tc.token != "-" {
				want = []string{"receive -A backup/data"}
			}
			if got := recoveryChanges(d.calls); !slices.Equal(got, want) {
				t.Errorf("commands %q, want %q", got, want)
			}
		})
	}
}
