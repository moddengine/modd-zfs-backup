package main

import (
	"context"
	"errors"
	"io"
	"slices"
	"strings"
	"testing"
)

func TestRollbackRecoverySnapshots(t *testing.T) {
	const (
		list      = "list -H -p -t snapshot,bookmark -o name,guid,userrefs -s createtxg -r backup/data"
		inventory = "backup/data@base 1 1\nbackup/data@between 2 0\n"
		check     = "get -H -p -o value guid backup/data@between"
		checkBase = "get -H -p -o value guid backup/data@base"
		destroy   = "destroy backup/data@between"
		rollback  = "rollback backup/data@base"
	)
	base := &snapshot{Name: "base", GUIDs: map[string]uint64{"": 1}}
	received := map[string]uint64{"@between": 2}
	for _, tc := range []struct {
		name        string
		listing     string
		guid        string
		rollbackErr error
		want        []string
	}{
		{"unchanged", inventory, "2", nil, []string{list, check, destroy, checkBase, rollback}},
		{"new snapshot", inventory + "backup/data@keep 3 0\n", "2", nil, []string{list}},
		{"new bookmark", inventory + "backup/data#keep 3 -\n", "2", nil, []string{list}},
		{"new hold", strings.Replace(inventory, "2 0", "2 1", 1), "2", nil, []string{list}},
		{"base replaced", strings.Replace(inventory, "1 1", "3 1", 1), "2", nil, []string{list}},
		{"snapshot replaced after listing", inventory, "3", nil, []string{list, check}},
		{"late snapshot blocks rollback", inventory, "2", errors.New("newer snapshots exist"), []string{list, check, destroy, checkBase, rollback}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dest := &fakeRunner{
				output: map[string]string{list: tc.listing, check: tc.guid, checkBase: "1"},
				errors: map[string]error{rollback: tc.rollbackErr},
			}
			err := rollbackRecoverySnapshots(context.Background(), dest, "backup/data", base, received, logger{io.Discard})
			if (err == nil) != (tc.name == "unchanged") || !slices.Equal(dest.calls, tc.want) {
				t.Fatalf("error=%v calls=%q, want %q", err, dest.calls, tc.want)
			}
		})
	}
}

func TestRollbackRejectsDestroyExpressions(t *testing.T) {
	base := &snapshot{Name: "base", GUIDs: map[string]uint64{"": 1}}
	for _, name := range []string{"before%after", "%", "before,after", "*"} {
		dest := &fakeRunner{}
		err := rollbackRecoverySnapshots(context.Background(), dest, "backup/data", base, map[string]uint64{"@" + name: 2}, logger{io.Discard})
		if err == nil || len(dest.calls) != 0 {
			t.Fatalf("unsafe snapshot %q: error=%v calls=%q", name, err, dest.calls)
		}
	}
}
