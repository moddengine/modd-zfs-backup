package main

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

func TestSnapshotOwnership(t *testing.T) {
	const list = "list -H -p -t snapshot -o name,guid,creation -s creation -r tank/data"
	for _, tc := range []struct {
		snapshot, owner string
	}{
		{"mzb-web-45o2x", "web"},
		{"mzb-web-45o2x-1", "web"},
		{"mzb-web-45o2x-10000", "web"},
		{"mzb-web-1787636071656565753", "web"},
		{"mzb-web-db-45o2x", "web-db"},
		{"mzb-web-db-45o2x-2", "web-db"},
		{"mzb-web-db-1787636071656565753", "web-db"},
		{"mzb-web-server-1787636071656565753", "web-server"},
		{"mzb-web-45o2x-1787636071656565753", ""}, // both timestamps plausible
		{"mzb-web-45o2x-0", ""},
		{"mzb-web-45o2x-01", ""},
		{"mzb-web-45o2x-bad-1", ""},
	} {
		t.Run(tc.snapshot, func(t *testing.T) {
			runner := &fakeRunner{output: map[string]string{
				list: fmt.Sprintf("tank/data@%s 1 1787636071\ntank/data/child@%s 2 1787636071\n", tc.snapshot, tc.snapshot),
			}}
			for _, name := range []string{"web", "web-db", "web-server", "web-45o2x"} {
				snaps, err := listSnapshots(context.Background(), runner, "tank/data", name)
				if err != nil {
					t.Fatal(err)
				}
				if name == tc.owner {
					if len(snaps) != 1 || snaps[0].GUIDs["/child"] != 2 {
						t.Errorf("missing snapshot for %s: %v", name, snaps)
					}
				} else if len(snaps) > 0 {
					t.Errorf("backup %s claimed %s", name, tc.snapshot)
				}
			}
		})
	}
}

func TestAllDigitTimestampOrCollision(t *testing.T) {
	const name = "web-45o2x-46010"
	// The last component could be the collision counter for web or
	// the current base36 timestamp for web-45o2x.
	for created, want := range map[int64]string{
		1787636071: "web",
		1791599616: "web-45o2x",
		1799599616: "",
	} {
		if got := snapshotOwner(name, created); got != want {
			t.Errorf("owner at %d = %q, want %q", created, got, want)
		}
	}
}

func TestRecursiveCleanupPreservesOverlappingBackup(t *testing.T) {
	ctx := context.Background()
	source := &fakeRunner{output: map[string]string{
		"list -H -p -t snapshot -o name,guid,creation -s creation -r tank/data": "tank/data@mzb-web-db-45o2x 1 1787636071\ntank/data@mzb-web-45o2x 2 1787636071\n",
	}}
	snaps, err := listSnapshots(ctx, source, "tank/data", "web")
	if err != nil {
		t.Fatal(err)
	}
	dest := &fakeRunner{}
	cleanup(ctx, dest, "", "backup/data", snaps, "mzb-web-45o2x-1", true, "cleanup-dest", logger{&strings.Builder{}})
	if got := strings.Join(dest.calls, "\n"); got != "destroy -r backup/data@mzb-web-45o2x" {
		t.Fatalf("unexpected cleanup: %s", got)
	}
}
