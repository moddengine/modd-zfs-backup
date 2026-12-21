package main

import (
	"context"
	"fmt"
	"strconv"
	"strings"
)

// Names are relative to the replication root. Keep all source identities
// (even outside the send) so moving a snapshot cannot simulate expiration.
type recoveryTree struct {
	rows        map[string][]snapshot
	all, stream map[string]uint64
	blockers    map[string]error
}

type recoveryInventory struct {
	cfg                 Config
	tokenlessStartup    bool
	base, target        *snapshot
	source, destination recoveryTree
	datasets            map[string]bool
	resume              resumeState
	restart             *recursiveRestartError // non-nil for startup
	token               hourlyReceive
	history             string
	times               []snapshot
}

func collectRecovery(ctx context.Context, source, dest ZFSRunner, cfg Config, base, target *snapshot, resume resumeState, restart *recursiveRestartError) (recoveryInventory, error) {
	inv := recoveryInventory{cfg: cfg, base: base, target: target, resume: resume, restart: restart}
	tag := "mzb-" + cfg.Name
	if base != nil {
		if err := checkBaseHolds(ctx, source, cfg.Source.Dataset, tag, base); err != nil {
			return inv, err
		}
		if err := checkBaseHolds(ctx, dest, cfg.Dest, tag, base); err != nil {
			return inv, err
		}
	}
	var err error
	inv.source, err = readRecoveryTree(ctx, source, cfg.Source.Dataset, base, target, true)
	if err != nil {
		return inv, err
	}
	inv.destination, err = readRecoveryTree(ctx, dest, cfg.Dest, base, target, false)
	if err != nil {
		return inv, err
	}
	inv.datasets, err = recoveryDatasets(ctx, dest, cfg.Dest)
	if err != nil {
		return inv, err
	}
	for suffix := range inv.destination.rows {
		if !inv.datasets[suffix] {
			return inv, fmt.Errorf("missing recovery dataset %s%s", cfg.Dest, suffix)
		}
	}
	if resume.Token == "" {
		return inv, nil
	}
	suffix, ok := strings.CutPrefix(resume.Dest, cfg.Dest)
	if !ok || !inv.datasets[suffix] || target.GUIDs[suffix] == 0 {
		return inv, fmt.Errorf("unexpected receive on %s", resume.Dest)
	}
	if restart != nil && restart.livePath == "" && base != nil && base.GUIDs[suffix] != 0 {
		for path := range inv.destination.stream {
			if inv.source.stream[path] == 0 && earlierHourly(restart, cfg.Source.Dataset+path) {
				inv.times, err = hourlyListing(ctx, dest, resume.Dest)
				if err != nil {
					return inv, err
				}
				break
			}
		}
		saved, err := dest.Output(ctx, "get", "-H", "-s", "local", "-o", "value", hourlyHistoryProp, resume.Dest+"@"+base.Name)
		if err != nil {
			return inv, fmt.Errorf("read saved source history on %s: %w", resume.Dest, err)
		}
		inv.history = strings.TrimSpace(string(saved))
	}
	inv.token, err = receiveToken(ctx, resume)
	return inv, err
}

func recoveryDatasets(ctx context.Context, dest ZFSRunner, root string) (map[string]bool, error) {
	names, err := listDatasetNames(ctx, dest, root)
	if err != nil {
		return nil, err
	}
	datasets := make(map[string]bool)
	for _, name := range names {
		suffix, ok := strings.CutPrefix(name, root)
		if !ok || suffix != "" && !strings.HasPrefix(suffix, "/") || validateDataset(name) != nil || datasets[suffix] {
			return nil, fmt.Errorf("invalid recovery dataset %q", name)
		}
		datasets[suffix] = true
	}
	if !datasets[""] {
		return nil, fmt.Errorf("missing recovery dataset %s", root)
	}
	return datasets, nil
}

func readRecoveryTree(ctx context.Context, runner ZFSRunner, root string, base, target *snapshot, source bool) (recoveryTree, error) {
	types := "snapshot"
	if !source {
		types = "snapshot,bookmark"
	}
	out, err := runner.Output(ctx, "list", "-H", "-p", "-t", types, "-o", "name,guid,userrefs", "-s", "createtxg", "-r", root)
	if err != nil {
		return recoveryTree{}, err
	}
	return parseRecoveryTree(out, root, base, target, source)
}

func parseRecoveryTree(out []byte, root string, base, target *snapshot, source bool) (recoveryTree, error) {
	tree := recoveryTree{rows: map[string][]snapshot{}, all: map[string]uint64{}, stream: map[string]uint64{}, blockers: map[string]error{}}
	started, finished := map[string]bool{}, map[string]bool{}
	seen := map[string]map[uint64]bool{}
	for line := range strings.SplitSeq(strings.TrimSpace(string(out)), "\n") {
		if line == "" && base == nil {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) != 3 {
			return tree, fmt.Errorf("invalid recovery snapshot listing %q", line)
		}
		path, inTree := strings.CutPrefix(fields[0], root)
		suffix, name, bookmark := strings.Cut(path, "#")
		if !bookmark {
			suffix, name, _ = strings.Cut(path, "@")
		}
		if !inTree || suffix != "" && !strings.HasPrefix(suffix, "/") || validateDataset(root+suffix) != nil || !datasetPartRE.MatchString(name) {
			return tree, fmt.Errorf("invalid recovery path %q", fields[0])
		}
		var baseGUID uint64
		if base != nil {
			baseGUID = base.GUIDs[suffix]
		}
		if bookmark {
			if source {
				return tree, fmt.Errorf("unexpected bookmark %s", fields[0])
			}
			if started[suffix] || baseGUID == 0 {
				tree.blockers[suffix] = fmt.Errorf("refusing to discard bookmark %s", fields[0])
			}
			continue
		}
		guid, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil || guid == 0 || tree.all[path] != 0 || seen[suffix][guid] {
			return tree, fmt.Errorf("invalid or duplicate recovery snapshot %q", line)
		}
		if seen[suffix] == nil {
			seen[suffix] = map[uint64]bool{}
		}
		seen[suffix][guid] = true
		tree.all[path] = guid
		tree.rows[suffix] = append(tree.rows[suffix], snapshot{Name: name, GUID: guid})
		if target.GUIDs[suffix] == 0 {
			if source && name == target.Name {
				return tree, fmt.Errorf("unexpected source target %s", fields[0])
			}
			continue
		}
		if baseGUID != 0 && name == base.Name && guid == baseGUID {
			started[suffix] = true
			continue
		}
		if baseGUID != 0 && !started[suffix] || source && finished[suffix] {
			continue
		}
		if finished[suffix] {
			return tree, fmt.Errorf("unexpected snapshot after recovery target: %s", fields[0])
		}
		if !source && fields[2] != "0" {
			tree.blockers[suffix] = fmt.Errorf("refusing to discard held snapshot %s", fields[0])
		}
		tree.stream[path] = guid
		if name == target.Name && guid == target.GUIDs[suffix] {
			finished[suffix] = true
		}
	}
	for suffix, guid := range target.GUIDs {
		if guid == 0 || base != nil && base.GUIDs[suffix] != 0 && !started[suffix] || source && !finished[suffix] {
			return tree, fmt.Errorf("snapshot range changed on %s%s", root, suffix)
		}
	}
	return tree, nil
}

func checkBaseHolds(ctx context.Context, runner ZFSRunner, root, tag string, base *snapshot) error {
	holds, err := runner.Output(ctx, "holds", "-H", "-r", root+"@"+base.Name)
	if err != nil {
		return err
	}
	held := map[string]bool{}
	for _, line := range strings.Split(string(holds), "\n") {
		if f := strings.Fields(line); len(f) >= 2 && f[1] == tag {
			held[f[0]] = true
		}
	}
	for suffix := range base.GUIDs {
		path := root + suffix + "@" + base.Name
		if !held[path] {
			return fmt.Errorf("missing hold %s on %s", tag, path)
		}
	}
	return nil
}
