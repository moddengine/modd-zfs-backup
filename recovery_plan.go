package main

import (
	"fmt"
	"maps"
	"slices"
	"strings"
)

// All paths are relative to the replication root, e.g. "@snap" or "/child@snap".
type recoveryPlan struct {
	preserve map[string]bool
	exclude  []string
	abort    resumeState
	bases    map[string]uint64
	expected map[string]uint64
	rollback map[string]uint64 // destination snapshots to remove
	resend   map[string]uint64 // intermediates to pin alongside the targets
	expired  map[string]uint64 // rollback candidates requiring hourly token proof
}

func selectRecoveryRollbacks(cfg Config, target *snapshot, sent, received map[string]uint64, blockers map[string]error, restart *recursiveRestartError) (recoveryPlan, error) {
	complete, missing, err := completedRecoveryDatasets(cfg, target, sent, received)
	if err != nil {
		return recoveryPlan{}, err
	}
	// A non-forced receive can skip completed streams by GUID. Leave their
	// holds, bookmarks and intermediates intact, even if pruned on the source.
	for suffix, blocker := range blockers {
		if target.GUIDs[suffix] != 0 && !complete[suffix] {
			return recoveryPlan{}, blocker
		}
	}
	plan := recoveryPlan{
		preserve: complete,
		rollback: make(map[string]uint64),
		resend:   missing,
		expired:  make(map[string]uint64),
	}
	for path, guid := range received {
		suffix, name, _ := strings.Cut(path, "@")
		if complete[suffix] {
			continue
		}
		plan.rollback[path] = guid
		if !cfg.SkipIntermediate && sent[path] == 0 && earlierHourly(restart, cfg.Source.Dataset+path) {
			plan.expired[path] = guid
			continue
		}
		if sent[path] != guid || strings.Contains(name, "%") || (cfg.SkipIntermediate && name != target.Name) {
			return recoveryPlan{}, fmt.Errorf("refusing to discard unexpected snapshot %s%s", cfg.Dest, path)
		}
		if name != target.Name {
			plan.resend[path] = guid
		}
	}
	return plan, nil
}

// No executable plan escapes on error. In particular a completed target
// disqualifies its token even if another missing snapshot requires replay.
func planRecovery(inv recoveryInventory) (recoveryPlan, error) {
	cfg, base, target := inv.cfg, inv.base, inv.target
	if base == nil || target == nil || base.GUID == 0 || target.GUID == 0 || base.GUID == target.GUID || base.GUIDs[""] != base.GUID || target.GUIDs[""] != target.GUID {
		return recoveryPlan{}, fmt.Errorf("incomplete recovery boundaries on %s", cfg.Dest)
	}
	if inv.tokenlessStartup && inv.resume.Token != "" {
		return recoveryPlan{}, fmt.Errorf("unexpected receive on %s", inv.resume.Dest)
	}
	if inv.resume.Token != "" {
		if err := authorizeAbort(inv); err != nil {
			return recoveryPlan{}, err
		}
	} else if inv.restart != nil {
		return recoveryPlan{}, fmt.Errorf("missing startup token on %s", cfg.Dest)
	}
	plan, err := selectRecoveryRollbacks(cfg, target, inv.source.stream, inv.destination.stream, inv.destination.blockers, inv.restart)
	if err != nil {
		return recoveryPlan{}, err
	}
	plan.abort = inv.resume
	for suffix := range inv.datasets {
		if target.GUIDs[suffix] == 0 {
			plan.preserve[suffix] = true
		} else if base.GUIDs[suffix] == 0 && !plan.preserve[suffix] && inv.resume.Dest != cfg.Dest+suffix {
			return recoveryPlan{}, fmt.Errorf("cannot safely replay new dataset %s%s without a shared base", cfg.Dest, suffix)
		}
	}
	// A recursive full substream cannot skip a previously created dataset.
	// Exclude only the highest complete subtree: -X skips its descendants too.
	for _, suffix := range slices.Sorted(maps.Keys(target.GUIDs)) {
		if base.GUIDs[suffix] != 0 || !plan.preserve[suffix] {
			continue
		}
		if slices.ContainsFunc(plan.exclude, func(parent string) bool { return strings.HasPrefix(cfg.Source.Dataset+suffix, parent+"/") }) {
			continue
		}
		for child := range target.GUIDs {
			if strings.HasPrefix(child, suffix+"/") && !plan.preserve[child] {
				return recoveryPlan{}, fmt.Errorf("cannot exclude %s%s: unfinished descendant %s%s", cfg.Dest, suffix, cfg.Dest, child)
			}
		}
		plan.exclude = append(plan.exclude, cfg.Source.Dataset+suffix)
	}
	// A pending snapshot without a saved receive carries no authority to
	// discard progress. Let the non-forced send skip matching snapshots.
	if inv.tokenlessStartup {
		plan.rollback = nil
	}
	plan.bases = map[string]uint64{}
	for path := range plan.rollback {
		suffix, name, _ := strings.Cut(path, "@")
		if !safeRecoveryRemoval(name, base.GUIDs[suffix]) {
			return recoveryPlan{}, fmt.Errorf("invalid recovery snapshot %s%s", cfg.Dest, path)
		}
		plan.bases[suffix] = base.GUIDs[suffix]
	}
	if len(plan.expired) > 0 {
		if err := verifyExpiredHourlies(inv, plan.expired); err != nil {
			return recoveryPlan{}, err
		}
	}
	plan.expected = maps.Clone(plan.resend)
	for path, guid := range inv.source.stream {
		suffix, name, _ := strings.Cut(path, "@")
		if name == target.Name || plan.preserve[suffix] && !cfg.SkipIntermediate {
			plan.expected[path] = guid
		}
	}
	return plan, nil
}

func safeRecoveryRemoval(name string, baseGUID uint64) bool {
	return baseGUID != 0 && datasetPartRE.MatchString(name) && !strings.Contains(name, "%")
}

func authorizeAbort(inv recoveryInventory) error {
	cfg, resume, token := inv.cfg, inv.resume, inv.token
	suffix, ok := strings.CutPrefix(resume.Dest, cfg.Dest)
	dataset := cfg.Source.Dataset + suffix
	name, valid := strings.CutPrefix(token.toName, dataset+"@")
	if !ok || !valid || !datasetPartRE.MatchString(name) || !inv.datasets[suffix] || inv.target.GUIDs[suffix] == 0 || token.toGUID == 0 {
		return fmt.Errorf("invalid receive identity on %s", resume.Dest)
	}
	if inv.destination.all[suffix+"@"+inv.target.Name] != 0 || inv.destination.stream[suffix+"@"+inv.target.Name] != 0 {
		return fmt.Errorf("receive on %s already has the pending target %s", resume.Dest, inv.target.Name)
	}
	if inv.restart != nil {
		if token.toName != inv.restart.targetName {
			return fmt.Errorf("receive target changed on %s", resume.Dest)
		}
		if inv.restart.livePath == "" {
			return authorizeExpiredAbort(inv, suffix)
		}
	}
	path := suffix + "@" + name
	if err := validateRecoveryTarget(path, inv.source.stream, inv.target, cfg.SkipIntermediate); err != nil {
		return err
	}
	if inv.source.stream[path] != token.toGUID {
		return fmt.Errorf("receive target GUID mismatch on %s", resume.Dest)
	}

	// For -I the token must identify the exact consecutive pair in the
	// stream. For -i the only predecessor is the held base.
	var from uint64
	if inv.base != nil {
		from = inv.base.GUIDs[suffix]
	}
	if !cfg.SkipIntermediate {
		for _, row := range inv.source.rows[suffix] {
			if row.GUID == token.toGUID {
				break
			}
			if inv.source.stream[suffix+"@"+row.Name] != 0 {
				from = row.GUID
			}
		}
	}
	if token.fromGUID != from {
		return fmt.Errorf("receive predecessor is outside the incremental retry stream on %s", resume.Dest)
	}
	rows := inv.destination.rows[suffix]
	if inv.base == nil || inv.base.GUIDs[suffix] == 0 {
		// Aborting a full substream can destroy its dataset. Only the
		// initial, unfinished stream can be empty and have no predecessor.
		if from != 0 || len(rows) != 0 || inv.destination.blockers[suffix] != nil {
			return fmt.Errorf("cannot safely abort new dataset %s without a shared base", resume.Dest)
		}
		for child := range inv.datasets {
			if strings.HasPrefix(child, suffix+"/") {
				return fmt.Errorf("cannot abort %s with descendant %s%s", resume.Dest, cfg.Dest, child)
			}
		}
	} else if len(rows) == 0 || rows[len(rows)-1].GUID != from {
		return fmt.Errorf("receive predecessor mismatch on %s", resume.Dest)
	}
	return nil
}
