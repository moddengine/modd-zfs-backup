package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
)

const hourlyLayout = "autosnap_2006-01-02_15:04:05_hourly"

// Only a missing hourly target permits discarding older hourlies. The name
// supplies the ordering in the source's local time, not an absolute timestamp.
func earlierHourly(restart *recursiveRestartError, sourcePath string) bool {
	if restart == nil || restart.livePath != "" {
		return false
	}
	dataset, name, ok := strings.Cut(sourcePath, "@")
	toDataset, toName, found := strings.Cut(restart.targetName, "@")
	if !ok || !found || dataset != toDataset || len(name) != len(hourlyLayout) || len(toName) != len(hourlyLayout) {
		return false
	}
	before, err := time.Parse(hourlyLayout, name)
	after, toErr := time.Parse(hourlyLayout, toName)
	return err == nil && toErr == nil && before.Before(after)
}

const hourlyHistoryProp = "com.modd:hourly-history"

func receiveToken(ctx context.Context, resume resumeState) (hourlyReceive, error) {
	token, err := commandOutput(ctx, "zstream", "token", resume.Token)
	if err != nil {
		return hourlyReceive{}, fmt.Errorf("cannot decode receive token on %s", resume.Dest)
	}
	// Full streams omit fromguid. A duplicate or malformed field must
	// never be interpreted as its absence.
	seen := map[string]bool{}
	for line := range strings.SplitSeq(string(token), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		key := strings.TrimSuffix(fields[0], ":")
		switch key {
		case "fromguid", "toguid", "toname":
			if seen[key] || !(len(fields) == 3 && fields[1] == "=" || len(fields) == 2 && fields[1] != "=") {
				return hourlyReceive{}, fmt.Errorf("ambiguous receive token field %s on %s", key, resume.Dest)
			}
			seen[key] = true
		}
	}
	var from uint64
	var fromErr error
	if field := tokenField(token, "fromguid"); seen["fromguid"] {
		from, fromErr = strconv.ParseUint(field, 0, 64)
	}
	to, toErr := strconv.ParseUint(tokenField(token, "toguid"), 0, 64)
	name := tokenField(token, "toname")
	if fromErr != nil || toErr != nil || to == 0 || name == "" {
		return hourlyReceive{}, fmt.Errorf("cannot verify receive token on %s", resume.Dest)
	}
	return hourlyReceive{toName: name, fromGUID: from, toGUID: to}, nil
}

// An incremental token identifies only the immediate predecessor. Record the
// source chain while it is still available, bound to this receive and backup.
// The local property disappears when the held base is cleaned up.
func saveHourlyHistory(ctx context.Context, source, dest ZFSRunner, cfg Config, base, target *snapshot) error {
	// On large trees the recursive token lookup alone can take minutes.
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	resume, err := destinationResume(ctx, dest, cfg.Dest, true)
	if err != nil || resume.Token == "" {
		return err
	}
	suffix, ok := strings.CutPrefix(resume.Dest, cfg.Dest)
	if !ok || base.GUIDs[suffix] == 0 {
		return nil
	}
	token, err := receiveToken(ctx, resume)
	if err != nil {
		return err
	}
	dataset := cfg.Source.Dataset + suffix
	name, ok := strings.CutPrefix(token.toName, dataset+"@")
	if !ok || !datasetPartRE.MatchString(name) || cfg.SkipIntermediate || !cfg.Recursive {
		return nil
	}
	if err := ensureTargetGUIDs(ctx, source, cfg.Source.Dataset, target); err != nil {
		return err
	}
	listing, err := hourlyListing(ctx, source, dataset)
	if err != nil {
		return err
	}
	if !token.inTransfer(listing, dataset, suffix, base, target) {
		return fmt.Errorf("cannot verify interrupted snapshot %s within the incremental send", token.toName)
	}
	id, err := newTransferIdentity(cfg, base, target, resume, token)
	if err != nil {
		return err
	}
	history, err := hourlyHistory(listing, id)
	if err != nil {
		return err
	}
	return dest.Run(ctx, "set", hourlyHistoryProp+"="+history, resume.Dest+"@"+base.Name)
}

// Use the same identity on the sender and receiver. The digest includes
// both recursive endpoints, even for a token on a child. No token is logged.
type transferBoundary struct {
	Name          string
	Root, Dataset uint64
}
type transferIdentity struct {
	Backup, Host, Source, Destination, Suffix string
	Remote, Recursive, Raw, SkipIntermediate  bool
	Base, Target                              transferBoundary
	Token, ToName                             string
	FromGUID, ToGUID                          uint64
}

func newTransferIdentity(cfg Config, base, target *snapshot, resume resumeState, token hourlyReceive) (transferIdentity, error) {
	suffix, ok := strings.CutPrefix(resume.Dest, cfg.Dest)
	if !ok || suffix != "" && !strings.HasPrefix(suffix, "/") || resume.Token == "" ||
		base.GUID == 0 || base.GUIDs[""] != base.GUID || base.GUIDs[suffix] == 0 ||
		target.GUID == 0 || target.GUIDs[""] != target.GUID || target.GUIDs[suffix] == 0 ||
		token.fromGUID == 0 || token.toGUID == 0 || !strings.HasPrefix(token.toName, cfg.Source.Dataset+suffix+"@") {
		return transferIdentity{}, fmt.Errorf("incomplete transfer identity on %s", resume.Dest)
	}
	return transferIdentity{
		Backup: cfg.Name, Host: cfg.Source.SSHHost, Source: cfg.Source.Dataset, Destination: cfg.Dest, Suffix: suffix,
		Remote: cfg.Source.Remote, Recursive: cfg.Recursive, Raw: cfg.raw, SkipIntermediate: cfg.SkipIntermediate,
		Base:   transferBoundary{base.Name, base.GUID, base.GUIDs[suffix]},
		Target: transferBoundary{target.Name, target.GUID, target.GUIDs[suffix]},
		Token:  resume.Token, ToName: token.toName, FromGUID: token.fromGUID, ToGUID: token.toGUID,
	}, nil
}

const historyVersion = "v2:"

// Ordered JSON records have explicit field boundaries. Creation timestamps
// and transaction numbers can differ across replicas and are not hashed.
func hourlyHistory(listing []snapshot, id transferIdentity) (string, error) {
	hash := sha256.New()
	hash.Write([]byte(historyVersion))
	enc := json.NewEncoder(hash)
	if err := enc.Encode(id); err != nil {
		return "", err
	}
	started := false
	for _, snap := range listing {
		if !started {
			if snap.GUID != id.Base.Dataset || snap.Name != id.Base.Name {
				continue
			}
			started = true
		}
		if err := enc.Encode(struct {
			Name string
			GUID uint64
		}{snap.Name, snap.GUID}); err != nil {
			return "", err
		}
		if snap.GUID == id.FromGUID {
			return fmt.Sprintf("%s%x", historyVersion, hash.Sum(nil)), nil
		}
	}
	return "", fmt.Errorf("missing hourly history boundary on %s%s", id.Destination, id.Suffix)
}

// zstream prints either "key = value" or "key: 'value'" depending on
// the OpenZFS version. The GUID may be decimal or prefixed with 0x.
func tokenField(token []byte, key string) string {
	value := sendField(token, key)
	if value == "" {
		value = sendField(token, key+":")
	}
	if len(value) >= 2 && value[0] == '\'' && value[len(value)-1] == '\'' {
		return value[1 : len(value)-1]
	}
	return value
}

// A missing source endpoint cannot establish stream membership, even when
// nothing needs removing. Only the failed send can attest to this token.
func authorizeExpiredAbort(inv recoveryInventory, suffix string) error {
	cfg, token := inv.cfg, inv.token
	id, err := newTransferIdentity(cfg, inv.base, inv.target, inv.resume, token)
	if err != nil {
		return err
	}
	dataset := inv.resume.Dest
	_, name, _ := strings.Cut(token.toName, "@")
	if cfg.SkipIntermediate {
		return fmt.Errorf("cannot prove expired receive on %s without saved source history", dataset)
	}
	for _, row := range inv.source.rows[suffix] {
		if row.GUID == token.toGUID || row.Name == name {
			return fmt.Errorf("expired receive endpoint still exists on %s%s", cfg.Source.Dataset, suffix)
		}
	}
	rows := inv.destination.rows[suffix]
	if len(rows) == 0 || rows[len(rows)-1].GUID != token.fromGUID {
		return fmt.Errorf("interrupted receive predecessor changed on %s", dataset)
	}
	// With no permanent removals a pruned destination intermediate can
	// be re-established by matching the entire surviving source chain.
	source, srcErr := hourlyHistory(inv.source.rows[suffix], id)
	dest, dstErr := hourlyHistory(rows, id)
	if (srcErr != nil || source != inv.history) && (dstErr != nil || dest != inv.history) {
		return fmt.Errorf("cannot verify receive against saved source history on %s", dataset)
	}
	return nil
}

func verifyExpiredHourlies(inv recoveryInventory, expired map[string]uint64) error {
	if err := validateExpiredIdentities(inv.source.all, expired); err != nil {
		return err
	}
	id, err := newTransferIdentity(inv.cfg, inv.base, inv.target, inv.resume, inv.token)
	if err != nil {
		return err
	}
	rows := inv.destination.rows[id.Suffix]
	if len(rows) != len(inv.times) {
		return fmt.Errorf("hourly snapshot inventory changed on %s", inv.resume.Dest)
	}
	for i, row := range rows {
		if row.GUID != inv.times[i].GUID || row.Name != inv.times[i].Name {
			return fmt.Errorf("hourly snapshot inventory changed on %s", inv.resume.Dest)
		}
	}
	history, err := hourlyHistory(inv.times, id)
	if err != nil || history != inv.history {
		return fmt.Errorf("cannot verify earlier hourly snapshots against saved source history on %s", inv.resume.Dest)
	}
	checked := 0
	for _, row := range inv.times {
		path := id.Suffix + "@" + row.Name
		if guid, ok := expired[path]; ok {
			if inv.source.all[path] != 0 || row.GUID != guid || row.When.Before(inv.base.When) || row.When.After(inv.target.When) {
				return fmt.Errorf("cannot verify expired hourly snapshot %s%s", id.Destination, path)
			}
			checked++
		}
	}
	if checked != len(expired) {
		return fmt.Errorf("missing expired hourly on %s", inv.resume.Dest)
	}
	return nil
}
