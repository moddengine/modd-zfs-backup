package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
)

type recoverySource struct {
	t           *testing.T
	guids       map[string]uint64
	pins        map[string]string
	afterHold   func() error
	holdBatches int
}

func (s *recoverySource) Run(ctx context.Context, args ...string) error {
	tag, paths := args[1], args[2:]
	if !strings.HasPrefix(tag, "mzb-recovery-") || !nameRE.MatchString(tag) {
		s.t.Fatalf("unsafe hold tag %q", tag)
	}
	switch args[0] {
	case "hold":
		s.holdBatches++
		for _, path := range paths {
			if s.guids[path] == 0 {
				return fmt.Errorf("pruned %s", path)
			}
			s.pins[path] = tag
			if s.afterHold != nil {
				if err := s.afterHold(); err != nil {
					return err
				}
			}
		}
	case "release":
		if _, bounded := ctx.Deadline(); !bounded || ctx.Err() != nil {
			s.t.Fatalf("invalid release context: %v", ctx)
		}
		for _, path := range paths {
			if s.pins[path] != tag {
				return errors.New("missing hold")
			}
		}
		for _, path := range paths {
			delete(s.pins, path)
		}
	default:
		s.t.Fatalf("unexpected command %v", args)
	}
	return nil
}

func (s *recoverySource) Output(ctx context.Context, args ...string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if args[0] == "holds" {
		path := args[2]
		holds := path + "\tmzb-production\t0\n"
		if tag := s.pins[path]; tag != "" {
			holds += path + "\t" + tag + "\t0\n"
		}
		return []byte(holds), nil
	}
	if !slices.Equal(args[:6], []string{"get", "-H", "-p", "-o", "name,value", "guid"}) {
		s.t.Fatalf("unexpected query %v", args)
	}
	var out strings.Builder
	for _, path := range args[6:] {
		if s.pins[path] == "" {
			s.t.Fatalf("verified %s before taking a hold", path)
		}
		if guid := s.guids[path]; guid != 0 {
			fmt.Fprintf(&out, "%s\t%d\n", path, guid)
		}
	}
	return []byte(out.String()), nil
}

func TestPinRecoverySnapshots(t *testing.T) {
	const root = "tank/data"
	const hourly = "/whm@autosnap_2026-12-13_04:00:07_hourly"
	snaps := map[string]uint64{hourly: 1, "@mzb-prod-next": 2, "/whm@mzb-prod-next": 3}
	for _, test := range []string{"success", "pruned", "recreated", "partial-hold", "canceled", "incomplete-list"} {
		t.Run(test, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			s := &recoverySource{t: t, guids: map[string]uint64{}, pins: map[string]string{}}
			for suffix, guid := range snaps {
				s.guids[root+suffix] = guid
			}
			switch test {
			case "pruned":
				delete(s.guids, root+hourly)
			case "recreated":
				s.guids[root+hourly]++
			case "partial-hold":
				s.afterHold = func() error { return errors.New("lost SSH response") }
			case "canceled":
				s.afterHold = func() error { cancel(); return ctx.Err() }
			case "incomplete-list":
				s.afterHold = func() error { delete(s.guids, root+hourly); return nil }
			}
			release, err := pinRecoverySnapshots(ctx, s, root, snaps, logger{io.Discard})
			if test == "success" {
				if err != nil {
					t.Fatal(err)
				}
				if len(s.pins) != len(snaps) || s.pins[root+hourly] == "" || s.holdBatches != 1 {
					t.Fatalf("source snapshots exposed to pruning: %v", s.pins)
				}
				cancel()
				release()
			} else if err == nil || release != nil {
				t.Fatalf("expected failed recovery, got %v", err)
			}
			if len(s.pins) != 0 {
				t.Fatalf("leaked holds: %v", s.pins)
			}
		})
	}
}

func TestPinRecoverySnapshotsLateBatchFailure(t *testing.T) {
	s := &recoverySource{t: t, guids: map[string]uint64{}, pins: map[string]string{}}
	snaps := map[string]uint64{}
	for i := 1; i <= recoveryHoldBatchSize+2; i++ {
		suffix := fmt.Sprintf("/vm/%d@hourly", i)
		snaps[suffix] = uint64(i)
		s.guids["tank"+suffix] = uint64(i)
	}
	s.afterHold = func() error {
		if s.holdBatches == 2 {
			return errors.New("hold failed")
		}
		return nil
	}
	_, err := pinRecoverySnapshots(t.Context(), s, "tank", snaps, logger{io.Discard})
	if err == nil || s.holdBatches != 2 || len(s.pins) != 0 {
		t.Fatalf("failed to unwind partial second batch: batches=%d pins=%v err=%v", s.holdBatches, s.pins, err)
	}
}

func TestPinRecoverySnapshotsRejectsUnsafePaths(t *testing.T) {
	s := &recoverySource{t: t}
	for _, suffix := range []string{"-other@hourly", "/child@bad;name", "/../other@hourly", "/child@test@name"} {
		_, err := pinRecoverySnapshots(t.Context(), s, "tank/data", map[string]uint64{suffix: 1}, logger{io.Discard})
		if err == nil || s.holdBatches != 0 {
			t.Errorf("unsafe suffix %q: batches=%d err=%v", suffix, s.holdBatches, err)
		}
	}
}

func checkRecoveryReleases(t *testing.T, calls []string) {
	t.Helper()
	var held []string
	for _, call := range calls {
		if paths, ok := strings.CutPrefix(call, "hold mzb-recovery-"); ok {
			held = append(held, paths)
		}
		if paths, ok := strings.CutPrefix(call, "release "); ok {
			if len(held) == 0 || paths != "mzb-recovery-"+held[0] {
				t.Fatalf("released an unrelated hold: %s", call)
			}
			held = held[1:]
		}
	}
	if len(held) > 0 {
		t.Fatal("temporary recovery holds leaked")
	}
}
