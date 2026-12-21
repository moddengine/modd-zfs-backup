package main

import (
	"fmt"
	"strings"
)

// Collect missing intermediates for the retry even when the destination
// hasn't reached the target. A matching target with gaps also needs replay.
func completedRecoveryDatasets(cfg Config, target *snapshot, sent, received map[string]uint64) (complete map[string]bool, missing map[string]uint64, err error) {
	complete = make(map[string]bool)
	missing = make(map[string]uint64)
	for suffix, guid := range target.GUIDs {
		path := suffix + "@" + target.Name
		if guid != 0 && sent[path] == guid && received[path] == guid {
			complete[suffix] = true
		}
	}
	if cfg.SkipIntermediate {
		return complete, missing, nil
	}

	// Check every intermediate before removing any dataset from complete.
	// A missing snapshot must never mask a different snapshot's GUID mismatch.
	for path, guid := range sent {
		suffix, name, _ := strings.Cut(path, "@")
		if name == target.Name {
			continue
		}
		if got, ok := received[path]; !ok {
			missing[path] = guid
		} else if complete[suffix] && got != guid {
			return nil, nil, fmt.Errorf("mismatched intermediate on completed dataset: %s%s", cfg.Dest, path)
		}
	}
	for path := range missing {
		suffix, _, _ := strings.Cut(path, "@")
		delete(complete, suffix)
	}
	return complete, missing, nil
}
