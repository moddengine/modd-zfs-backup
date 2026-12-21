package main

import (
	"maps"
	"strings"
	"testing"
)

func TestCompletedRecoveryDatasets(t *testing.T) {
	target := &snapshot{Name: "end", GUIDs: map[string]uint64{"": 3, "/done": 5, "/partial": 7}}
	sent := map[string]uint64{
		"@a": 1, "@b": 2, "@end": 3,
		"/done@a": 4, "/done@end": 5,
		"/partial@a": 6, "/partial@end": 7,
	}
	received := map[string]uint64{"@end": 3, "/done@a": 4, "/done@end": 5, "/done@pruned-on-source": 8}
	cfg := Config{Dest: "backup/data"}
	complete, missing, err := completedRecoveryDatasets(cfg, target, sent, received)
	if err != nil || !maps.Equal(complete, map[string]bool{"/done": true}) || !maps.Equal(missing, map[string]uint64{"@a": 1, "@b": 2, "/partial@a": 6}) {
		t.Fatalf("complete=%v missing=%v err=%v", complete, missing, err)
	}

	received["@b"] = 9
	if _, _, err := completedRecoveryDatasets(cfg, target, sent, received); err == nil || !strings.Contains(err.Error(), "backup/data@b") {
		t.Fatalf("expected a GUID mismatch despite missing @a, got %v", err)
	}

	cfg.SkipIntermediate = true
	complete, missing, err = completedRecoveryDatasets(cfg, target, sent, received)
	if err != nil || !maps.Equal(complete, map[string]bool{"": true, "/done": true}) || len(missing) != 0 {
		t.Fatalf("skip intermediate: complete=%v missing=%v err=%v", complete, missing, err)
	}
}
