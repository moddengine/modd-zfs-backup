package main

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"
)

func hourlyListing(ctx context.Context, runner ZFSRunner, dataset string) ([]snapshot, error) {
	data, err := runner.Output(ctx, "list", "-H", "-p", "-t", "snapshot", "-o", "name,guid,creation", "-s", "createtxg", "-d", "1", dataset)
	if err != nil {
		return nil, err
	}
	return parseHourlyListing(data, dataset)
}

// Keep transaction order and require unambiguous snapshot identities within
// the single dataset used to verify an interrupted hourly receive.
func parseHourlyListing(data []byte, dataset string) ([]snapshot, error) {
	var rows []snapshot
	names := make(map[string]bool)
	guids := make(map[uint64]bool)
	for line := range strings.SplitSeq(strings.TrimSpace(string(data)), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 3 {
			return nil, fmt.Errorf("invalid hourly snapshot listing %q", line)
		}
		name, ok := strings.CutPrefix(fields[0], dataset+"@")
		guid, guidErr := strconv.ParseUint(fields[1], 10, 64)
		created, timeErr := strconv.ParseInt(fields[2], 10, 64)
		if !ok || !datasetPartRE.MatchString(name) || guidErr != nil || guid == 0 || timeErr != nil {
			return nil, fmt.Errorf("invalid hourly snapshot listing %q", line)
		}
		if names[name] || guids[guid] {
			return nil, fmt.Errorf("duplicate hourly snapshot name or GUID in %q", line)
		}
		names[name], guids[guid] = true, true
		rows = append(rows, snapshot{Name: name, GUID: guid, When: time.Unix(created, 0)})
	}
	return rows, nil
}
