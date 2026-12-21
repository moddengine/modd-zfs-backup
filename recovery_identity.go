package main

import (
	"fmt"
	"strings"
)

// Renaming a source snapshot preserves its GUID. Only compare GUIDs within
// the same dataset because a different child can hold a replica.
func validateExpiredIdentities(sent, expired map[string]uint64) error {
	if len(expired) == 0 {
		return nil
	}
	type identity struct {
		dataset string
		guid    uint64
	}
	candidates := make(map[identity]string, len(expired))
	for path, guid := range expired {
		dataset, _, _ := strings.Cut(path, "@")
		candidates[identity{dataset, guid}] = path
	}
	for path, guid := range sent {
		dataset, _, _ := strings.Cut(path, "@")
		if candidate, ok := candidates[identity{dataset, guid}]; ok {
			return fmt.Errorf("refusing to discard %s: GUID %d still exists on source as %s", candidate, guid, path)
		}
	}
	return nil
}
