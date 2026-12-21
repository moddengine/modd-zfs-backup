package main

import (
	"reflect"
	"testing"
	"time"
)

func TestParseHourlyListing(t *testing.T) {
	// Transaction order matters even if snapshots share a creation time.
	got, err := parseHourlyListing([]byte("tank/data@z\t9\t100\ntank/data@a\t2\t100\n"), "tank/data")
	want := []snapshot{
		{Name: "z", GUID: 9, When: time.Unix(100, 0)},
		{Name: "a", GUID: 2, When: time.Unix(100, 0)},
	}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, %v, want %v", got, err, want)
	}
}

func TestParseHourlyListingRejectsMalformedRows(t *testing.T) {
	for _, listing := range []string{
		"",
		"tank/data@snap 1",
		"tank/data/child@snap 1 100",
		"tank/data@ 1 100",
		"tank/data@snap@other 1 100",
		"tank/data@snap 0 100",
		"tank/data@snap bad 100",
		"tank/data@base 1 100\ntank/data@snap 2 bad",
		"tank/data@base 1 100\ntank/data@base 2 110",
		"tank/data@base 1 100\ntank/data@snap 1 110",
	} {
		if got, err := parseHourlyListing([]byte(listing), "tank/data"); err == nil || len(got) != 0 {
			t.Errorf("accepted invalid listing %q: %v, %v", listing, got, err)
		}
	}
}
