package main

import (
	"errors"
	"slices"
	"strings"
	"testing"
)

func TestCheckReplay(t *testing.T) {
	cfg := Config{Source: Source{Dataset: "tank/data"}, Recursive: true, raw: true}
	base := &snapshot{Name: "old"}
	source := &fakeRunner{}
	exclude := []string{"tank/data/a", "tank/data/b"}
	if err := checkReplay(t.Context(), source, cfg, base, "new", exclude); err != nil {
		t.Fatal(err)
	}
	send := sendArgs(cfg, base, "new", false, cfg.raw, exclude...)
	if !slices.Equal(send, []string{"send", "-w", "-R", "-X", "tank/data/a", "-X", "tank/data/b", "-I", "tank/data@old", "tank/data@new"}) {
		t.Fatalf("wrong replay arguments: %v", send)
	}
	if !slices.Equal(source.calls, []string{"send -nP " + strings.Join(send[1:], " ")}) {
		t.Fatalf("dry run differs from replay: %v", source.calls)
	}
	for _, bad := range []string{"tank/data", "tank/database/a", "tank/data/a,b", "tank/data/a@snap"} {
		if err := checkReplay(t.Context(), source, cfg, base, "new", []string{bad}); err == nil {
			t.Fatalf("accepted invalid exclusion %q", bad)
		}
	}
	if len(source.calls) != 1 {
		t.Fatalf("invalid exclusions reached the sender: %v", source.calls)
	}
	source.err = errors.New("unsupported option -X")
	if err := checkReplay(t.Context(), source, cfg, base, "new", exclude); !errors.Is(err, source.err) {
		t.Fatalf("unsupported sender was not reported: %v", err)
	}
}

func TestCommandFailureRedactsResumeTokens(t *testing.T) {
	for _, tc := range []struct {
		program, detail string
		args            []string
	}{
		{"ssh", "cannot resume send: invalid token 'secret'", []string{"zfs", "send", "-nP", "-t", "secret"}},
		{"zstream", "cannot decode token secret", []string{"token", "secret"}},
		{"local zfs receive", "interrupted\n    zfs send -t secret\n", nil},
	} {
		stderr := &limitedBuffer{limit: stderrLimit}
		stderr.WriteString(tc.detail)
		err := commandFailure(tc.program, errors.New("failure"), stderr, tc.args...)
		if strings.Contains(err.Error(), "secret") || !strings.Contains(err.Error(), "[redacted]") {
			t.Errorf("%s leaked the resume token or lost its diagnostic", tc.program)
		}
	}
}
