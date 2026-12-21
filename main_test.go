package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"
)

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

func TestParseAndValidate(t *testing.T) {
	tests := []struct {
		input string
		want  Source
		bad   bool
	}{
		{"tank/data", Source{Dataset: "tank/data"}, false},
		{"tank/data:daily", Source{Dataset: "tank/data:daily"}, false},
		{"backup@prod.example.com:tank/data", Source{Remote: true, SSHHost: "backup@prod.example.com", Dataset: "tank/data"}, false},
		{"", Source{}, true},
		{"@host:tank/data", Source{}, true},
		{"-user@host:tank/data", Source{}, true},
		{"user@-host:tank/data", Source{}, true},
		{"tank//data", Source{}, true},
		{"tank/data@snap", Source{}, true},
	}
	for _, tt := range tests {
		got, err := parseSource(tt.input)
		if tt.bad && err == nil {
			t.Errorf("parseSource(%q) succeeded", tt.input)
		} else if !tt.bad && (err != nil || !reflect.DeepEqual(got, tt.want)) {
			t.Errorf("parseSource(%q) = %#v, %v; want %#v", tt.input, got, err, tt.want)
		}
	}

	base := Config{Name: "server-a", Source: Source{Dataset: "tank"}, Dest: "backup/server-a"}
	if err := validateConfig(base); err != nil {
		t.Fatal(err)
	}
	for _, cfg := range []Config{
		{Name: base.Name, Source: base.Source, Dest: "user@host:tank/data"},
		{Name: base.Name, Source: Source{Dataset: "tank/data"}, Dest: "tank/data"},
		{Name: base.Name, Source: base.Source, Dest: base.Dest, SSHKey: "/key"},
		{Name: base.Name, Source: base.Source, Dest: "tank/backups/server-a", Recursive: true},
		{Name: "bad/name", Source: base.Source, Dest: base.Dest},
		{Name: base.Name, Source: base.Source, Dest: base.Dest, HealthcheckURL: "https://user:pass@example.test/ping"},
		{Name: base.Name, Source: base.Source, Dest: base.Dest, SSHRetries: -1},
	} {
		if err := validateConfig(cfg); err == nil {
			t.Errorf("unsafe config accepted: %#v", cfg)
		}
	}
}

func TestCommandArguments(t *testing.T) {
	cfg := Config{Name: "server-a", Source: Source{Remote: true, SSHHost: "backup@host", Dataset: "tank/data"}, Dest: "backup/server-a", Recursive: true}
	base := &snapshot{Name: "mzb-server-a-old"}
	got := sendArgs(cfg, base, "mzb-server-a-new", true, true)
	want := []string{"send", "-nP", "-w", "-R", "-I", "tank/data@mzb-server-a-old", "tank/data@mzb-server-a-new"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("send args: got %#v, want %#v", got, want)
	}
	cfg.SkipIntermediate = true
	if got := sendArgs(cfg, base, "mzb-server-a-new", false, false); got[2] != "-i" {
		t.Fatalf("skip-intermediate flag: got %#v", got)
	}
	cfg.Source.controlPath = "/run/modd-zfs-backup/control"
	ssh := sourceCommand(context.Background(), cfg.Source, "/etc/modd-zfs-backup/key", "list", "tank/data")
	sshArgs := strings.Join(ssh.Args, " ")
	if filepath.Base(ssh.Path) != "ssh" || !strings.Contains(sshArgs, "BatchMode=yes") || !strings.Contains(sshArgs, "IdentitiesOnly=yes -i /etc/modd-zfs-backup/key") || !strings.Contains(sshArgs, "ControlMaster=auto -o ControlPersist=1h -o ControlPath=/run/modd-zfs-backup/control -- backup@host zfs list tank/data") {
		t.Fatalf("remote command: %#v", ssh.Args)
	}
	master := strings.Join(masterArgs("backup@host", "/etc/modd-zfs-backup/key", "/run/modd-zfs-backup/control"), " ")
	if !strings.Contains(master, "ControlMaster=yes -o ControlPersist=1h -o ControlPath=/run/modd-zfs-backup/control -- backup@host true") {
		t.Fatalf("master command: %s", master)
	}
	recv := receiveArgs(cfg, cfg.Dest)
	joined := strings.Join(recv, " ")
	for _, required := range []string{"receive -s -u", "readonly=on", "canmount=off", "mountpoint=none", ownerNameProp + "=server-a", "backup/server-a"} {
		if !strings.Contains(joined, required) {
			t.Errorf("receive args missing %q: %s", required, joined)
		}
	}
	if strings.Contains(joined, " -F") {
		t.Errorf("receive args may delete destination-only child datasets: %s", joined)
	}
}

func TestSSHMasterRetriesTransientFailures(t *testing.T) {
	dir := t.TempDir()
	count := filepath.Join(dir, "count")
	ssh := `#!/bin/sh
count=0
[ -f "$SSH_COUNT" ] && count=$(cat "$SSH_COUNT")
count=$((count + 1))
echo "$count" >"$SSH_COUNT"
[ "$count" -lt 3 ] && exit 255
exit 0
`
	if err := os.WriteFile(filepath.Join(dir, "ssh"), []byte(ssh), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
	t.Setenv("SSH_COUNT", count)
	oldRetryBase := sshRetryBase
	sshRetryBase = 0
	t.Cleanup(func() { sshRetryBase = oldRetryBase })
	runner := remoteZFS{host: "backup@host", controlPath: filepath.Join(dir, "control"), l: logger{io.Discard}}
	if err := runner.start(context.Background()); err != nil {
		t.Fatal(err)
	}
	out, err := os.ReadFile(count)
	if err != nil || strings.TrimSpace(string(out)) != "3" {
		t.Fatalf("attempt count = %q, %v", out, err)
	}
}

func TestSSHMasterRetryHonorsCancellation(t *testing.T) {
	dir := t.TempDir()
	count := filepath.Join(dir, "count")
	ssh := "#!/bin/sh\necho called >>\"$SSH_COUNT\"\nexit 255\n"
	if err := os.WriteFile(filepath.Join(dir, "ssh"), []byte(ssh), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
	t.Setenv("SSH_COUNT", count)
	oldRetryBase := sshRetryBase
	sshRetryBase = time.Hour
	t.Cleanup(func() { sshRetryBase = oldRetryBase })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runner := remoteZFS{host: "backup@host", controlPath: filepath.Join(dir, "control"), l: logger{writerFunc(func(p []byte) (int, error) {
		cancel()
		return len(p), nil
	})}}
	if err := runner.start(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want context cancellation", err)
	}
	out, err := os.ReadFile(count)
	if err != nil || strings.Count(string(out), "called") != 1 {
		t.Fatalf("command calls = %q, %v", out, err)
	}
}

func TestRemoteOutputReconnectsOnce(t *testing.T) {
	oldRetryBase := sshRetryBase
	sshRetryBase = 0
	t.Cleanup(func() { sshRetryBase = oldRetryBase })
	for _, retryFails := range []bool{false, true} {
		t.Run(map[bool]string{false: "recovers", true: "second-failure"}[retryFails], func(t *testing.T) {
			dir := t.TempDir()
			count := filepath.Join(dir, "count")
			control := filepath.Join(dir, "control")
			ssh := `#!/bin/sh
count=0
[ -f "$SSH_COUNT" ] && count=$(cat "$SSH_COUNT")
count=$((count + 1))
echo "$count" >"$SSH_COUNT"
case "$count" in
  1|2) exit 255 ;;
  3) exit 0 ;;
  4) [ "$SSH_RETRY_FAILS" = true ] && exit 255; echo recovered ;;
esac
`
			if err := os.WriteFile(filepath.Join(dir, "ssh"), []byte(ssh), 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(control, nil, 0600); err != nil {
				t.Fatal(err)
			}
			t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
			t.Setenv("SSH_COUNT", count)
			t.Setenv("SSH_RETRY_FAILS", strconv.FormatBool(retryFails))
			runner := remoteZFS{host: "backup@host", controlPath: control, l: logger{io.Discard}}
			out, err := runner.Output(context.Background(), "list", "tank/data")
			if retryFails && err == nil {
				t.Fatal("second SSH failure was ignored")
			}
			if !retryFails && (err != nil || strings.TrimSpace(string(out)) != "recovered") {
				t.Fatalf("output = %q, err = %v", out, err)
			}
			attempts, readErr := os.ReadFile(count)
			if readErr != nil || strings.TrimSpace(string(attempts)) != "4" {
				t.Fatalf("command count = %q, %v", attempts, readErr)
			}
		})
	}
}

func TestRemoteOutputDoesNotRetryZFSFailure(t *testing.T) {
	dir := t.TempDir()
	count := filepath.Join(dir, "count")
	ssh := "#!/bin/sh\necho called >>\"$SSH_COUNT\"\nexit 1\n"
	if err := os.WriteFile(filepath.Join(dir, "ssh"), []byte(ssh), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
	t.Setenv("SSH_COUNT", count)
	runner := remoteZFS{host: "backup@host", controlPath: filepath.Join(dir, "control"), l: logger{io.Discard}}
	if _, err := runner.Output(context.Background(), "list", "tank/data"); err == nil {
		t.Fatal("remote ZFS failure was ignored")
	}
	out, err := os.ReadFile(count)
	if err != nil || strings.Count(string(out), "called") != 1 {
		t.Fatalf("command calls = %q, %v", out, err)
	}
}

func TestCLIFlags(t *testing.T) {
	var output bytes.Buffer
	cfg, source, showVersion, err := parseCLI("modd-zfs-backup", []string{"--name", "test", "--source", "tank/data", "--dest", "backup/data", "--skip-intermediate"}, &output)
	if err != nil || cfg.Name != "test" || source != "tank/data" || !cfg.SkipIntermediate || cfg.SSHRetries != defaultSSHRetries || showVersion {
		t.Fatalf("parseCLI() = %#v, %q, %t, %v", cfg, source, showVersion, err)
	}
	cfg, _, _, err = parseCLI("modd-zfs-backup", []string{"--ssh-retries", "3"}, &output)
	if err != nil || cfg.SSHRetries != 3 {
		t.Fatalf("--ssh-retries: %#v, %v", cfg, err)
	}

	output.Reset()
	_, _, _, err = parseCLI("modd-zfs-backup", []string{"--help"}, &output)
	if !errors.Is(err, flag.ErrHelp) || !strings.Contains(output.String(), "  --skip-intermediate") || strings.Contains(output.String(), "\n  -skip-intermediate") {
		t.Fatalf("double-dash help: err=%v\n%s", err, output.String())
	}

	for _, args := range [][]string{{"-h"}, {"-name", "test"}, {"--include-intermediate"}} {
		output.Reset()
		if _, _, _, err := parseCLI("modd-zfs-backup", args, &output); err == nil {
			t.Fatalf("parseCLI(%q) accepted removed or single-dash option", args)
		}
	}

	output.Reset()
	_, _, showVersion, err = parseCLI("modd-zfs-backup", []string{"--version"}, &output)
	if err != nil || !showVersion {
		t.Fatalf("--version: show=%t err=%v", showVersion, err)
	}
}

func TestSnapshotAndResumeParsing(t *testing.T) {
	now := time.Unix(1787636071, 656565753)
	if got := snapshotName("fwtest", now, nil); got != "mzb-fwtest-45o2x" {
		t.Fatalf("snapshotName() = %q", got)
	}
	if got := snapshotName("fwtest", now, []snapshot{{Name: "mzb-fwtest-45o2x"}, {Name: "mzb-fwtest-45o2x-1"}}); got != "mzb-fwtest-45o2x-2" {
		t.Fatalf("colliding snapshotName() = %q", got)
	}

	now = time.Now()
	source := []snapshot{{Name: "old", GUID: 1, When: now.Add(-time.Hour)}, {Name: "new", GUID: 2, When: now}}
	dest := []snapshot{{Name: "renamed", GUID: 1, When: now.Add(-time.Hour)}}
	if got := commonSnapshot(source, dest); got == nil || got.GUID != 1 {
		t.Fatalf("common: %#v", got)
	}
	if got := commonSnapshot([]snapshot{{Name: "same", GUID: 1}}, []snapshot{{Name: "same", GUID: 2}}); got != nil {
		t.Fatalf("GUID mismatch selected: %#v", got)
	}
	out := []byte("resume token contents:\ntoname = tank/data@mzb-server-a-123\nsize\t4096\n")
	if got := sendField(out, "toname"); got != "tank/data@mzb-server-a-123" {
		t.Fatalf("toname = %q", got)
	}
	if got, err := parseSendField(out, "size"); err != nil || got != 4096 {
		t.Fatalf("size = %d, %v", got, err)
	}
}

func TestResumeTokenSafety(t *testing.T) {
	cfg := Config{Name: "server-a", Source: Source{Dataset: "tank/data"}, Dest: "backup/data", Recursive: true}
	snaps := []snapshot{{Name: "mzb-server-a-123", GUID: 1}}
	for _, tt := range []struct {
		name, toname, dest string
		wantOK             bool
	}{
		{"valid", "tank/data@mzb-server-a-123", "backup/data", true},
		{"unsafe-child", "tank/data/child@mzb-server-a-123", "backup/data/child", false},
		{"unsafe-intermediate", "tank/data@autosnap_2026-10-04_21:00:06_hourly", "backup/data", false},
		{"unsafe-child-intermediate", "tank/data/child@autosnap_2026-10-04_21:00:06_hourly", "backup/data/child", false},
		{"other-dataset", "tank/other@mzb-server-a-123", "backup/data", false},
		{"wrong-child", "tank/data/other@mzb-server-a-123", "backup/data/child", false},
		{"other-backup", "tank/data@mzb-other-123", "backup/data", false},
		{"missing-source-snapshot", "tank/data@mzb-server-a-999", "backup/data", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			runner := &fakeRunner{output: map[string]string{"send -nP -t token": "toname = " + tt.toname + "\nsize = 4096\n"}}
			target, total, err := validateResumeToken(context.Background(), runner, cfg, snaps, resumeState{Token: "token", Dest: tt.dest})
			if tt.wantOK && (err != nil || target == nil || total != 4096) {
				t.Fatalf("valid token rejected: target=%#v total=%d err=%v", target, total, err)
			}
			if !tt.wantOK && err == nil {
				t.Fatalf("unsafe token accepted: target=%#v", target)
			}
		})
	}
}

func stubZstream(t *testing.T, decoded string) {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("PATH", dir)
	t.Setenv("DECODED", decoded)
	if err := os.WriteFile(filepath.Join(dir, "zstream"), []byte("#!/bin/sh\nprintf '%s' \"$DECODED\"\n"), 0700); err != nil {
		t.Fatal(err)
	}
}

func TestRestartRecursiveReceive(t *testing.T) {
	const (
		srcList   = "list -H -p -t snapshot -o name,guid,userrefs -s createtxg -r tank/data"
		dstList   = "list -H -p -t snapshot,bookmark -o name,guid,userrefs -s createtxg -r backup/data"
		token     = "get -H -o name,value -r receive_resume_token backup/data"
		send      = "send -nP -t token"
		heldGUIDs = "get -H -p -o name,value guid tank/data/child@between tank/data/child@mzb-test-new tank/data@mzb-test-new"
		expired   = "cannot resume send: 'tank/data/child@autosnap_hourly' used in the initial send no longer exists"
		abort     = "receive -A backup/data/child"
		destroy   = "destroy backup/data/child@between"
		rollback  = "rollback backup/data/child@mzb-test-old"
	)
	retryCommands := []string{abort, destroy, rollback}
	base := snapshot{Name: "mzb-test-old", GUID: 1, GUIDs: map[string]uint64{"": 1, "/child": 2}, When: time.Unix(100, 0)}
	target := snapshot{Name: "mzb-test-new", GUID: 4, GUIDs: map[string]uint64{"": 4, "/child": 5}, When: time.Unix(200, 0)}
	resume := resumeState{Token: "token", Dest: "backup/data/child"}

	type fixture struct {
		cfg          Config
		source, dest *fakeRunner
		sendErr      *commandError
		common       *snapshot
		snaps        []snapshot
		decoded      string
		resume       resumeState
	}
	const historyKey = "get -H -s local -o value " + hourlyHistoryProp + " backup/data/child@mzb-test-old"
	const previous = "tank/data/child@mzb-test-old 2 100\ntank/data/child@between 3 125\n"
	const datasetList = "list -H -o name -r backup/data"
	saveHistory := func(f *fixture, name, listing string, from uint64) {
		token := hourlyReceive{"tank/data/child@" + name, from, 7}
		id, err := newTransferIdentity(f.cfg, &base, &target, resume, token)
		if err != nil {
			t.Fatal(err)
		}
		f.dest.output[historyKey], err = testHourlyHistory(listing, "tank/data/child", id)
		if err != nil {
			t.Fatal(err)
		}
		f.decoded = fmt.Sprintf("fromguid: %d\ntoguid: 7\ntoname: '%s'\n", from, token.toName)
	}
	newFixture := func() *fixture {
		runner := func(root, list string) *fakeRunner {
			return &fakeRunner{output: map[string]string{
				"holds -H -r " + root + "@mzb-test-old": root + "@mzb-test-old\tmzb-test\n" + root + "/child@mzb-test-old\tmzb-test\n",
				list:                                    root + "@mzb-test-old 1 1\n" + root + "/child@mzb-test-old 2 1\n" + root + "/child@between 3 0\n" + root + "@mzb-test-new 4 0\n",
			}, errors: map[string]error{}}
		}
		cfg := Config{Name: "test", Source: Source{Dataset: "tank/data"}, Dest: "backup/data", Recursive: true}
		source, dest := runner(cfg.Source.Dataset, srcList), runner(cfg.Dest, dstList)
		source.output[srcList] += "tank/data/child@mzb-test-new 5 0\n"
		source.output[heldGUIDs] = "tank/data/child@between 3\ntank/data/child@mzb-test-new 5\ntank/data@mzb-test-new 4\n"
		dest.output["get -H -p -o value guid backup/data/child@between"] = "3"
		dest.output["get -H -p -o value guid backup/data/child@mzb-test-old"] = "2"
		dest.output["get -H -p -o value guid backup/data@mzb-test-old"] = "1"
		dest.output[token] = "backup/data/child token\n"
		sendErr := &commandError{Program: "ssh", ExitCode: 255, Stderr: expired, Err: errors.New("exit status 255")}
		source.errors[send] = sendErr
		dest.output[datasetList] = "backup/data\nbackup/data/child\n"
		f := &fixture{cfg: cfg, resume: resume, source: source, dest: dest, sendErr: sendErr, common: &base, snaps: []snapshot{base, target}}
		saveHistory(f, "autosnap_hourly", previous, 3)
		return f
	}

	type testCase struct {
		name         string
		setup        func(*fixture)
		wantRetry    bool
		wantCommands []string
	}
	run := func(makeFixture func() *fixture, cases []testCase) {
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				f := makeFixture()
				if tc.setup != nil {
					tc.setup(f)
				}
				if f.decoded != "" {
					stubZstream(t, f.decoded)
				}
				var protection recoveryHolds
				defer func() { protection.release(); checkRecoveryReleases(t, f.source.calls) }()
				got, total, mode, err := prepareResume(context.Background(), f.source, f.dest, f.cfg, f.snaps, f.common, f.resume, &protection, logger{io.Discard})
				if tc.wantRetry {
					if err != nil || mode != modeRetry || got == nil || got.GUID != target.GUID || total != 0 {
						t.Fatalf("target=%v mode=%s total=%d err=%v", got, mode, total, err)
					}
				} else if err == nil {
					t.Error("unsafe restart accepted")
				}
				var changes []string
				for _, call := range f.dest.calls {
					if strings.HasPrefix(call, "receive ") || strings.HasPrefix(call, "rollback ") || strings.HasPrefix(call, "destroy ") {
						changes = append(changes, call)
					}
				}
				if !reflect.DeepEqual(changes, tc.wantCommands) {
					t.Fatalf("mutations %q, want %q", changes, tc.wantCommands)
				}
			})
		}
	}

	run(newFixture, []testCase{
		{name: "expired", wantRetry: true, wantCommands: retryCommands},
		{name: "expired-no-history", setup: func(f *fixture) { delete(f.dest.output, historyKey) }},
		{name: "expired-legacy-history", setup: func(f *fixture) {
			f.dest.output[historyKey] = "dbe48135729d6d913e77f33e3bfafc1a1192f14235bd01c95c6ce3a4cedcaa60"
		}},
		{name: "expired-different-host", setup: func(f *fixture) { f.cfg.Source.Remote = true; f.cfg.Source.SSHHost = "other" }},
		{name: "late-hold", setup: func(f *fixture) {
			f.dest.outputValues = map[string][]string{dstList: {f.dest.output[dstList], strings.Replace(f.dest.output[dstList], "between 3 0", "between 3 1", 1)}}
		}},
		{name: "late-bookmark", setup: func(f *fixture) {
			f.dest.outputValues = map[string][]string{dstList: {f.dest.output[dstList], f.dest.output[dstList] + "backup/data/child#keep 6 -\n"}}
		}},
		{name: "live-child", wantRetry: true, wantCommands: retryCommands, setup: func(f *fixture) {
			delete(f.source.errors, send)
			delete(f.dest.output, historyKey)
			f.decoded = "fromguid = 3\ntoguid = 5\ntoname = tank/data/child@mzb-test-new\n"
			f.source.output[send] = "toname = tank/data/child@mzb-test-new\nsize = 10\n"
		}},
		{
			name: "restore-pruned-parent-intermediate", wantRetry: true,
			wantCommands: []string{abort, destroy, rollback, "destroy backup/data@mzb-test-new", "rollback backup/data@mzb-test-old"},
			setup: func(f *fixture) {
				f.source.output[srcList] = strings.Replace(f.source.output[srcList], "tank/data@mzb-test-new", "tank/data@earlier 8 0\ntank/data@mzb-test-new", 1)
				// Require the missing snapshot to be held and checked before rollback.
				withEarlier := strings.Replace(heldGUIDs, "tank/data@mzb-test-new", "tank/data@earlier tank/data@mzb-test-new", 1)
				f.source.output[withEarlier] = f.source.output[heldGUIDs] + "tank/data@earlier 8\n"
				delete(f.source.output, heldGUIDs)
				f.dest.output["get -H -p -o value guid backup/data@mzb-test-new"] = "4"
			},
		},
		{name: "manual-after-target", setup: func(f *fixture) {
			delete(f.source.errors, send)
			f.source.output[send] = "toname = tank/data/child@manual\n"
			f.source.output[srcList] += "tank/data/child@manual 6 0\n"
		}},
		{name: "pruned-before-hold", setup: func(f *fixture) {
			f.source.errors[heldGUIDs] = errors.New("snapshot has disappeared")
		}},
		{name: "missing-source-hold", setup: func(f *fixture) {
			delete(f.source.output, "holds -H -r tank/data@mzb-test-old")
		}},
		{name: "missing-child-hold", setup: func(f *fixture) {
			f.dest.output["holds -H -r backup/data@mzb-test-old"] = "backup/data@mzb-test-old mzb-test\n"
		}},
		{name: "unrelated-snapshot", setup: func(f *fixture) {
			f.dest.output[dstList] += "backup/data/child@keep 8 0\n"
		}},
		{name: "bookmark", setup: func(f *fixture) {
			f.dest.output[dstList] += "backup/data/child#keep 8 -\n"
		}},
		{name: "wrong-guid", setup: func(f *fixture) {
			f.dest.output[dstList] = strings.ReplaceAll(f.dest.output[dstList], "between 3 0", "between 8 0")
		}},
		{name: "wrong-backup", setup: func(f *fixture) {
			f.sendErr.Stderr = strings.ReplaceAll(expired, "autosnap_hourly", "mzb-other-new")
		}},
		{name: "skip-intermediate", setup: func(f *fixture) { f.cfg.SkipIntermediate = true }},
		{name: "held-intermediate", setup: func(f *fixture) {
			f.dest.output[dstList] = strings.ReplaceAll(f.dest.output[dstList], "between 3 0", "between 3 1")
		}},
		{name: "changed-token", setup: func(f *fixture) {
			f.dest.output[token] = "backup/data/child different\n"
		}},
		{name: "ssh-failure", setup: func(f *fixture) { f.sendErr.Stderr = "connection reset" }},
		{name: "wrong-dataset", setup: func(f *fixture) {
			f.sendErr.Stderr = strings.ReplaceAll(expired, "/child@", "/other@")
		}},
		{name: "no-base", setup: func(f *fixture) { f.common = nil }},
		{name: "no-new-target", setup: func(f *fixture) { f.snaps = f.snaps[:1] }},
		{name: "abort-failed", wantCommands: []string{abort}, setup: func(f *fixture) {
			f.dest.errors[abort] = errors.New("abort failed")
		}},
	})

	const early = "/child@autosnap_2026-12-13_03:15:05_hourly"
	const late = "/child@autosnap_2026-12-13_04:00:05_hourly"
	const listChild = "list -H -p -t snapshot -o name,guid,creation -s createtxg -d 1 backup/data/child"
	const exists = "list -H -o name tank/data" + early
	const childHistory = "tank/data/child@mzb-test-old 2 100\ntank/data/child@between 3 125\ntank/data" + early + " 6 150\n"
	childHourly := func() *fixture {
		f := newFixture()
		f.sendErr.Stderr = "cannot resume send: 'tank/data" + late + "' used in the initial send no longer exists"
		f.dest.output[dstList] += "backup/data" + early + " 6 0\n"
		f.dest.output["get -H -p -o value guid backup/data"+early] = "6"
		f.dest.output[listChild] = strings.ReplaceAll(childHistory, "tank/data", "backup/data")
		saveHistory(f, strings.TrimPrefix(late, "/child@"), childHistory, 6)
		f.source.errors[exists] = &commandError{ExitCode: 1, Stderr: "dataset does not exist"}
		return f
	}
	run(childHourly, []testCase{
		{name: "expired-child-target-replaced", setup: func(f *fixture) {
			f.snaps[1].GUIDs = map[string]uint64{"": 4, "/child": 99}
			for _, command := range []string{srcList, heldGUIDs} {
				f.source.output[command] = strings.Replace(f.source.output[command], "/child@mzb-test-new 5", "/child@mzb-test-new 99", 1)
			}
		}},
		{name: "expired-child-hourly", wantRetry: true, wantCommands: []string{abort, "destroy backup/data" + early, destroy, rollback}},
		{name: "hourly-wrong-base", setup: func(f *fixture) {
			f.decoded = strings.Replace(f.decoded, "fromguid: 6", "fromguid: 3", 1)
		}},
		{name: "hourly-changed-token", setup: func(f *fixture) {
			f.decoded = strings.Replace(f.decoded, "/child@", "/other@", 1)
		}},
		{name: "hourly-still-on-source", setup: func(f *fixture) { delete(f.source.errors, exists) }},
		{name: "hourly-late-creation", setup: func(f *fixture) {
			f.dest.output[listChild] = strings.Replace(f.dest.output[listChild], " 6 150", " 6 250", 1)
		}},
		{name: "hourly-recreated", setup: func(f *fixture) {
			f.dest.output[listChild] = strings.Replace(f.dest.output[listChild], " 6 150", " 9 150", 1)
		}},
		{name: "hourly-skip", setup: func(f *fixture) { f.cfg.SkipIntermediate = true }},
		{name: "hourly-held", setup: func(f *fixture) {
			f.dest.output[dstList] = strings.Replace(f.dest.output[dstList], " 6 0", " 6 1", 1)
		}},
		{name: "hourly-wrong-guid", setup: func(f *fixture) {
			f.source.output[srcList] = strings.Replace(f.source.output[srcList], "tank/data/child@mzb-test-new", "tank/data"+early+" 9 0\ntank/data/child@mzb-test-new", 1)
		}},
	})

	const hourly = "autosnap_2026-12-13_04:00:07_hourly"
	const parentHourlyRow = "backup/data@" + hourly + " 6 0\n"
	const parentTarget = "backup/data@mzb-test-new 4 0\n"
	parentHourly := func() *fixture {
		f := newFixture()
		saveHistory(f, hourly, previous, 3)
		f.sendErr.Stderr = strings.ReplaceAll(expired, "autosnap_hourly", hourly)
		f.dest.output[dstList] = strings.TrimSuffix(f.dest.output[dstList], parentTarget) + parentHourlyRow + parentTarget
		return f
	}
	sourceIntermediate := func(name string) func(*fixture) {
		return func(f *fixture) {
			f.source.output[srcList] = strings.Replace(f.source.output[srcList], "tank/data@mzb-test-new", "tank/data@"+name+" 8 0\ntank/data@mzb-test-new", 1)
		}
	}

	manualReceive := func(suffix string, held, gap bool) func(*fixture) {
		return func(f *fixture) {
			dataset := f.cfg.Dest + suffix
			if suffix != "" {
				f.snaps[0].GUIDs = map[string]uint64{"": 1, "/child": 2, suffix: 9}
				f.common = &f.snaps[0]
				f.snaps[1].GUIDs = map[string]uint64{"": 4, "/child": 5, suffix: 10}
				for root, runner := range map[string]*fakeRunner{"tank/data": f.source, "backup/data": f.dest} {
					runner.output["holds -H -r "+root+"@mzb-test-old"] += root + suffix + "@mzb-test-old mzb-test\n"
				}
				f.source.output[srcList] += "tank/data" + suffix + "@mzb-test-old 9 1\ntank/data" + suffix + "@mzb-test-new 10 0\n"
				f.dest.output[dstList] += dataset + "@mzb-test-old 9 1\n" + dataset + "@" + hourly + " 11 0\n" + dataset + "@mzb-test-new 10 0\n"
				f.source.output[strings.Replace(heldGUIDs, " tank/data@", " tank/data"+suffix+"@mzb-test-new tank/data@", 1)] = f.source.output[heldGUIDs] + "tank/data" + suffix + "@mzb-test-new 10\n"
			}
			if held {
				f.dest.output[dstList] = strings.Replace(f.dest.output[dstList], parentTarget, "backup/data@mzb-test-new 4 1\n", 1)
			}
			if gap {
				sourceIntermediate("earlier")(f)
				f.dest.output[dstList] = strings.Replace(f.dest.output[dstList], parentHourlyRow, "", 1)
				f.source.output[strings.Replace(heldGUIDs, " tank/data@", " tank/data@earlier tank/data@", 1)] = f.source.output[heldGUIDs] + "tank/data@earlier 8\n"
				f.dest.output["get -H -p -o value guid backup/data@mzb-test-new"] = "4"
			}
			if suffix != "" {
				f.dest.output[datasetList] += dataset + "\n"
			}
			from := "4"
			if suffix != "" {
				from = "10"
			}
			f.decoded = "fromguid = " + from + "\ntoguid = 12\ntoname = tank/data" + suffix + "@manual\n"
			f.resume.Dest = dataset
			f.dest.output[token] = dataset + " token\n"
			f.sendErr.Stderr = strings.Replace(expired, "/child@autosnap_hourly", suffix+"@manual", 1)
		}
	}
	run(parentHourly, []testCase{
		{name: "manual-finished-parent", setup: manualReceive("", false, false)},
		{name: "manual-finished-sibling", setup: manualReceive("/sibling", false, false)},
		{name: "manual-held-target", setup: manualReceive("", true, false)},
		{name: "manual-missing-intermediate", setup: manualReceive("", false, true)},
	})
	run(parentHourly, []testCase{
		{name: "expired-recursive-hourly", wantRetry: true, wantCommands: retryCommands},
		{name: "completed-parent-held-hourly", wantRetry: true, wantCommands: retryCommands, setup: func(f *fixture) {
			f.dest.output[dstList] = strings.Replace(f.dest.output[dstList], hourly+" 6 0", hourly+" 6 1", 1)
		}},
		{name: "completed-parent-held-target", wantRetry: true, wantCommands: retryCommands, setup: func(f *fixture) {
			f.dest.output[dstList] = strings.Replace(f.dest.output[dstList], parentTarget, "backup/data@mzb-test-new 4 1\n", 1)
		}},
		{name: "completed-parent-bookmark", wantRetry: true, wantCommands: retryCommands, setup: func(f *fixture) {
			f.dest.output[dstList] += "backup/data#keep 4 -\n"
		}},
		{name: "incomplete-parent-bookmark-only", setup: func(f *fixture) {
			f.dest.output[dstList] = strings.TrimSuffix(f.dest.output[dstList], parentHourlyRow+parentTarget) + "backup/data#keep 6 -\n"
		}},
		{name: "parent-partial", setup: func(f *fixture) {
			f.dest.output[dstList] = strings.TrimSuffix(f.dest.output[dstList], parentTarget)
		}},
		{name: "parent-wrong-guid", setup: func(f *fixture) {
			f.dest.output[dstList] = strings.Replace(f.dest.output[dstList], parentTarget, "backup/data@mzb-test-new 9 0\n", 1)
		}},
		{name: "parent-newer", setup: func(f *fixture) { f.dest.output[dstList] += "backup/data@keep 7 0\n" }},
		{name: "parent-missing-intermediate", setup: sourceIntermediate("earlier")},
		{name: "parent-wrong-intermediate", setup: sourceIntermediate(hourly)},
	})
}

func TestDestinationResumeFindsChild(t *testing.T) {
	runner := &fakeRunner{output: map[string]string{
		"get -H -o name,value -r receive_resume_token backup/data": "backup/data\t-\nbackup/data/child\ttoken\n",
	}}
	resume, err := destinationResume(context.Background(), runner, "backup/data", true)
	if err != nil || resume != (resumeState{Token: "token", Dest: "backup/data/child"}) {
		t.Fatalf("resume = %#v, %v", resume, err)
	}
}

func TestVerifyReceivedSnapshotRecursive(t *testing.T) {
	const list = "list -H -p -t snapshot -o name,guid -r "
	source := &fakeRunner{output: map[string]string{
		list + "tank/data": "tank/data@mzb-test-new\t1\ntank/data/child@mzb-test-new\t2\n",
	}}
	cfg := Config{Name: "test", Source: Source{Dataset: "tank/data"}, Dest: "backup/data", Recursive: true}
	for _, tt := range []struct {
		name, snapshots, wantErr string
	}{
		{"complete", "backup/data@mzb-test-new\t1\nbackup/data/child@mzb-test-new\t2\n", ""},
		{"missing-child", "backup/data@mzb-test-new\t1\n", "missing from backup/data/child"},
		{"child-guid-mismatch", "backup/data@mzb-test-new\t1\nbackup/data/child@mzb-test-new\t3\n", "GUID mismatch on backup/data/child"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dest := &fakeRunner{output: map[string]string{list + "backup/data": tt.snapshots}}
			err := verifyReceivedSnapshot(context.Background(), source, dest, cfg, snapshot{Name: "mzb-test-new", GUID: 1})
			if tt.wantErr == "" && err != nil || tt.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErr)) {
				t.Fatalf("verify error = %v, want %q", err, tt.wantErr)
			}
		})
	}
}

func TestCommonRecursiveSnapshotRequiresEverySourceDataset(t *testing.T) {
	const list = "list -H -p -t snapshot -o name,guid,creation -s creation -r "
	source := &fakeRunner{output: map[string]string{
		list + "tank/data": "tank/data@mzb-test-45abc\t1\t1\ntank/data/child@mzb-test-45abc\t2\t1\ntank/data@mzb-test-45abd\t3\t2\ntank/data/child@mzb-test-45abd\t4\t2\n",
	}}
	dest := &fakeRunner{output: map[string]string{
		list + "backup/data": "backup/data@mzb-test-45abc\t1\t1\nbackup/data/child@mzb-test-45abc\t2\t1\nbackup/data@mzb-test-45abd\t3\t2\n",
	}}
	sourceSnaps, err := listSnapshots(context.Background(), source, "tank/data", "test")
	if err != nil {
		t.Fatal(err)
	}
	destSnaps, err := listSnapshots(context.Background(), dest, "backup/data", "test")
	if err != nil {
		t.Fatal(err)
	}
	got := commonRecursiveSnapshot(sourceSnaps, destSnaps)
	if got == nil || got.Name != "mzb-test-45abc" {
		t.Fatalf("common recursive snapshot = %#v", got)
	}
	if len(source.calls) != 1 || len(dest.calls) != 1 {
		t.Fatalf("snapshot trees were listed more than once: source=%#v dest=%#v", source.calls, dest.calls)
	}
}

func TestResetRecursiveReceivePreservesDestinationOnlyDatasets(t *testing.T) {
	for _, tc := range []struct {
		name, guid string
		reject     bool
	}{{"matching", "3", false}, {"mismatch", "99", true}} {
		t.Run(tc.name, func(t *testing.T) {
			stubZstream(t, "fromguid = 1\ntoguid = 2\ntoname = tank/data@mzb-test-new\n")
			cfg := Config{Name: "test", Source: Source{Dataset: "tank/data"}, Dest: "backup/data", Recursive: true}
			base := snapshot{Name: "mzb-test-old", GUID: 1, GUIDs: map[string]uint64{"": 1}}
			target := snapshot{Name: "mzb-test-new", GUID: 2}
			source := &fakeRunner{output: map[string]string{
				"list -H -p -t snapshot -o name,guid -r tank/data":                               "tank/data@mzb-test-new 2\ntank/data/new@mzb-test-new 3\n",
				"holds -H -r tank/data@mzb-test-old":                                             "tank/data@mzb-test-old mzb-test\n",
				"list -H -p -t snapshot -o name,guid,userrefs -s createtxg -r tank/data":         "tank/data@mzb-test-old 1 1\ntank/data@mzb-test-new 2 0\ntank/data/new@mzb-test-new 3 0\n",
				"get -H -p -o name,value guid tank/data/new@mzb-test-new tank/data@mzb-test-new": "tank/data/new@mzb-test-new 3\ntank/data@mzb-test-new 2\n",
			}}
			dest := &fakeRunner{output: map[string]string{
				"get -H -o name,value -r receive_resume_token backup/data":                          "backup/data token\n",
				"holds -H -r backup/data@mzb-test-old":                                              "backup/data@mzb-test-old mzb-test\n",
				"list -H -p -t snapshot,bookmark -o name,guid,userrefs -s createtxg -r backup/data": "backup/data@mzb-test-old 1 1\nbackup/data/new@autosnap_2026-12-13_03:15:05_hourly 7 0\nbackup/data/new@mzb-test-new " + tc.guid + " 0\nbackup/data/new/local@keep 8 0\nbackup/data/destination-only@keep 5 0\n",
				"list -H -o name -r backup/data":                                                    "backup/data\nbackup/data/new\nbackup/data/new/local\nbackup/data/destination-only\n",
				"get -H -p -o value guid backup/data/new@mzb-test-new":                              tc.guid,
			}}
			var protection recoveryHolds
			defer protection.release()
			err := resetRecursiveReceive(context.Background(), source, dest, cfg, &base, target, &protection, logger{io.Discard})
			if err == nil && !reflect.DeepEqual(protection.exclude, []string{"tank/data/new"}) {
				t.Errorf("excluded subtrees %q", protection.exclude)
			}
			if (err != nil) != tc.reject {
				t.Errorf("unexpected reset result: %v", err)
			}
			var changes []string
			for _, call := range dest.calls {
				switch strings.Fields(call)[0] {
				case "receive", "destroy", "rollback":
					changes = append(changes, call)
				}
			}
			var want []string
			if !tc.reject {
				want = []string{"receive -A backup/data"}
			}
			if !reflect.DeepEqual(changes, want) {
				t.Fatalf("mutations %q, want %q", changes, want)
			}
		})
	}
}

type fakeRunner struct {
	output       map[string]string
	outputValues map[string][]string
	errors       map[string]error
	runErrors    map[string][]error
	outputErrors map[string][]error
	fails        map[string]int
	calls        []string
	err          error
}

func (f *fakeRunner) Run(_ context.Context, args ...string) error {
	key := strings.Join(args, " ")
	f.calls = append(f.calls, key)
	if failures := f.runErrors[key]; len(failures) > 0 {
		f.runErrors[key] = failures[1:]
		return failures[0]
	}
	if f.fails[key] > 0 {
		f.fails[key]--
		return errors.New("transient failure")
	}
	if err := f.errors[key]; err != nil {
		return err
	}
	return f.err
}

func (f *fakeRunner) Output(_ context.Context, args ...string) ([]byte, error) {
	key := strings.Join(args, " ")
	f.calls = append(f.calls, key)
	if failures := f.outputErrors[key]; len(failures) > 0 {
		f.outputErrors[key] = failures[1:]
		if failures[0] != nil {
			return nil, failures[0]
		}
	}
	if values := f.outputValues[key]; len(values) > 0 {
		f.outputValues[key] = values[1:]
		return []byte(values[0]), nil
	}
	if err := f.errors[key]; err != nil {
		return nil, err
	}
	if f.err != nil {
		return nil, f.err
	}
	return []byte(f.output[key]), nil
}

func TestCreateSnapshotReconcilesSSHFailures(t *testing.T) {
	sshErr := &commandError{Program: "ssh", ExitCode: 255, Err: errors.New("exit status 255")}
	missingErr := &commandError{Program: "ssh", ExitCode: 1, Stderr: "dataset does not exist", Err: errors.New("exit status 1")}
	path := "tank/data@mzb-test-new"
	snapshotCall := "snapshot " + path
	listCall := "list -H -o name " + path
	guidCall := "get -H -p -o value guid " + path
	tests := []struct {
		name         string
		runErrors    []error
		outputErrors []error
		wantRuns     int
		wantErr      bool
	}{
		{name: "completed-before-disconnect", runErrors: []error{sshErr}, wantRuns: 1},
		{name: "absent-then-retried", runErrors: []error{sshErr, nil}, outputErrors: []error{missingErr}, wantRuns: 2},
		{name: "retry-completed-before-disconnect", runErrors: []error{sshErr, sshErr}, outputErrors: []error{missingErr, nil}, wantRuns: 2},
		{name: "zfs-error", runErrors: []error{errors.New("permission denied")}, wantRuns: 1, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runner := &fakeRunner{
				output:       map[string]string{guidCall: "42\n"},
				runErrors:    map[string][]error{snapshotCall: append([]error(nil), tt.runErrors...)},
				outputErrors: map[string][]error{listCall: append([]error(nil), tt.outputErrors...)},
			}
			guid, err := createSnapshot(context.Background(), runner, path, false, logger{io.Discard})
			if tt.wantErr && err == nil {
				t.Fatal("snapshot error was ignored")
			}
			if !tt.wantErr && (err != nil || guid != 42) {
				t.Fatalf("guid = %d, err = %v", guid, err)
			}
			if got := strings.Count(strings.Join(runner.calls, "\n"), snapshotCall); got != tt.wantRuns {
				t.Fatalf("snapshot calls = %d, want %d: %#v", got, tt.wantRuns, runner.calls)
			}
		})
	}
}

func TestCleanupFailuresRemainBestEffort(t *testing.T) {
	runner := &fakeRunner{errors: map[string]error{
		"release mzb-test tank/data@mzb-test-old": errors.New("foreign hold"),
		"destroy tank/data@mzb-test-old":          errors.New("still held"),
	}}
	var logs bytes.Buffer
	cleanup(context.Background(), runner, "mzb-test", "tank/data", []snapshot{{Name: "mzb-test-old"}, {Name: "mzb-test-new"}}, "mzb-test-new", false, "cleanup-source", logger{&logs})
	if len(runner.calls) != 2 || !strings.Contains(logs.String(), " WARN cleanup-source:") || strings.Contains(strings.Join(runner.calls, " "), "mzb-test-new") {
		t.Fatalf("unsafe cleanup behavior: calls=%#v logs=%q", runner.calls, logs.String())
	}
}

func TestFullReplacementReleasesOnlyApplicationHolds(t *testing.T) {
	runner := &fakeRunner{output: map[string]string{
		"holds -H backup/data@mzb-test-owned":    "backup/data@mzb-test-owned\tmzb-test\t1\n",
		"holds -H backup/data@mzb-test-external": "backup/data@mzb-test-external\texternal\t1\n",
	}}
	cfg := Config{Name: "test", Dest: "backup/data", Recursive: true}
	snaps := []snapshot{{Name: "mzb-test-owned"}, {Name: "mzb-test-external"}}
	if err := replaceDestination(context.Background(), runner, cfg, snaps, logger{io.Discard}); err != nil {
		t.Fatal(err)
	}
	joined := strings.Join(runner.calls, "\n")
	if !strings.Contains(joined, "release -r mzb-test backup/data@mzb-test-owned") || strings.Contains(joined, "release -r mzb-test backup/data@mzb-test-external") || !strings.Contains(joined, "destroy -r backup/data") {
		t.Fatalf("replacement calls:\n%s", joined)
	}
}

func TestHoldsAndCleanup(t *testing.T) {
	runner := &fakeRunner{output: map[string]string{
		"holds -H tank/data@mzb-test-new": "tank/data@mzb-test-new\tmzb-test\t1\n",
	}}
	var logs bytes.Buffer
	l := logger{&logs}
	if err := ensureHold(context.Background(), runner, "mzb-test", "tank/data@mzb-test-new", false, "hold-source", l); err != nil {
		t.Fatal(err)
	}
	cleanup(context.Background(), runner, "mzb-test", "tank/data", []snapshot{{Name: "mzb-test-old"}, {Name: "mzb-test-new"}}, "mzb-test-new", false, "cleanup-source", l)
	joined := strings.Join(runner.calls, "\n")
	if strings.Contains(joined, "hold mzb-test tank/data@mzb-test-new") {
		t.Fatal("existing hold was applied twice")
	}
	if !strings.Contains(joined, "release mzb-test tank/data@mzb-test-old") || !strings.Contains(joined, "destroy tank/data@mzb-test-old") || strings.Contains(joined, "destroy tank/data@mzb-test-new") {
		t.Fatalf("cleanup calls:\n%s", joined)
	}
}

func TestEnsureHoldRetriesTransientFailure(t *testing.T) {
	runner := &fakeRunner{fails: map[string]int{"hold mzb-test tank/data@mzb-test-new": 1}}
	if err := ensureHold(context.Background(), runner, "mzb-test", "tank/data@mzb-test-new", false, "hold-source", logger{io.Discard}); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(runner.calls, "\n"); strings.Count(got, "hold mzb-test tank/data@mzb-test-new") != 2 || strings.Count(got, "holds -H tank/data@mzb-test-new") != 2 {
		t.Fatalf("unexpected retry calls:\n%s", got)
	}
}

func TestEnsureHoldAcceptsAmbiguousRetryThatCompleted(t *testing.T) {
	key := "holds -H tank/data@mzb-test-new"
	runner := &fakeRunner{
		fails:        map[string]int{"hold mzb-test tank/data@mzb-test-new": 2},
		outputValues: map[string][]string{key: {"", "", "tank/data@mzb-test-new\tmzb-test\t1\n"}},
	}
	if err := ensureHold(context.Background(), runner, "mzb-test", "tank/data@mzb-test-new", false, "hold-source", logger{io.Discard}); err != nil {
		t.Fatal(err)
	}
}

func TestLoggerPrefixesMultilineAndCommandErrorIsBounded(t *testing.T) {
	var out bytes.Buffer
	logger{&out}.err("send", "first\nsecond")
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 2 || !strings.Contains(lines[0], " ERROR send: first") || !strings.Contains(lines[1], " ERROR send: second") {
		t.Fatalf("logs: %q", out.String())
	}
	b := &limitedBuffer{limit: 4}
	n, _ := b.Write([]byte("abcdefgh"))
	if n != 8 || b.String() != "abcd" || !b.truncated {
		t.Fatalf("limited buffer: n=%d value=%q truncated=%t", n, b.String(), b.truncated)
	}
}

func TestLockContention(t *testing.T) {
	t.Setenv("MODD_ZFS_BACKUP_LOCK_DIR", t.TempDir())
	cfg := Config{Name: "test", Source: Source{Dataset: "tank/data"}, Dest: "backup/data"}
	first, acquired, err := acquireLock(lockName(cfg))
	if err != nil || !acquired {
		t.Fatalf("first lock: %t, %v", acquired, err)
	}
	defer first.Close()
	second, acquired, err := acquireLock(lockName(cfg))
	if err != nil || acquired || second != nil {
		t.Fatalf("second lock: %#v, %t, %v", second, acquired, err)
	}
	var logs bytes.Buffer
	if err := execute(context.Background(), cfg, logger{&logs}); err != nil || !strings.Contains(logs.String(), " INFO skip:") {
		t.Fatalf("contended execute: err=%v logs=%q", err, logs.String())
	}

	other, acquired, err := acquireLock(lockName(Config{Name: "test", Source: Source{Dataset: "tank/other"}, Dest: "backup/other"}))
	if err != nil || !acquired {
		t.Fatalf("different datasets share lock: %t, %v", acquired, err)
	}
	other.Close()
}

func TestLockRejectsInvalidPathAndSymlink(t *testing.T) {
	file := filepath.Join(t.TempDir(), "not-a-directory")
	if err := os.WriteFile(file, nil, 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MODD_ZFS_BACKUP_LOCK_DIR", file)
	if _, _, err := acquireLock("test"); err == nil {
		t.Fatal("regular file accepted as lock directory")
	}
	if err := execute(context.Background(), Config{Name: "test"}, logger{io.Discard}); err == nil {
		t.Fatal("execute ignored lock directory failure")
	}

	dir := t.TempDir()
	t.Setenv("MODD_ZFS_BACKUP_LOCK_DIR", dir)
	if err := os.Symlink(filepath.Join(dir, "target"), filepath.Join(dir, "test.lock")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := acquireLock("test"); err == nil {
		t.Fatal("symlink accepted as lock file")
	}
}

func TestHealthcheckLifecycleAndURLPath(t *testing.T) {
	var requests []string
	oldTransport := http.DefaultTransport
	http.DefaultTransport = roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		var body []byte
		if r.Body != nil {
			body, _ = io.ReadAll(r.Body)
		}
		requests = append(requests, r.Method+" "+r.URL.RequestURI()+" "+string(body))
		return &http.Response{StatusCode: http.StatusNoContent, Status: "204 No Content", Body: io.NopCloser(strings.NewReader(""))}, nil
	})
	t.Cleanup(func() { http.DefaultTransport = oldTransport })
	l := newLogger(io.Discard)
	l.info("test", "backup log")
	for _, suffix := range []string{"start", "", "fail"} {
		if err := pingHealthcheck(context.Background(), "https://example.test/uuid?source=test", suffix, l); err != nil {
			t.Fatal(err)
		}
	}
	if requests[0] != "GET /uuid/start?source=test " || !strings.HasPrefix(requests[1], "POST /uuid?source=test ") || !strings.Contains(requests[1], "INFO test: backup log") || !strings.HasPrefix(requests[2], "POST /uuid/fail?source=test ") || !strings.Contains(requests[2], "INFO test: backup log") {
		t.Fatalf("requests: %#v", requests)
	}
}

func TestHealthcheckFailuresAreWarningsAndFailPingIgnoresCancellation(t *testing.T) {
	oldTransport := http.DefaultTransport
	t.Cleanup(func() { http.DefaultTransport = oldTransport })
	l := logger{io.Discard}

	http.DefaultTransport = roundTripperFunc(func(*http.Request) (*http.Response, error) {
		return nil, errors.New("network unavailable")
	})
	if err := pingHealthcheck(context.Background(), "https://example.test/check", "start", l); err == nil {
		t.Fatal("network failure was ignored")
	}

	http.DefaultTransport = roundTripperFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusServiceUnavailable, Status: "503 Service Unavailable", Body: io.NopCloser(strings.NewReader(""))}, nil
	})
	if err := pingHealthcheck(context.Background(), "https://example.test/check", "", l); err == nil {
		t.Fatal("non-2xx response was ignored")
	}

	var path string
	http.DefaultTransport = roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		path = r.URL.Path
		if r.Context().Err() != nil || r.Body != nil {
			t.Fatalf("failure ping used canceled context or request body")
		}
		return &http.Response{StatusCode: http.StatusNoContent, Status: "204 No Content", Body: io.NopCloser(strings.NewReader(""))}, nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_ = failRun(ctx, Config{Name: "test", HealthcheckURL: "https://example.test/check"}, l, time.Now(), "send", "snap", errors.New("failed"), true)
	if path != "/check/fail" {
		t.Fatalf("failure ping path = %q", path)
	}
}

func TestReplicationFailureStepInBothSourceModes(t *testing.T) {
	for _, remote := range []bool{false, true} {
		for _, failure := range []string{"send", "receive"} {
			t.Run(failure+map[bool]string{false: "-local", true: "-remote"}[remote], func(t *testing.T) {
				dir := t.TempDir()
				zfs := `#!/bin/sh
if [ "$1" = send ]; then
  if [ "$FAILURE" = send ]; then echo 'cannot send snapshot' >&2; exit 7; fi
  exec yes replication-stream
fi
if [ "$1" = receive ]; then
  if [ "$FAILURE" = receive ]; then echo 'cannot receive stream' >&2; exit 8; fi
  cat >/dev/null
fi
`
				ssh := `#!/bin/sh
while [ "$1" != -- ]; do shift; done
shift
shift
shift
exec "$FAKE_ZFS" "$@"
`
				zfsPath := filepath.Join(dir, "zfs")
				if err := os.WriteFile(zfsPath, []byte(zfs), 0700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(dir, "ssh"), []byte(ssh), 0700); err != nil {
					t.Fatal(err)
				}
				t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
				t.Setenv("FAKE_ZFS", zfsPath)
				t.Setenv("FAILURE", failure)
				source := Source{Dataset: "tank/data"}
				if remote {
					source.Remote, source.SSHHost = true, "backup@source"
				}
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				_, _, err := replicate(ctx, Config{Name: "test", Source: source, Dest: "backup/server-a"}, nil, "snap", resumeState{}, 0, false, logger{io.Discard})
				var pipeline *pipelineError
				if !errors.As(err, &pipeline) || pipeline.Primary != failure {
					t.Fatalf("got %v, want %s failure", err, failure)
				}
			})
		}
	}
}

func TestReplicationStartFailuresAreAttributed(t *testing.T) {
	t.Run("receive", func(t *testing.T) {
		t.Setenv("PATH", t.TempDir())
		_, _, err := replicate(context.Background(), Config{Name: "test", Source: Source{Dataset: "tank/data"}, Dest: "backup/data"}, nil, "snap", resumeState{}, 0, false, logger{io.Discard})
		var pipeline *pipelineError
		if !errors.As(err, &pipeline) || pipeline.Primary != "receive" {
			t.Fatalf("got %v, want receive start failure", err)
		}
	})

	t.Run("send", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "zfs"), []byte("#!/bin/sh\n[ \"$1\" = receive ] && exec /usr/bin/cat >/dev/null\n"), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "ssh"), nil, 0600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("PATH", dir)
		cfg := Config{Name: "test", Source: Source{Remote: true, SSHHost: "backup@source", Dataset: "tank/data"}, Dest: "backup/data"}
		_, _, err := replicate(context.Background(), cfg, nil, "snap", resumeState{}, 0, false, logger{io.Discard})
		var pipeline *pipelineError
		if !errors.As(err, &pipeline) || pipeline.Primary != "send" {
			t.Fatalf("got %v, want send start failure", err)
		}
	})
}

func TestRollbackCommand(t *testing.T) {
	for _, message := range []string{
		"cannot receive incremental stream: destination 'backup/data/child' has been modified\nsince most recent snapshot",
		"cannot receive incremental stream: destination backup/data/child has been modified\nsince most recent snapshot",
		"cannot receive incremental stream: most recent snapshot of backup/data/child does not\nmatch incremental source",
	} {
		if got := rollbackCommand(errors.New(message), "backup/data", "mzb-test-old"); got != "zfs rollback -r backup/data/child@mzb-test-old" {
			t.Fatalf("rollback command = %q", got)
		}
	}
	if got := rollbackCommand(errors.New("destination backup/other has been modified"), "backup/data", "mzb-test-old"); got != "" {
		t.Fatalf("foreign destination accepted: %q", got)
	}
}

func TestRemoteSendFailure(t *testing.T) {
	reset := &pipelineError{Send: &commandError{ExitCode: 255}}
	if !remoteSendFailure(reset) || remoteSendFailure(&pipelineError{Send: &commandError{ExitCode: 1}}) {
		t.Fatal("remote send failure classification is incorrect")
	}
}
