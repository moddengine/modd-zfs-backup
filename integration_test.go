//go:build integration

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

const (
	integrationSourcePool = "mzbsource"
	integrationDestPool   = "mzbbackup"
	faultFile             = "/run/modd-zfs-backup-test/fault"
	commandLog            = "/run/modd-zfs-backup-test/commands.log"
	processLog            = "/run/modd-zfs-backup-test/processes.log"
	faultState            = "/run/modd-zfs-backup-test/fault-state"
)

func requireIntegration(t *testing.T) {
	t.Helper()
	if os.Getenv("MZB_INTEGRATION") != "1" {
		t.Skip("set MZB_INTEGRATION=1 inside the disposable ZFS VM")
	}
	if os.Geteuid() != 0 {
		t.Fatal("integration tests must run as root inside the disposable VM")
	}
	t.Setenv("MODD_ZFS_BACKUP_LOCK_DIR", t.TempDir())
	_ = os.Remove(faultFile)
	_ = os.Remove(faultState)
	_ = os.WriteFile(commandLog, nil, 0666)
	_ = os.WriteFile(processLog, nil, 0666)
}

func realZFS(t *testing.T, args ...string) string {
	t.Helper()
	cmd := exec.Command("/usr/sbin/zfs", args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("zfs %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return strings.TrimSpace(string(out))
}

func zfsMayFail(args ...string) {
	_ = exec.Command("/usr/sbin/zfs", args...).Run()
}

func resetDatasets(t *testing.T, name string) (string, string, string) {
	t.Helper()
	if !nameRE.MatchString(name) {
		t.Fatalf("unsafe test dataset name %q", name)
	}
	source, dest := integrationSourcePool+"/"+name, integrationDestPool+"/"+name
	zfsMayFail("destroy", "-r", dest)
	zfsMayFail("destroy", "-r", source)
	mount := filepath.Join("/mnt/mzbsource", name)
	realZFS(t, "create", "-o", "mountpoint="+mount, source)
	t.Cleanup(func() {
		_ = os.Remove(faultFile)
		zfsMayFail("destroy", "-r", dest)
		zfsMayFail("destroy", "-r", source)
	})
	return source, dest, mount
}

func integrationConfig(name, source, dest string, remote bool, healthURL string) Config {
	s := Source{Dataset: source}
	if remote {
		s.Remote, s.SSHHost = true, "mzbsource@127.0.0.1"
	}
	return Config{Name: name, Source: s, Dest: dest, HealthcheckURL: healthURL, SSHRetries: defaultSSHRetries}
}

type healthEvents struct {
	mu     sync.Mutex
	paths  []string
	server *httptest.Server
}

func newHealthEvents(t *testing.T) *healthEvents {
	t.Helper()
	h := &healthEvents{}
	h.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.mu.Lock()
		h.paths = append(h.paths, r.URL.Path)
		h.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(h.server.Close)
	return h
}

func (h *healthEvents) snapshot() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.paths...)
}

func withInterval(t *testing.T, value time.Duration) {
	t.Helper()
	old := minimumInterval
	minimumInterval = value
	t.Cleanup(func() { minimumInterval = old })
}

func matchingSnapshots(t *testing.T, dataset, name string) []snapshot {
	t.Helper()
	snaps, err := listSnapshots(context.Background(), localZFS{}, dataset, name)
	if err != nil {
		t.Fatal(err)
	}
	return snaps
}

func writeData(t *testing.T, mount, name, value string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(mount, name), []byte(value), 0644); err != nil {
		t.Fatal(err)
	}
}

func sourceMode(remote bool) string {
	if remote {
		return "remote"
	}
	return "local"
}

func setFault(t *testing.T, fault string) {
	t.Helper()
	_ = os.Remove(faultState)
	if err := os.WriteFile(faultFile, []byte(fault), 0666); err != nil {
		t.Fatal(err)
	}
}

func clearFault(t *testing.T) {
	t.Helper()
	if err := os.Remove(faultFile); err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	_ = os.Remove(faultState)
}

func assertRecordedProcessesExited(t *testing.T) {
	t.Helper()
	data, err := os.ReadFile(processLog)
	if err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for {
		var alive []string
		for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
			fields := strings.SplitN(line, "|", 2)
			pid, parseErr := strconv.Atoi(fields[0])
			if parseErr == nil && !errors.Is(syscall.Kill(pid, 0), syscall.ESRCH) {
				alive = append(alive, line)
			}
		}
		if len(alive) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("pipeline processes still alive after cancellation: %q", alive)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func assertProtected(t *testing.T, cfg Config) snapshot {
	t.Helper()
	source := matchingSnapshots(t, cfg.Source.Dataset, cfg.Name)
	dest := matchingSnapshots(t, cfg.Dest, cfg.Name)
	if len(source) != 1 || len(dest) != 1 || source[0].GUID != dest[0].GUID {
		t.Fatalf("unexpected snapshots: source=%#v destination=%#v", source, dest)
	}
	tag := "mzb-" + cfg.Name
	for _, path := range []string{cfg.Source.Dataset + "@" + source[0].Name, cfg.Dest + "@" + dest[0].Name} {
		held, err := hasHold(context.Background(), localZFS{}, path, tag)
		if err != nil || !held {
			t.Fatalf("snapshot %s is not protected: held=%t err=%v", path, held, err)
		}
	}
	return source[0]
}

func TestIntegrationFullIncrementalSkipBothModes(t *testing.T) {
	requireIntegration(t)
	for _, remote := range []bool{false, true} {
		mode := sourceMode(remote)
		t.Run(mode, func(t *testing.T) {
			withInterval(t, 0)
			name := "basic-" + mode
			source, dest, mount := resetDatasets(t, name)
			health := newHealthEvents(t)
			cfg := integrationConfig(name, source, dest, remote, health.server.URL+"/check")
			writeData(t, mount, "one", "first")
			if err := execute(context.Background(), cfg, logger{io.Discard}); err != nil {
				t.Fatal(err)
			}
			writeData(t, mount, "two", "second")
			if err := execute(context.Background(), cfg, logger{io.Discard}); err != nil {
				t.Fatal(err)
			}
			last := assertProtected(t, cfg)
			before := len(health.snapshot())
			minimumInterval = 5 * time.Minute
			if err := execute(context.Background(), cfg, logger{io.Discard}); err != nil {
				t.Fatal(err)
			}
			if len(health.snapshot()) != before || matchingSnapshots(t, source, name)[0].GUID != last.GUID {
				t.Fatal("protected young snapshot did not skip quietly")
			}
			commands, _ := os.ReadFile(commandLog)
			log := string(commands)
			if remote {
				if !strings.Contains(log, "ssh|") || !strings.Contains(log, "zfs|remote|snapshot") || strings.Contains(log, "zfs|remote|receive") {
					t.Fatalf("remote routing log:\n%s", log)
				}
			} else if strings.Contains(log, "ssh|") {
				t.Fatalf("local mode invoked SSH:\n%s", log)
			}
		})
	}
}

func TestIntegrationSendFailureAndReceiveResumeBothModes(t *testing.T) {
	requireIntegration(t)
	for _, remote := range []bool{false, true} {
		for _, failure := range []string{"send-fail", "receive-fail"} {
			mode := sourceMode(remote)
			t.Run(mode+"-"+failure, func(t *testing.T) {
				withInterval(t, 5*time.Minute)
				name := strings.ReplaceAll("failure-"+mode+"-"+failure, "-fail", "f")
				source, dest, mount := resetDatasets(t, name)
				health := newHealthEvents(t)
				cfg := integrationConfig(name, source, dest, remote, health.server.URL+"/check")
				writeData(t, mount, "payload", strings.Repeat("data", 1<<16))
				setFault(t, failure)
				if err := execute(context.Background(), cfg, logger{io.Discard}); err == nil {
					t.Fatal("faulted backup succeeded")
				}
				if got := health.snapshot(); len(got) != 2 || !strings.HasSuffix(got[0], "/start") || !strings.HasSuffix(got[1], "/fail") {
					t.Fatalf("failure health events: %#v", got)
				}
				if failure == "receive-fail" {
					token := realZFS(t, "get", "-H", "-o", "value", "receive_resume_token", dest)
					if token == "-" || token == "" {
						t.Fatal("failed resumable receive did not leave a token")
					}
				}
				clearFault(t)
				if err := execute(context.Background(), cfg, logger{io.Discard}); err != nil {
					t.Fatal(err)
				}
				assertProtected(t, cfg)
			})
		}
	}
}

func TestIntegrationGUIDMismatchAndUnownedDestinationBothModes(t *testing.T) {
	requireIntegration(t)
	for _, remote := range []bool{false, true} {
		mode := sourceMode(remote)
		t.Run(mode, func(t *testing.T) {
			name := "mismatch-" + mode
			source, dest, _ := resetDatasets(t, name)
			realZFS(t, "snapshot", source+"@mzb-"+name+"-45abc")
			realZFS(t, "create", dest)
			cfg := integrationConfig(name, source, dest, remote, "")
			cfg.Full = true
			before := len(matchingSnapshots(t, source, name))
			if err := execute(context.Background(), cfg, logger{io.Discard}); err == nil || !strings.Contains(err.Error(), "not owned") {
				t.Fatalf("unowned destination error: %v", err)
			}
			if len(matchingSnapshots(t, source, name)) != before {
				t.Fatal("unowned destination caused a source mutation")
			}
			for prop, value := range ownershipValues(cfg) {
				realZFS(t, "set", prop+"="+value, dest)
			}
			realZFS(t, "snapshot", dest+"@mzb-"+name+"-45abc")
			cfg.Full = false
			if err := execute(context.Background(), cfg, logger{io.Discard}); err == nil || !strings.Contains(err.Error(), "no common snapshot") {
				t.Fatalf("GUID mismatch error: %v", err)
			}
			cfg.Full = true
			realZFS(t, "hold", "external-test", dest+"@mzb-"+name+"-45abc")
			if err := execute(context.Background(), cfg, logger{io.Discard}); err == nil {
				t.Fatal("--full bypassed an external destination hold")
			}
			realZFS(t, "release", "external-test", dest+"@mzb-"+name+"-45abc")
			if err := execute(context.Background(), cfg, logger{io.Discard}); err != nil {
				t.Fatal(err)
			}
			assertProtected(t, cfg)
		})
	}
}

func TestIntegrationRecursiveReplicationAndEncryption(t *testing.T) {
	requireIntegration(t)
	withInterval(t, 0)
	for _, remote := range []bool{false, true} {
		mode := sourceMode(remote)
		t.Run("recursive-"+mode, func(t *testing.T) {
			name := "recursive-" + mode
			source, dest, mount := resetDatasets(t, name)
			realZFS(t, "create", "-o", "mountpoint="+filepath.Join(mount, "child"), source+"/child")
			cfg := integrationConfig(name, source, dest, remote, "")
			cfg.Recursive = true
			writeData(t, filepath.Join(mount, "child"), "one", "child")
			if err := execute(context.Background(), cfg, logger{io.Discard}); err != nil {
				t.Fatal(err)
			}
			realZFS(t, "create", dest+"/destination-only")
			writeData(t, mount, "two", "next")
			if err := execute(context.Background(), cfg, logger{io.Discard}); err != nil {
				t.Fatal(err)
			}
			if _, err := commandOutput(context.Background(), "/usr/sbin/zfs", "list", dest+"/destination-only"); err != nil {
				t.Fatal("recursive replication deleted destination-only child")
			}
		})

		t.Run("encrypted-"+mode, func(t *testing.T) {
			name := "encrypted-" + mode
			source, dest, _ := resetDatasets(t, name+"-parent")
			zfsMayFail("destroy", "-r", source)
			key := filepath.Join(t.TempDir(), "key")
			if err := os.WriteFile(key, []byte("integration-secret\n"), 0600); err != nil {
				t.Fatal(err)
			}
			mount := filepath.Join("/mnt/mzbsource", name)
			realZFS(t, "create", "-o", "mountpoint="+mount, "-o", "encryption=aes-256-gcm", "-o", "keyformat=passphrase", "-o", "keylocation=file://"+key, source)
			writeData(t, mount, "secret", "encrypted payload")
			realZFS(t, "unmount", source)
			realZFS(t, "unload-key", source)
			cfg := integrationConfig(name, source, dest, remote, "")
			if err := execute(context.Background(), cfg, logger{io.Discard}); err != nil {
				t.Fatal(err)
			}
			if got := realZFS(t, "get", "-H", "-o", "value", "encryption", dest); got == "off" {
				t.Fatal("encrypted source was not received raw")
			}
			commands, _ := os.ReadFile(commandLog)
			if !strings.Contains(string(commands), "send -w") {
				t.Fatalf("raw send not observed:\n%s", commands)
			}
		})
	}
}

func TestIntegrationIncompleteRecursiveBaseRequiresFullReplacement(t *testing.T) {
	requireIntegration(t)
	withInterval(t, 0)
	name := "recursive-partial"
	source, dest, mount := resetDatasets(t, name)
	childMount := filepath.Join(mount, "child")
	realZFS(t, "create", "-o", "mountpoint="+childMount, source+"/child")
	cfg := integrationConfig(name, source, dest, false, "")
	cfg.Recursive = true
	writeData(t, childMount, "one", "initial")
	if err := execute(context.Background(), cfg, logger{io.Discard}); err != nil {
		t.Fatal(err)
	}
	old := assertProtected(t, cfg)

	realZFS(t, "release", "mzb-"+name, dest+"/child@"+old.Name)
	realZFS(t, "destroy", "-r", dest+"/child")
	writeData(t, mount, "two", "next")
	if err := execute(context.Background(), cfg, logger{io.Discard}); err == nil || !strings.Contains(err.Error(), "no common snapshot") {
		t.Fatalf("incomplete recursive base was accepted: %v", err)
	}
	if got := assertProtected(t, cfg); got.GUID != old.GUID {
		t.Fatalf("failed backup advanced protected snapshot: %#v", got)
	}

	cfg.Full = true
	if err := execute(context.Background(), cfg, logger{io.Discard}); err != nil {
		t.Fatal(err)
	}
	assertProtected(t, cfg)
}

func TestIntegrationRecursiveFullPreservesOtherBackup(t *testing.T) {
	requireIntegration(t)
	source, dest, _ := resetDatasets(t, "web")
	cfg := integrationConfig("web", source, dest, false, "")
	cfg.Recursive = true
	const other = "@mzb-web-db-45o2x"
	realZFS(t, "snapshot", source+other)
	realZFS(t, "hold", "mzb-web-db", source+other)
	if err := execute(t.Context(), cfg, logger{io.Discard}); err != nil {
		t.Fatal(err)
	}
	assertProtected(t, cfg)
	if realZFS(t, "get", "-H", "-p", "-o", "value", "guid", source+other) != realZFS(t, "get", "-H", "-p", "-o", "value", "guid", dest+other) {
		t.Fatal("unrelated backup snapshot was replaced")
	}
}

func TestIntegrationPreservesUnrelatedReceive(t *testing.T) {
	requireIntegration(t)
	name := "manual-receive"
	source, dest, mount := resetDatasets(t, name)
	cfg := integrationConfig(name, source, dest, false, "")
	cfg.Recursive = true
	realZFS(t, "set", "recordsize=8K", source)
	if err := execute(t.Context(), cfg, logger{io.Discard}); err != nil {
		t.Fatal(err)
	}
	base := assertProtected(t, cfg)
	pending := snapshotName(name, time.Now(), []snapshot{base})
	realZFS(t, "snapshot", source+"@"+pending)
	writeData(t, mount, "manual", strings.Repeat("payload", 1<<17))
	realZFS(t, "snapshot", source+"@manual")
	token := interruptManualReceive(t, source+"@"+base.Name, source+"@manual", dest)
	if err := execute(t.Context(), cfg, logger{io.Discard}); err == nil || !strings.Contains(err.Error(), "outside the incremental retry stream") {
		t.Fatalf("manual receive was not rejected: %v", err)
	}
	if realZFS(t, "get", "-H", "-o", "value", "receive_resume_token", dest) != token {
		t.Fatal("unrelated receive token was changed")
	}
}

func interruptManualReceive(t *testing.T, from, to, dest string) string {
	t.Helper()
	stream, err := exec.Command("/usr/sbin/zfs", "send", "-i", from, to).Output()
	if err != nil || len(stream) <= 65536 {
		t.Fatalf("cannot build manual stream: size=%d err=%v", len(stream), err)
	}
	recv := exec.Command("/usr/sbin/zfs", "receive", "-s", "-u", dest)
	recv.Stdin = bytes.NewReader(stream[:65536])
	if err := recv.Run(); err == nil {
		t.Fatal("truncated receive unexpectedly succeeded")
	}
	token := realZFS(t, "get", "-H", "-o", "value", "receive_resume_token", dest)
	if token == "-" || token == "" {
		t.Fatal("missing manual resume token")
	}
	return token
}

func receiveTestStream(t *testing.T, dest string, args ...string) {
	t.Helper()
	stream, err := exec.Command("/usr/sbin/zfs", append([]string{"send"}, args...)...).Output()
	if err != nil {
		t.Fatalf("send %v: %v", args, err)
	}
	recv := exec.Command("/usr/sbin/zfs", "receive", "-u", dest)
	recv.Stdin = bytes.NewReader(stream)
	if out, err := recv.CombinedOutput(); err != nil {
		t.Fatalf("manual receive into %s: %v %s", dest, err, out)
	}
}

// A veto on one dataset must leave the entire tree untouched.
func assertRecoveryRefused(t *testing.T, cfg Config, resume resumeState, reason string) {
	t.Helper()
	if err := os.WriteFile(commandLog, nil, 0666); err != nil {
		t.Fatal(err)
	}
	err := execute(t.Context(), cfg, logger{io.Discard})
	if err == nil || !strings.Contains(err.Error(), reason) {
		t.Errorf("expected refusal containing %q, got %v", reason, err)
	}
	commands, err := os.ReadFile(commandLog)
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(string(commands), "\n") {
		if strings.HasPrefix(line, "zfs|local|receive ") || strings.HasPrefix(line, "zfs|local|rollback ") || strings.HasPrefix(line, "zfs|local|destroy ") {
			t.Errorf("unexpected destination mutation: %s", line)
		}
	}
	if current, err := destinationResume(t.Context(), localZFS{}, cfg.Dest, true); err != nil || current != resume {
		t.Fatalf("rejected recovery changed the saved receive: %v", err)
	}
	for _, snap := range matchingSnapshots(t, cfg.Source.Dataset, cfg.Name) {
		if strings.Contains(realZFS(t, "holds", "-H", "-r", cfg.Source.Dataset+"@"+snap.Name), "mzb-recovery-") {
			t.Fatal("temporary hold leaked after refusal")
		}
	}
}

func TestIntegrationRecoveryRejectsTokenOnCompletedParent(t *testing.T) {
	requireIntegration(t)
	const name = "complete-parent"
	const earlier = "@autosnap_2026-12-13_03:15:05_hourly"
	const later = "@autosnap_2026-12-13_04:00:05_hourly"
	source, dest, mount := resetDatasets(t, name)
	cfg := integrationConfig(name, source, dest, false, "")
	cfg.Recursive = true
	realZFS(t, "set", "recordsize=8K", source)
	realZFS(t, "create", source+"/child")
	if err := execute(t.Context(), cfg, logger{io.Discard}); err != nil {
		t.Fatal(err)
	}
	base := assertProtected(t, cfg)
	pending := "@" + snapshotName(name, time.Now(), []snapshot{base})
	realZFS(t, "snapshot", source+earlier)
	realZFS(t, "snapshot", "-r", source+pending)
	// Finish the parent only. The incomplete child keeps the older base
	// selected, while a separate stream starts after the parent's target.
	receiveTestStream(t, dest, "-I", source+"@"+base.Name, source+pending)
	realZFS(t, "destroy", source+earlier)
	writeData(t, mount, "manual", strings.Repeat("payload", 1<<17))
	realZFS(t, "snapshot", source+later)
	token := interruptManualReceive(t, source+pending, source+later, dest)
	realZFS(t, "destroy", source+later)
	before := realZFS(t, "list", "-H", "-r", "-p", "-t", "snapshot", "-o", "name,guid", dest)
	assertRecoveryRefused(t, cfg, resumeState{Dest: dest, Token: token}, "target")
	if after := realZFS(t, "list", "-H", "-r", "-p", "-t", "snapshot", "-o", "name,guid", dest); after != before {
		t.Fatal("recovery changed a snapshot on the completed parent or incomplete child")
	}
}

func TestIntegrationPreservesExpiredManualReceive(t *testing.T) {
	requireIntegration(t)
	const name = "manual-expired"
	const earlier = "@autosnap_2026-12-13_03:15:05_hourly"
	const later = "@autosnap_2026-12-13_04:00:05_hourly"
	source, dest, mount := resetDatasets(t, name)
	cfg := integrationConfig(name, source, dest, false, "")
	cfg.Recursive = true
	realZFS(t, "set", "recordsize=8K", source)
	if err := execute(t.Context(), cfg, logger{io.Discard}); err != nil {
		t.Fatal(err)
	}
	base := assertProtected(t, cfg)
	// The manual stream starts inside the backup range but its target
	// was created after the pending backup.
	realZFS(t, "snapshot", source+earlier)
	receiveTestStream(t, dest, "-i", source+"@"+base.Name, source+earlier)
	guid := realZFS(t, "get", "-H", "-p", "-o", "value", "guid", dest+earlier)
	realZFS(t, "snapshot", source+"@"+snapshotName(name, time.Now(), []snapshot{base}))
	writeData(t, mount, "manual", strings.Repeat("payload", 1<<17))
	realZFS(t, "snapshot", source+later)
	token := interruptManualReceive(t, source+earlier, source+later, dest)
	realZFS(t, "destroy", source+later)
	realZFS(t, "destroy", source+earlier)
	if err := execute(t.Context(), cfg, logger{io.Discard}); err == nil || !strings.Contains(err.Error(), "saved source history") {
		t.Fatalf("expected rejection of an unrelated expired hourly receive, got %v", err)
	}
	if realZFS(t, "get", "-H", "-o", "value", "receive_resume_token", dest) != token ||
		realZFS(t, "get", "-H", "-p", "-o", "value", "guid", dest+earlier) != guid {
		t.Fatal("unrelated receive or its only remaining predecessor was changed")
	}
}

func TestIntegrationExpiredRecursiveResume(t *testing.T) {
	testExpiredRecursiveResume(t, "expired-resume", false, false)
}

func TestIntegrationExpiredChildIntermediate(t *testing.T) {
	testExpiredRecursiveResume(t, "expired-child", true, false)
}

func TestIntegrationPrunedParentIntermediate(t *testing.T) {
	testExpiredRecursiveResume(t, "pruned-parent", false, true)
}

func testExpiredRecursiveResume(t *testing.T, name string, expireEarlier, pruneParent bool) {
	requireIntegration(t)
	withInterval(t, 0)
	source, dest, mount := resetDatasets(t, name)
	child := filepath.Join(mount, "whm")
	realZFS(t, "create", "-o", "mountpoint="+child, "-o", "recordsize=8K", source+"/whm")
	cfg := integrationConfig(name, source, dest, true, "")
	cfg.Recursive = true
	ctx := context.Background()
	if err := execute(ctx, cfg, logger{io.Discard}); err != nil {
		t.Fatal(err)
	}
	base := assertProtected(t, cfg)
	realZFS(t, "create", dest+"/archive")
	realZFS(t, "snapshot", dest+"/archive@keep")
	realZFS(t, "snapshot", source+"@retained")
	if pruneParent {
		realZFS(t, "snapshot", source+"/whm@pruned")
	}
	realZFS(t, "snapshot", source+"/whm@between")
	var expired []string
	if expireEarlier {
		expired = []string{"/whm@autosnap_2026-12-13_02:15:05_hourly", "/whm@autosnap_2026-12-13_03:15:05_hourly"}
		for _, earlier := range expired {
			realZFS(t, "snapshot", source+earlier)
		}
	}
	payload := make([]byte, 2<<20)
	if _, err := rand.Read(payload); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(child, "payload"), payload, 0644); err != nil {
		t.Fatal(err)
	}
	const hourly = "@autosnap_2026-12-13_04:00:05_hourly"
	realZFS(t, "snapshot", "-r", source+hourly)
	hourlyGUID := realZFS(t, "get", "-H", "-p", "-o", "value", "guid", source+hourly)
	setFault(t, "receive-fail")
	if err := execute(ctx, cfg, logger{io.Discard}); err == nil {
		t.Fatal("interrupted receive succeeded")
	}
	clearFault(t)
	resume, err := destinationResume(ctx, localZFS{}, dest, true)
	if err != nil || resume.Dest != dest+"/whm" {
		t.Fatalf("expected interrupted child receive, got %q, %v", resume.Dest, err)
	}
	if pruneParent {
		// The parent still has its target and every remaining snapshot
		// can be safely replayed from the source.
		realZFS(t, "destroy", source+"/whm"+hourly)
		realZFS(t, "destroy", dest+"@retained")
		realZFS(t, "destroy", dest+"/whm@pruned")
	} else {
		realZFS(t, "destroy", "-r", source+hourly)
		realZFS(t, "hold", "keep", dest+hourly)
		t.Cleanup(func() { zfsMayFail("release", "keep", dest+hourly) })
		realZFS(t, "bookmark", dest+hourly, dest+"#keep")
	}
	for _, earlier := range expired {
		realZFS(t, "list", dest+earlier)
		realZFS(t, "destroy", source+earlier)
	}
	snaps := matchingSnapshots(t, source, name)
	if len(snaps) != 2 {
		t.Fatalf("expected base and pending snapshot, got %v", snaps)
	}
	target := snaps[1]
	if got := realZFS(t, "get", "-H", "-p", "-o", "value", "guid", dest+"@"+target.Name); got != strconv.FormatUint(target.GUID, 10) {
		t.Fatalf("parent was not fully received: %s", got)
	}
	if got := realZFS(t, "get", "-H", "-p", "-o", "value", "guid", dest+hourly); got != hourlyGUID {
		t.Fatal("expected parent hourly snapshot before recovery")
	}
	if expireEarlier {
		path := resume.Dest + "@" + base.Name
		saved := realZFS(t, "get", "-H", "-s", "local", "-o", "value", hourlyHistoryProp, path)
		if saved == "" || saved == "-" {
			t.Fatal("missing source history after interrupted incremental receive")
		}
		realZFS(t, "set", hourlyHistoryProp+"=stale", path)
		if err := execute(ctx, cfg, logger{io.Discard}); err == nil || !strings.Contains(err.Error(), "saved source history") {
			t.Fatalf("expected rejection of unverified hourlies: %v", err)
		}
		if current, err := destinationResume(ctx, localZFS{}, dest, true); err != nil || current != resume {
			t.Fatalf("unverified retry changed the saved receive: %v", err)
		}
		for _, earlier := range expired {
			realZFS(t, "list", dest+earlier)
		}
		realZFS(t, "set", hourlyHistoryProp+"="+saved, path)
		// Change only the child target GUID. Keep the original under a
		// temporary name so we can prove the unchanged retry still works.
		original := source + "/whm@" + target.Name
		aside := source + "/whm@original"
		realZFS(t, "rename", original, aside)
		realZFS(t, "snapshot", original)
		assertRecoveryRefused(t, cfg, resume, "saved source history")
		for _, earlier := range expired {
			realZFS(t, "list", dest+earlier)
		}
		realZFS(t, "destroy", original)
		realZFS(t, "rename", aside, original)
	}
	if err := os.WriteFile(commandLog, nil, 0666); err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	if err := execute(ctx, cfg, logger{&logs}); err != nil {
		t.Fatalf("restart failed: %v\n%s", err, logs.String())
	}
	commands, err := os.ReadFile(commandLog)
	if err != nil || !strings.Contains(string(commands), "send -R -I "+source+"@"+base.Name+" "+source+"@"+target.Name) || strings.Contains(logs.String(), "SSH command failed") {
		t.Fatalf("expected incremental retry without SSH reconnect: %v\n%s", err, logs.String())
	}
	assertProtected(t, cfg)
	if got := realZFS(t, "get", "-H", "-p", "-o", "value", "guid", dest+hourly); got != hourlyGUID {
		t.Fatal("recovery lost the only remaining copy of the parent hourly snapshot")
	}
	realZFS(t, "list", dest+"/archive@keep")
	realZFS(t, "list", dest+"/whm@between")
	for _, earlier := range expired {
		if exists, err := datasetExists(ctx, localZFS{}, dest+earlier); err != nil || exists {
			t.Fatalf("expired snapshot %s still present or lookup failed: %v", earlier, err)
		}
		if !strings.Contains(logs.String(), "will discard expired hourly snapshot "+dest+earlier) {
			t.Fatalf("missing discard warning for %s", earlier)
		}
	}
	if strings.Contains(string(commands), "rollback -r ") || !strings.Contains(string(commands), "hold mzb-recovery-") {
		t.Fatal("recovery must protect source snapshots and avoid recursive rollback")
	}
	if pruneParent {
		protected := false
		for _, command := range strings.Split(string(commands), "\n") {
			if strings.Contains(command, "hold mzb-recovery-") && strings.Contains(command, source+"/whm@pruned") {
				protected = true
			}
		}
		if !protected || realZFS(t, "get", "-H", "-p", "-o", "value", "guid", dest+"/whm@pruned") != realZFS(t, "get", "-H", "-p", "-o", "value", "guid", source+"/whm@pruned") {
			t.Fatal("missing child intermediate was not protected and restored")
		}
		if !strings.Contains(string(commands), "rollback "+dest+"@"+base.Name) ||
			realZFS(t, "get", "-H", "-p", "-o", "value", "guid", dest+"@retained") != realZFS(t, "get", "-H", "-p", "-o", "value", "guid", source+"@retained") {
			t.Fatal("missing parent intermediate was not restored")
		}
	} else {
		if strings.Contains(string(commands), "rollback "+dest+"@") || strings.Contains(string(commands), "destroy "+dest+"@") {
			t.Fatal("recovery must leave the completed parent intact")
		}
		realZFS(t, "list", "-t", "bookmark", dest+"#keep")
		if !strings.Contains(realZFS(t, "holds", "-H", dest+hourly), "keep") {
			t.Fatal("recovery lost the hold on the completed parent")
		}
	}
	for _, path := range []string{source + "/whm@between", source + "@" + target.Name, source + "/whm@" + target.Name} {
		if strings.Contains(realZFS(t, "holds", "-H", path), "mzb-recovery-") {
			t.Fatalf("temporary hold remains on %s", path)
		}
	}
	if err := verifyReceivedSnapshot(ctx, localZFS{}, localZFS{}, cfg, target); err != nil {
		t.Fatal(err)
	}
}

func TestIntegrationRecoveryPreservesCompletedNewChild(t *testing.T) {
	requireIntegration(t)
	withInterval(t, 0)
	const name = "complete-new-child"
	const hourly = "@autosnap_2026-12-13_03:15:05_hourly"
	source, dest, _ := resetDatasets(t, name)
	cfg := integrationConfig(name, source, dest, true, "")
	cfg.Recursive = true
	ctx := t.Context()
	if err := execute(ctx, cfg, logger{io.Discard}); err != nil {
		t.Fatal(err)
	}
	base := assertProtected(t, cfg)
	pending := "@" + snapshotName(name, time.Now(), []snapshot{base})
	child, replica := source+"/new", dest+"/new"
	realZFS(t, "create", child)
	realZFS(t, "snapshot", child+hourly)
	realZFS(t, "snapshot", "-r", source+pending)
	receiveTestStream(t, replica, child+hourly)
	receiveTestStream(t, replica, "-i", child+hourly, child+pending)
	realZFS(t, "destroy", child+hourly)
	realZFS(t, "create", replica+"/archive")
	realZFS(t, "snapshot", replica+"/archive@keep")
	list := func() string {
		return realZFS(t, "list", "-H", "-r", "-p", "-t", "snapshot", "-o", "name,guid", replica)
	}
	before := list()
	// Model an SSH disconnect between streams, with no token to abort.
	snaps := matchingSnapshots(t, source, name)
	if len(snaps) != 2 {
		t.Fatalf("expected base and pending backup, got %d snapshots", len(snaps))
	}
	var protection recoveryHolds
	defer protection.release()
	if err := resetRecursiveReceive(ctx, localZFS{}, localZFS{}, cfg, &base, snaps[1], &protection, logger{io.Discard}); err != nil {
		t.Fatal(err)
	}
	if list() != before {
		t.Fatal("SSH retry changed the completed child")
	}
	if len(protection.exclude) != 1 || protection.exclude[0] != child {
		t.Fatalf("expected the SSH retry to skip %s, got %v", child, protection.exclude)
	}
	if err := execute(ctx, cfg, logger{io.Discard}); err != nil {
		t.Fatalf("non-forced retry with completed new child failed: %v", err)
	}
	if err := protection.verify(ctx, localZFS{}, dest); err != nil {
		t.Fatal(err)
	}
	protection.release()
	if list() != before {
		t.Fatal("replay changed the completed child or its unrelated descendant")
	}
	commands, err := os.ReadFile(commandLog)
	if err != nil || !strings.Contains(string(commands), "send -R -X "+child+" -I ") {
		t.Fatalf("missing selective resend for %s: %v", child, err)
	}
	assertProtected(t, cfg)
}

func TestIntegrationRecursiveRemoteDisconnectRetries(t *testing.T) {
	requireIntegration(t)
	withInterval(t, 0)
	cases := []struct {
		pattern     string
		retries     int
		wantSuccess bool
	}{
		{"32768,65536", 2, true},
		{"32768,65536,131072", 3, true},
		{"32768,65536,131072,262144", defaultSSHRetries, true},
		{"32768,65536", 1, false},
	}
	for i, tc := range cases {
		t.Run(tc.pattern+"/retries="+strconv.Itoa(tc.retries), func(t *testing.T) {
			name := "disconnect-" + strconv.Itoa(i)
			source, dest, mount := resetDatasets(t, name)
			childMount := filepath.Join(mount, "child")
			realZFS(t, "create", "-o", "mountpoint="+childMount, source+"/child")
			cfg := integrationConfig(name, source, dest, true, "")
			cfg.Recursive = true
			cfg.SSHRetries = tc.retries
			writeData(t, childMount, "initial", "initial sync")
			if err := execute(context.Background(), cfg, logger{io.Discard}); err != nil {
				t.Fatal(err)
			}

			for i := 0; i < 2; i++ {
				writeData(t, childMount, "intermediate", strings.Repeat(strconv.Itoa(i), 512<<10))
				realZFS(t, "snapshot", "-r", source+"@autosnap-intermediate"+strconv.Itoa(i))
			}
			newChildMount := filepath.Join(mount, "new-child")
			realZFS(t, "create", "-o", "mountpoint="+newChildMount, source+"/new-child")
			payload := make([]byte, 2<<20)
			if _, err := rand.Read(payload); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(newChildMount, "payload"), payload, 0644); err != nil {
				t.Fatal(err)
			}

			setFault(t, "ssh-disconnect:"+tc.pattern)
			err := execute(context.Background(), cfg, logger{io.Discard})
			if (err == nil) != tc.wantSuccess {
				t.Fatalf("execute error = %v, want success %t", err, tc.wantSuccess)
			}
			attempts, err := os.ReadFile(faultState)
			wantAttempts := min(strings.Count(tc.pattern, ",")+1, tc.retries+1)
			if err != nil || strings.TrimSpace(string(attempts)) != strconv.Itoa(wantAttempts) {
				t.Fatalf("disconnect pattern was not exhausted: state=%q err=%v", attempts, err)
			}
			if !tc.wantSuccess {
				return
			}
			targets := matchingSnapshots(t, source, name)
			if len(targets) != 1 {
				t.Fatalf("source snapshots after retry: %#v", targets)
			}
			for _, child := range []string{"", "/child", "/new-child"} {
				sourceGUID := realZFS(t, "get", "-H", "-p", "-o", "value", "guid", source+child+"@"+targets[0].Name)
				destGUID := realZFS(t, "get", "-H", "-p", "-o", "value", "guid", dest+child+"@"+targets[0].Name)
				if sourceGUID != destGUID {
					t.Fatalf("%s snapshot GUID differs after retry: source=%s destination=%s", child, sourceGUID, destGUID)
				}
			}
		})
	}
}

func TestIntegrationInterruptionResumesAndReportsFailure(t *testing.T) {
	requireIntegration(t)
	for _, remote := range []bool{false, true} {
		mode := sourceMode(remote)
		t.Run(mode, func(t *testing.T) {
			name := "interruption-" + mode
			source, dest, mount := resetDatasets(t, name)
			f, err := os.Create(filepath.Join(mount, "large"))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := io.CopyN(f, bytes.NewReader(make([]byte, 1<<20)), 1<<20); err != nil {
				t.Fatal(err)
			}
			_ = f.Close()
			health := newHealthEvents(t)
			cfg := integrationConfig(name, source, dest, remote, health.server.URL+"/check")
			setFault(t, "receive-slow")
			if err := os.WriteFile(commandLog, nil, 0666); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(processLog, nil, 0666); err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			done := make(chan error, 1)
			go func() { done <- execute(ctx, cfg, logger{io.Discard}) }()
			deadline := time.Now().Add(10 * time.Second)
			for time.Now().Before(deadline) {
				log, _ := os.ReadFile(commandLog)
				if strings.Contains(string(log), "|receive ") {
					break
				}
				time.Sleep(50 * time.Millisecond)
			}
			cancel()
			if err := <-done; err == nil {
				t.Fatal("interrupted backup succeeded")
			}
			assertRecordedProcessesExited(t)
			if got := health.snapshot(); len(got) < 2 || !strings.HasSuffix(got[len(got)-1], "/fail") {
				t.Fatalf("interruption health events: %#v", got)
			}
			clearFault(t)
			if err := execute(context.Background(), cfg, logger{io.Discard}); err != nil {
				t.Fatal(err)
			}
			assertProtected(t, cfg)
		})
	}
}

func TestIntegrationHoldFailuresReconcileBothModes(t *testing.T) {
	requireIntegration(t)
	withInterval(t, 5*time.Minute)
	for _, remote := range []bool{false, true} {
		for _, fault := range []string{"hold-source-fail", "hold-dest-fail"} {
			mode := sourceMode(remote)
			t.Run(mode+"-"+fault, func(t *testing.T) {
				name := strings.ReplaceAll("hold-"+mode+"-"+fault, "-fail", "f")
				source, dest, mount := resetDatasets(t, name)
				health := newHealthEvents(t)
				cfg := integrationConfig(name, source, dest, remote, health.server.URL+"/check")
				writeData(t, mount, "payload", "protected only after both holds")
				setFault(t, fault)
				if err := execute(context.Background(), cfg, logger{io.Discard}); err == nil {
					t.Fatal("hold failure reported success")
				}
				clearFault(t)
				minimumInterval = 0
				_ = os.WriteFile(commandLog, nil, 0666)
				if err := execute(context.Background(), cfg, logger{io.Discard}); err != nil {
					t.Fatal(err)
				}
				assertProtected(t, cfg)
				commands, _ := os.ReadFile(commandLog)
				if strings.Contains(string(commands), "|send ") || strings.Contains(string(commands), "|receive ") {
					t.Fatalf("hold reconciliation retransmitted data:\n%s", commands)
				}
				if got := health.snapshot(); len(got) != 4 || !strings.HasSuffix(got[1], "/fail") || got[3] != "/check" {
					t.Fatalf("hold recovery health events: %#v", got)
				}
			})
		}
	}
}

func TestIntegrationMutationAndVerificationFailuresBothModes(t *testing.T) {
	requireIntegration(t)
	withInterval(t, 5*time.Minute)
	for _, remote := range []bool{false, true} {
		for _, fault := range []string{"snapshot-fail", "guid-fail", "received-guid-mismatch"} {
			mode := sourceMode(remote)
			t.Run(mode+"-"+fault, func(t *testing.T) {
				name := strings.ReplaceAll("mutation-"+mode+"-"+fault, "-fail", "f")
				source, dest, mount := resetDatasets(t, name)
				health := newHealthEvents(t)
				cfg := integrationConfig(name, source, dest, remote, health.server.URL+"/check")
				writeData(t, mount, "payload", fault)
				setFault(t, fault)
				if err := execute(context.Background(), cfg, logger{io.Discard}); err == nil {
					t.Fatal("injected mutation failure reported success")
				}
				if fault == "snapshot-fail" && len(matchingSnapshots(t, source, name)) != 0 {
					t.Fatal("failed snapshot creation left an application snapshot")
				}
				clearFault(t)
				if err := execute(context.Background(), cfg, logger{io.Discard}); err != nil {
					t.Fatal(err)
				}
				assertProtected(t, cfg)
				if got := health.snapshot(); len(got) != 4 || !strings.HasSuffix(got[1], "/fail") || got[3] != "/check" {
					t.Fatalf("mutation recovery health events: %#v", got)
				}
			})
		}
	}
}

func TestIntegrationForeignHoldDoesNotEndangerNewSnapshot(t *testing.T) {
	requireIntegration(t)
	withInterval(t, 0)
	for _, remote := range []bool{false, true} {
		mode := sourceMode(remote)
		t.Run(mode, func(t *testing.T) {
			name := "foreign-hold-" + mode
			source, dest, mount := resetDatasets(t, name)
			cfg := integrationConfig(name, source, dest, remote, "")
			writeData(t, mount, "one", "first")
			if err := execute(context.Background(), cfg, logger{io.Discard}); err != nil {
				t.Fatal(err)
			}
			old := assertProtected(t, cfg)
			time.Sleep(time.Second)
			realZFS(t, "hold", "external-test", dest+"@"+old.Name)
			writeData(t, mount, "two", "second")
			var logs bytes.Buffer
			if err := execute(context.Background(), cfg, logger{&logs}); err != nil {
				t.Fatal(err)
			}
			if len(matchingSnapshots(t, source, name)) != 1 || len(matchingSnapshots(t, dest, name)) != 2 {
				t.Fatal("foreign hold did not preserve only the obstructed destination snapshot")
			}
			if !strings.Contains(logs.String(), " WARN cleanup-dest:") {
				t.Fatalf("cleanup obstruction was not logged:\n%s", logs.String())
			}
			realZFS(t, "release", "external-test", dest+"@"+old.Name)
			writeData(t, mount, "three", "third")
			if err := execute(context.Background(), cfg, logger{io.Discard}); err != nil {
				t.Fatal(err)
			}
			assertProtected(t, cfg)
		})
	}
}

func TestIntegrationDivergenceAndMissedIntervalsBothModes(t *testing.T) {
	requireIntegration(t)
	withInterval(t, 0)
	for _, remote := range []bool{false, true} {
		mode := sourceMode(remote)
		t.Run(mode, func(t *testing.T) {
			name := "recovery-" + mode
			source, dest, mount := resetDatasets(t, name)
			cfg := integrationConfig(name, source, dest, remote, "")
			writeData(t, mount, "initial", "base")
			if err := execute(context.Background(), cfg, logger{io.Discard}); err != nil {
				t.Fatal(err)
			}
			realZFS(t, "snapshot", dest+"@manual-newer")
			before := len(matchingSnapshots(t, source, name))
			if err := execute(context.Background(), cfg, logger{io.Discard}); err == nil || !strings.Contains(err.Error(), "newer or unexpected snapshot") {
				t.Fatalf("destination divergence was not rejected: %v", err)
			}
			if len(matchingSnapshots(t, source, name)) != before {
				t.Fatal("destination divergence mutated the source")
			}
			realZFS(t, "destroy", dest+"@manual-newer")
			for i := 0; i < 3; i++ {
				writeData(t, mount, "missed", strings.Repeat("x", i+1))
				realZFS(t, "snapshot", source+"@mzb-"+name+"-missed"+string(rune('a'+i)))
				time.Sleep(time.Second)
			}
			_ = os.WriteFile(commandLog, nil, 0666)
			if err := execute(context.Background(), cfg, logger{io.Discard}); err != nil {
				t.Fatal(err)
			}
			sourceSnaps := matchingSnapshots(t, source, name)
			destSnaps := matchingSnapshots(t, dest, name)
			wantNames := []string{"mzb-" + name + "-misseda", "mzb-" + name + "-missedb", "mzb-" + name + "-missedc"}
			if len(sourceSnaps) != 1 || sourceSnaps[0].Name != wantNames[2] || len(destSnaps) != len(wantNames) {
				t.Fatalf("unexpected recovered snapshots: source=%#v destination=%#v", sourceSnaps, destSnaps)
			}
			for i, want := range wantNames {
				if destSnaps[i].Name != want {
					t.Fatalf("destination snapshot %d = %s, want %s", i, destSnaps[i].Name, want)
				}
			}
			if sourceSnaps[0].GUID != destSnaps[2].GUID {
				t.Fatal("newest recovered snapshot GUID differs between source and destination")
			}
			for _, path := range []string{source + "@" + wantNames[2], dest + "@" + wantNames[2]} {
				held, err := hasHold(context.Background(), localZFS{}, path, "mzb-"+name)
				if err != nil || !held {
					t.Fatalf("snapshot %s is not protected: held=%t err=%v", path, held, err)
				}
			}
			commands, _ := os.ReadFile(commandLog)
			if !strings.Contains(string(commands), "send -I ") {
				t.Fatalf("missed-interval recovery did not include intermediate snapshots:\n%s", commands)
			}
		})
	}
}

func TestIntegrationExecuteDiscoveryFailures(t *testing.T) {
	requireIntegration(t)
	for _, fault := range []string{"source-exists-fail", "encryption-fail", "source-snapshots-fail", "dest-exists-fail"} {
		t.Run(fault, func(t *testing.T) {
			name := strings.ReplaceAll("discovery-"+fault, "-fail", "f")
			source, dest, _ := resetDatasets(t, name)
			health := newHealthEvents(t)
			setFault(t, fault)
			if err := execute(context.Background(), integrationConfig(name, source, dest, false, health.server.URL+"/check"), logger{io.Discard}); err == nil {
				t.Fatal("discovery fault reported success")
			}
			if got := health.snapshot(); len(got) != 2 || !strings.HasSuffix(got[0], "/start") || !strings.HasSuffix(got[1], "/fail") {
				t.Fatalf("discovery failure health events: %#v", got)
			}
		})
	}

	t.Run("source-missing", func(t *testing.T) {
		name := "source-missing"
		source, dest, _ := resetDatasets(t, name)
		if err := execute(context.Background(), integrationConfig(name, source+"/missing", dest, false, ""), logger{io.Discard}); err == nil {
			t.Fatal("missing source reported success")
		}
	})

	t.Run("destination-parent-missing", func(t *testing.T) {
		name := "parent-missing"
		source, _, _ := resetDatasets(t, name)
		if err := execute(context.Background(), integrationConfig(name, source, "missingpool/backup", false, ""), logger{io.Discard}); err == nil {
			t.Fatal("missing destination parent reported success")
		}
	})

	t.Run("future-source-snapshot", func(t *testing.T) {
		name := "future-snapshot"
		source, dest, _ := resetDatasets(t, name)
		realZFS(t, "snapshot", source+"@mzb-"+name+"-future")
		setFault(t, "source-snapshot-future")
		if err := execute(context.Background(), integrationConfig(name, source, dest, false, ""), logger{io.Discard}); err == nil || !strings.Contains(err.Error(), "in the future") {
			t.Fatalf("future snapshot error: %v", err)
		}
	})
}

func TestIntegrationExecuteDestinationStateFailures(t *testing.T) {
	requireIntegration(t)
	withInterval(t, 5*time.Minute)
	for _, fault := range []string{"destination-token-fail", "dest-snapshots-fail", "dest-root-snapshots-fail", "dest-root-snapshots-empty", "holds-source-fail", "holds-dest-fail"} {
		t.Run(fault, func(t *testing.T) {
			name := strings.ReplaceAll("state-"+fault, "-fail", "f")
			source, dest, mount := resetDatasets(t, name)
			cfg := integrationConfig(name, source, dest, false, "")
			writeData(t, mount, "payload", fault)
			if err := execute(context.Background(), cfg, logger{io.Discard}); err != nil {
				t.Fatal(err)
			}
			before := assertProtected(t, cfg)
			setFault(t, fault)
			if err := execute(context.Background(), cfg, logger{io.Discard}); err == nil {
				t.Fatal("destination-state fault reported success")
			}
			clearFault(t)
			if after := assertProtected(t, cfg); after.GUID != before.GUID {
				t.Fatal("destination-state failure advanced the protected snapshot")
			}
		})
	}

	t.Run("destination-properties", func(t *testing.T) {
		name := "destination-properties"
		source, dest, mount := resetDatasets(t, name)
		cfg := integrationConfig(name, source, dest, false, "")
		writeData(t, mount, "payload", "properties")
		setFault(t, "destination-set-fail")
		if err := execute(context.Background(), cfg, logger{io.Discard}); err == nil {
			t.Fatal("destination property failure reported success")
		}
		clearFault(t)
		if err := execute(context.Background(), cfg, logger{io.Discard}); err != nil {
			t.Fatal(err)
		}
		assertProtected(t, cfg)
	})
}

func TestIntegrationExecuteProgressAndResumeEdges(t *testing.T) {
	requireIntegration(t)
	withInterval(t, 5*time.Minute)

	t.Run("full-estimate", func(t *testing.T) {
		name := "progress-full"
		source, dest, mount := resetDatasets(t, name)
		cfg := integrationConfig(name, source, dest, false, "")
		cfg.Progress = true
		writeData(t, mount, "payload", "estimate")
		if err := execute(context.Background(), cfg, logger{io.Discard}); err != nil {
			t.Fatal(err)
		}
		commands, _ := os.ReadFile(commandLog)
		if !strings.Contains(string(commands), "send -nP") {
			t.Fatalf("send estimate not observed:\n%s", commands)
		}
	})

	t.Run("estimate-failure-falls-back", func(t *testing.T) {
		name := "progress-fallback"
		source, dest, mount := resetDatasets(t, name)
		cfg := integrationConfig(name, source, dest, false, "")
		cfg.Progress = true
		writeData(t, mount, "payload", "fallback")
		setFault(t, "send-estimate-fail")
		var logs bytes.Buffer
		if err := execute(context.Background(), cfg, logger{&logs}); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(logs.String(), " WARN send-estimate:") {
			t.Fatalf("estimate failure was not logged:\n%s", logs.String())
		}
	})

	t.Run("resume-validation-and-estimate", func(t *testing.T) {
		name := "progress-resume"
		source, dest, mount := resetDatasets(t, name)
		cfg := integrationConfig(name, source, dest, false, "")
		writeData(t, mount, "payload", strings.Repeat("resume", 1<<16))
		setFault(t, "receive-fail")
		if err := execute(context.Background(), cfg, logger{io.Discard}); err == nil {
			t.Fatal("receive fault reported success")
		}
		setFault(t, "resume-token-wrong")
		if err := execute(context.Background(), cfg, logger{io.Discard}); err == nil || !strings.Contains(err.Error(), "not this backup") {
			t.Fatalf("wrong resume token error: %v", err)
		}
		setFault(t, "resume-size-zero")
		cfg.Progress = true
		if err := execute(context.Background(), cfg, logger{io.Discard}); err != nil {
			t.Fatal(err)
		}
		assertProtected(t, cfg)
	})
}

func TestIntegrationExecutePostCleanupAndHealthcheckEdges(t *testing.T) {
	requireIntegration(t)
	withInterval(t, 0)

	t.Run("canceled-during-cleanup", func(t *testing.T) {
		name := "cleanup-cancel"
		source, dest, mount := resetDatasets(t, name)
		cfg := integrationConfig(name, source, dest, false, "")
		writeData(t, mount, "one", "first")
		if err := execute(context.Background(), cfg, logger{io.Discard}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		writeData(t, mount, "two", "second")
		setFault(t, "cleanup-slow")
		_ = os.WriteFile(commandLog, nil, 0666)
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- execute(ctx, cfg, logger{io.Discard}) }()
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			log, _ := os.ReadFile(commandLog)
			if strings.Contains(string(log), "|release ") {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("cleanup cancellation error: %v", err)
		}
	})

	t.Run("healthcheck-non-2xx", func(t *testing.T) {
		name := "health-warning"
		source, dest, mount := resetDatasets(t, name)
		var requests int
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			requests++
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		defer server.Close()
		writeData(t, mount, "payload", "health")
		var logs bytes.Buffer
		if err := execute(context.Background(), integrationConfig(name, source, dest, false, server.URL+"/check"), logger{&logs}); err != nil {
			t.Fatal(err)
		}
		if requests != 2 || !strings.Contains(logs.String(), " WARN healthcheck:") {
			t.Fatalf("healthcheck warnings: requests=%d logs=%q", requests, logs.String())
		}
	})
}

func TestIntegrationRemoteDestinationRejectedBeforeCommands(t *testing.T) {
	requireIntegration(t)
	binary := os.Getenv("MZB_BINARY")
	if binary == "" {
		t.Skip("MZB_BINARY is set by the VM harness")
	}
	_ = os.WriteFile(commandLog, nil, 0666)
	cmd := exec.Command(binary, "--name", "reject", "--source", integrationSourcePool+"/data", "--dest", "user@host:tank/data")
	if err := cmd.Run(); err == nil {
		t.Fatal("remote destination was accepted")
	}
	if log, _ := os.ReadFile(commandLog); len(log) != 0 {
		t.Fatalf("validation invoked external commands:\n%s", log)
	}
}

func TestIntegrationCLIOptions(t *testing.T) {
	requireIntegration(t)
	binary := os.Getenv("MZB_BINARY")
	if binary == "" {
		t.Skip("MZB_BINARY is set by the VM harness")
	}
	help := exec.Command(binary, "--help")
	out, err := help.CombinedOutput()
	if err != nil || !strings.Contains(string(out), "--full") || !strings.Contains(string(out), "--ssh-key") {
		t.Fatalf("CLI help does not expose --full and --ssh-key: err=%v\n%s", err, out)
	}
	if out, err := exec.Command(binary, "--version").CombinedOutput(); err != nil || string(out) != "modd-zfs-backup dev\n" {
		t.Fatalf("CLI --version failed: err=%v output=%q", err, out)
	}
	if err := exec.Command(binary, "-h").Run(); err == nil {
		t.Fatal("CLI accepted single-dash help")
	}

	name := "cli-full"
	source, dest, mount := resetDatasets(t, name)
	writeData(t, mount, "payload", "full replacement through public CLI")
	realZFS(t, "snapshot", source+"@mzb-"+name+"-45abc")
	realZFS(t, "create", dest)
	cfg := integrationConfig(name, source, dest, false, "")
	cfg.Full = true
	for prop, value := range ownershipValues(cfg) {
		realZFS(t, "set", prop+"="+value, dest)
	}
	realZFS(t, "snapshot", dest+"@mzb-"+name+"-45abc")
	cmd := exec.Command(binary, "--name", name, "--source", source, "--dest", dest, "--full", "--skip-intermediate")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("CLI --full failed: %v\n%s", err, out)
	}
	assertProtected(t, cfg)

	name = "cli-ssh-key"
	source, dest, mount = resetDatasets(t, name)
	writeData(t, mount, "payload", "explicit SSH identity through public CLI")
	cmd = exec.Command(binary, "--name", name, "--source", "mzbsource@127.0.0.1:"+source, "--dest", dest, "--ssh-key", "/root/.ssh/id_ed25519")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("CLI --ssh-key failed: %v\n%s", err, out)
	}
	assertProtected(t, integrationConfig(name, source, dest, true, ""))
}
