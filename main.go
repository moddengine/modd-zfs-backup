package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const (
	clockSkewLimit      = 30 * time.Second
	stderrLimit         = 64 << 10
	healthcheckLogLimit = 100_000
	defaultSSHRetries   = 10
	ownerNameProp       = "com.modd:backup-name"
	ownerSourceProp     = "com.modd:backup-source"
	ownerRecurProp      = "com.modd:backup-recursive"
)

var minimumInterval = 5 * time.Minute
var sshRetryBase = time.Second
var version = "dev"

var (
	nameRE        = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]*$`)
	datasetPartRE = regexp.MustCompile(`^[A-Za-z0-9_.:%-]+$`)
	sshSourceRE   = regexp.MustCompile(`^([A-Za-z0-9][A-Za-z0-9._-]*)@([A-Za-z0-9][A-Za-z0-9._-]*):(.*)$`)
)

type Source struct {
	Remote      bool
	SSHHost     string
	Dataset     string
	controlPath string
}

type Config struct {
	Name, Dest, HealthcheckURL, SSHKey          string
	Source                                      Source
	Recursive, Progress, Full, SkipIntermediate bool
	SSHRetries                                  int
}

type ZFSRunner interface {
	Run(context.Context, ...string) error
	Output(context.Context, ...string) ([]byte, error)
}

type localZFS struct{}

func (localZFS) Run(ctx context.Context, args ...string) error {
	return runCommand(ctx, "zfs", args...)
}

func (localZFS) Output(ctx context.Context, args ...string) ([]byte, error) {
	return commandOutput(ctx, "zfs", args...)
}

type remoteZFS struct {
	host, identity, controlPath string
	l                           logger
}

func (r remoteZFS) Run(ctx context.Context, args ...string) error {
	return runCommand(ctx, "ssh", remoteArgs(r.host, r.identity, r.controlPath, args...)...)
}

func (r remoteZFS) Output(ctx context.Context, args ...string) ([]byte, error) {
	out, err := commandOutput(ctx, "ssh", remoteArgs(r.host, r.identity, r.controlPath, args...)...)
	if !sshFailure(err) || ctx.Err() != nil || expiredResumeTarget(err) != "" {
		return out, err
	}
	r.l.warn("source", "SSH command failed; checking control connection before retry: %v", err)
	if reconnectErr := r.reconnect(ctx); reconnectErr != nil {
		return nil, errors.Join(err, reconnectErr)
	}
	out, retryErr := commandOutput(ctx, "ssh", remoteArgs(r.host, r.identity, r.controlPath, args...)...)
	if retryErr != nil {
		return nil, retryErr
	}
	return out, nil
}

func (r remoteZFS) start(ctx context.Context) error {
	var err error
	for attempt := 1; attempt <= 4; attempt++ {
		if err = runCommand(ctx, "ssh", masterArgs(r.host, r.identity, r.controlPath)...); err == nil {
			return nil
		}
		if !sshFailure(err) || ctx.Err() != nil {
			return err
		}
		alive, checkErr := r.checkMaster(ctx)
		if checkErr != nil {
			return errors.Join(err, checkErr)
		}
		if alive {
			return nil
		}
		if attempt == 4 {
			return err
		}
		delay := sshRetryBase << (attempt - 1)
		if delay > 0 {
			delay += time.Duration(rand.Int64N(int64(delay)))
		}
		r.l.warn("source", "SSH connection attempt %d/4 failed; retrying in %s: %v", attempt, delay.Round(time.Millisecond), err)
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return err
}

func (r remoteZFS) reconnect(ctx context.Context) error {
	alive, err := r.checkMaster(ctx)
	if err != nil {
		return err
	}
	if alive {
		return nil
	}
	return r.start(ctx)
}

func (r remoteZFS) checkMaster(ctx context.Context) (bool, error) {
	if _, err := os.Lstat(r.controlPath); errors.Is(err, os.ErrNotExist) {
		return false, nil
	} else if err != nil {
		return false, fmt.Errorf("inspect SSH control socket: %w", err)
	}
	if err := runCommand(ctx, "ssh", "-o", "BatchMode=yes", "-o", "ControlPath="+r.controlPath, "-O", "check", "--", r.host); err == nil {
		return true, nil
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := os.Remove(r.controlPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, fmt.Errorf("remove stale SSH control socket: %w", err)
	}
	return false, nil
}

type snapshot struct {
	Name  string
	GUID  uint64
	When  time.Time
	GUIDs map[string]uint64
}

type runMode string

const (
	modeFull        runMode = "full"
	modeIncremental runMode = "incremental"
	modeResume      runMode = "resume"
	modeRetry       runMode = "retry"
	modeReconcile   runMode = "reconcile"
)

type logger struct{ out io.Writer }

type logWriter struct {
	out  io.Writer
	logs limitedBuffer
}

func newLogger(out io.Writer) logger {
	return logger{&logWriter{out: out, logs: limitedBuffer{limit: healthcheckLogLimit}}}
}

func (w *logWriter) Write(p []byte) (int, error) {
	_, _ = w.logs.Write(p)
	return w.out.Write(p)
}

func (l logger) captured() string {
	if out, ok := l.out.(*logWriter); ok {
		return out.logs.String()
	}
	return ""
}

func (l logger) log(level, step, format string, args ...any) {
	message := strings.ReplaceAll(fmt.Sprintf(format, args...), "\r", "")
	for _, line := range strings.Split(message, "\n") {
		fmt.Fprintf(l.out, "%s %s %s: %s\n", time.Now().Format(time.RFC3339), level, step, line)
	}
}
func (l logger) info(step, format string, args ...any) { l.log("INFO", step, format, args...) }
func (l logger) warn(step, format string, args ...any) { l.log("WARN", step, format, args...) }
func (l logger) err(step, format string, args ...any)  { l.log("ERROR", step, format, args...) }

func main() {
	cfg, rawSource, showVersion, err := parseCLI(os.Args[0], os.Args[1:], os.Stderr)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		os.Exit(2)
	}
	if showVersion {
		fmt.Printf("modd-zfs-backup %s\n", version)
		return
	}

	l := newLogger(os.Stderr)
	l.info("startup", "modd-zfs-backup starting")
	source, err := parseSource(rawSource)
	if err == nil {
		cfg.Source = source
		err = validateConfig(cfg)
	}
	if err != nil {
		l.err("config", "%v", err)
		os.Exit(2)
	}
	l.info("config", "backup name=%s", cfg.Name)
	l.info("config", "source=%s", formatSource(cfg.Source))
	l.info("config", "destination=%s", cfg.Dest)
	l.info("config", "full=%t", cfg.Full)
	l.info("config", "recursive=%t", cfg.Recursive)
	l.info("config", "skip-intermediate=%t", cfg.SkipIntermediate)
	l.info("config", "ssh-retries=%d", cfg.SSHRetries)

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := execute(ctx, cfg, l); err != nil {
		os.Exit(1)
	}
}

func parseCLI(name string, args []string, output io.Writer) (Config, string, bool, error) {
	var rawSource string
	cfg := Config{SSHRetries: defaultSSHRetries}
	var showVersion bool
	flags := flag.NewFlagSet(name, flag.ContinueOnError)
	flags.SetOutput(output)
	flags.StringVar(&cfg.Name, "name", "", "backup name")
	flags.StringVar(&rawSource, "source", "", "local dataset or user@host:dataset")
	flags.StringVar(&cfg.Dest, "dest", "", "local destination dataset")
	flags.StringVar(&cfg.HealthcheckURL, "healthcheck-url", "", "Healthchecks.io ping URL")
	flags.StringVar(&cfg.SSHKey, "ssh-key", "", "SSH private key for a remote source")
	flags.IntVar(&cfg.SSHRetries, "ssh-retries", defaultSSHRetries, "maximum recursive send retries after an SSH disconnect")
	flags.BoolVar(&cfg.Full, "full", false, "replace an owned destination when no common snapshot exists")
	flags.BoolVar(&cfg.Recursive, "recursive", false, "replicate descendant datasets")
	flags.BoolVar(&cfg.SkipIntermediate, "skip-intermediate", false, "exclude intermediate snapshots from incremental sends")
	flags.BoolVar(&cfg.Progress, "progress", false, "show interactive transfer progress")
	flags.BoolVar(&showVersion, "version", false, "show version")
	flags.Usage = func() {
		fmt.Fprintf(output, "Usage of %s:\n", name)
		var defaults bytes.Buffer
		flags.SetOutput(&defaults)
		flags.PrintDefaults()
		flags.SetOutput(output)
		fmt.Fprint(output, strings.ReplaceAll(defaults.String(), "  -", "  --"))
	}
	if err := requireDoubleDash(flags, args); err != nil {
		fmt.Fprintln(output, err)
		flags.Usage()
		return Config{}, "", false, err
	}
	if err := flags.Parse(args); err != nil {
		return Config{}, "", false, err
	}
	return cfg, rawSource, showVersion, nil
}

func requireDoubleDash(flags *flag.FlagSet, args []string) error {
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" || !strings.HasPrefix(arg, "-") {
			break
		}
		if !strings.HasPrefix(arg, "--") {
			return fmt.Errorf("single-dash options are not supported: %s", arg)
		}
		name, _, hasValue := strings.Cut(strings.TrimPrefix(arg, "--"), "=")
		option := flags.Lookup(name)
		if option == nil || hasValue {
			continue
		}
		boolOption, ok := option.Value.(interface{ IsBoolFlag() bool })
		if !ok || !boolOption.IsBoolFlag() {
			i++
		}
	}
	return nil
}

func parseSource(s string) (Source, error) {
	if s == "" {
		return Source{}, errors.New("--source is required")
	}
	if match := sshSourceRE.FindStringSubmatch(s); match != nil {
		if err := validateDataset(match[3]); err != nil {
			return Source{}, fmt.Errorf("invalid source dataset: %w", err)
		}
		return Source{Remote: true, SSHHost: match[1] + "@" + match[2], Dataset: match[3]}, nil
	}
	if strings.Contains(s, "@") {
		return Source{}, fmt.Errorf("invalid remote source %q (expected user@host:dataset)", s)
	}
	if err := validateDataset(s); err != nil {
		return Source{}, fmt.Errorf("invalid source dataset: %w", err)
	}
	return Source{Dataset: s}, nil
}

func validateDataset(s string) error {
	if s == "" || len(s) > 255 || strings.ContainsAny(s, "@# 	\r\n") {
		return fmt.Errorf("invalid dataset %q", s)
	}
	parts := strings.Split(s, "/")
	if len(parts) == 0 || parts[0] == "" || parts[0][0] < 'A' || (parts[0][0] > 'Z' && parts[0][0] < 'a') || parts[0][0] > 'z' {
		return fmt.Errorf("invalid dataset %q", s)
	}
	for _, part := range parts {
		if !datasetPartRE.MatchString(part) || part == "." || part == ".." {
			return fmt.Errorf("invalid dataset %q", s)
		}
	}
	return nil
}

func validateConfig(c Config) error {
	if c.Name == "" {
		return errors.New("--name is required")
	}
	if !nameRE.MatchString(c.Name) {
		return errors.New("--name may contain only letters, numbers, '.', '_' and '-'")
	}
	if c.Source.Dataset == "" {
		return errors.New("--source is required")
	}
	if c.Dest == "" {
		return errors.New("--dest is required")
	}
	if sshSourceRE.MatchString(c.Dest) {
		return errors.New("--dest must be a local ZFS dataset; remote destinations are unsupported")
	}
	if err := validateDataset(c.Dest); err != nil {
		return fmt.Errorf("invalid destination dataset: %w", err)
	}
	if len(c.Source.Dataset+"@mzb-"+c.Name+"-"+strings.Repeat("9", 20)) > 255 || len(c.Dest+"@mzb-"+c.Name+"-"+strings.Repeat("9", 20)) > 255 {
		return errors.New("--name is too long for the source or destination snapshot path")
	}
	if !c.Source.Remote && c.Source.Dataset == c.Dest {
		return errors.New("source and destination must differ")
	}
	if c.SSHKey != "" && !c.Source.Remote {
		return errors.New("--ssh-key requires a remote --source")
	}
	if c.SSHRetries < 0 {
		return errors.New("--ssh-retries must not be negative")
	}
	if !c.Source.Remote && c.Recursive && strings.HasPrefix(c.Dest, c.Source.Dataset+"/") {
		return errors.New("recursive destination must not be beneath the source dataset")
	}
	if c.HealthcheckURL != "" {
		u, err := url.ParseRequestURI(c.HealthcheckURL)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
			return errors.New("--healthcheck-url must be an HTTP or HTTPS URL without credentials")
		}
	}
	return nil
}

func formatSource(s Source) string {
	if s.Remote {
		return s.SSHHost + ":" + s.Dataset
	}
	return s.Dataset
}

func execute(ctx context.Context, cfg Config, l logger) error {
	started := time.Now()
	lock, acquired, err := acquireLock(lockName(cfg))
	if err != nil {
		return finishFailure(cfg, l, started, "lock", "", err)
	}
	if !acquired {
		l.info("skip", "backup %s is already running", cfg.Name)
		return nil
	}
	defer lock.Close()
	l.info("lock", "acquired backup lock")

	sourceRunner := ZFSRunner(localZFS{})
	if cfg.Source.Remote {
		controlDir, err := os.MkdirTemp("", "modd-zfs-backup-ssh-")
		if err != nil {
			startHealthcheck(ctx, cfg, l)
			return failRun(ctx, cfg, l, started, "source", "", fmt.Errorf("create SSH control directory: %w", err), true)
		}
		cfg.Source.controlPath = filepath.Join(controlDir, "control")
		defer func() {
			closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = newCommand(closeCtx, "ssh", "-o", "BatchMode=yes", "-o", "ControlPath="+cfg.Source.controlPath, "-O", "exit", "--", cfg.Source.SSHHost).Run()
			_ = os.RemoveAll(controlDir)
		}()
		remote := remoteZFS{host: cfg.Source.SSHHost, identity: cfg.SSHKey, controlPath: cfg.Source.controlPath, l: l}
		l.info("source", "connecting to %s", cfg.Source.SSHHost)
		if err := remote.start(ctx); err != nil {
			startHealthcheck(ctx, cfg, l)
			return failRun(ctx, cfg, l, started, "source", "", err, true)
		}
		sourceRunner = remote
	}
	if err := requireDataset(ctx, sourceRunner, cfg.Source.Dataset); err != nil {
		startHealthcheck(ctx, cfg, l)
		return failRun(ctx, cfg, l, started, "source", "", err, true)
	}
	l.info("source", "dataset %s found", cfg.Source.Dataset)
	raw, err := encryptedSource(ctx, sourceRunner, cfg.Source.Dataset)
	if err != nil {
		startHealthcheck(ctx, cfg, l)
		return failRun(ctx, cfg, l, started, "source", "", fmt.Errorf("check encryption: %w", err), true)
	}
	if raw {
		l.info("source", "encrypted source detected; using raw sends")
	}

	l.info("snapshots-source", "discovering source snapshots")
	sourceSnaps, err := listSnapshots(ctx, sourceRunner, cfg.Source.Dataset, cfg.Name)
	if err != nil {
		startHealthcheck(ctx, cfg, l)
		return failRun(ctx, cfg, l, started, "snapshots-source", "", err, true)
	}
	l.info("snapshots-source", "found %d matching source snapshots", len(sourceSnaps))
	if len(sourceSnaps) > 0 && sourceSnaps[len(sourceSnaps)-1].When.After(time.Now().Add(clockSkewLimit)) {
		startHealthcheck(ctx, cfg, l)
		return failRun(ctx, cfg, l, started, "interval", sourceSnaps[len(sourceSnaps)-1].Name, errors.New("newest source snapshot is in the future; check source and backup host clocks"), true)
	}

	destRunner := localZFS{}
	destExists, err := datasetExists(ctx, destRunner, cfg.Dest)
	if err != nil {
		startHealthcheck(ctx, cfg, l)
		return failRun(ctx, cfg, l, started, "destination", "", err, true)
	}
	if !destExists {
		if err := requireDestinationParent(ctx, destRunner, cfg.Dest); err != nil {
			startHealthcheck(ctx, cfg, l)
			return failRun(ctx, cfg, l, started, "destination", "", err, true)
		}
		l.info("destination", "dataset %s will be created by receive", cfg.Dest)
	} else {
		l.info("destination", "dataset %s found", cfg.Dest)
	}

	var destSnaps []snapshot
	resume := resumeState{}
	if destExists {
		resume, err = destinationResume(ctx, destRunner, cfg.Dest, cfg.Recursive)
		if err != nil {
			startHealthcheck(ctx, cfg, l)
			return failRun(ctx, cfg, l, started, "destination", "", err, true)
		}
		if err := verifyOwnership(ctx, destRunner, cfg); err != nil {
			startHealthcheck(ctx, cfg, l)
			return failRun(ctx, cfg, l, started, "destination", "", err, true)
		}
		destSnaps, err = listSnapshots(ctx, destRunner, cfg.Dest, cfg.Name)
		if err != nil {
			startHealthcheck(ctx, cfg, l)
			return failRun(ctx, cfg, l, started, "snapshots-dest", "", err, true)
		}
	}
	l.info("snapshots-dest", "found %d matching destination snapshots", len(destSnaps))

	base := commonSnapshot(sourceSnaps, destSnaps)
	if cfg.Recursive {
		base = commonRecursiveSnapshot(sourceSnaps, destSnaps)
	}
	if destExists && base != nil && !cfg.Recursive {
		allDestSnaps, listErr := listRootSnapshots(ctx, destRunner, cfg.Dest)
		if listErr != nil {
			startHealthcheck(ctx, cfg, l)
			return failRun(ctx, cfg, l, started, "snapshots-dest", "", listErr, true)
		}
		if len(allDestSnaps) == 0 || allDestSnaps[len(allDestSnaps)-1].GUID != base.GUID {
			startHealthcheck(ctx, cfg, l)
			return failRun(ctx, cfg, l, started, "common", base.Name, errors.New("destination has a newer or unexpected snapshot; refusing incremental receive"), true)
		}
	}
	var target *snapshot
	replaceDest := false
	mode := modeFull
	total := int64(0)
	var protection recoveryHolds
	defer protection.release()
	if resume.Token != "" {
		target, total, mode, err = prepareResume(ctx, sourceRunner, destRunner, cfg, sourceSnaps, base, resume, &protection, l)
		if err != nil {
			startHealthcheck(ctx, cfg, l)
			if mode != modeRetry {
				l.warn("resume", "saved receive may need to be cleared before retrying with: zfs receive -A %s", resume.Dest)
				if base != nil {
					l.warn("resume", "discard completed intermediate snapshots before retrying with: zfs rollback -r %s@%s", resume.Dest, base.Name)
				}
			}
			return failRun(ctx, cfg, l, started, "resume", "", err, true)
		}
		if mode == modeRetry {
			resume = resumeState{}
		}
	} else if destExists && base == nil {
		if !cfg.Full {
			startHealthcheck(ctx, cfg, l)
			return failRun(ctx, cfg, l, started, "common", "", errors.New("existing destination has no common snapshot; use --full to replace this owned destination"), true)
		}
		replaceDest = true
	} else if len(sourceSnaps) > 0 && (base == nil || sourceSnaps[len(sourceSnaps)-1].GUID != base.GUID) {
		target = &sourceSnaps[len(sourceSnaps)-1]
		if base == nil {
			mode = modeFull
		} else {
			mode = modeRetry
		}
	} else if base != nil {
		target = base
		sourceHeld, sourceHoldErr := hasHold(ctx, sourceRunner, cfg.Source.Dataset+"@"+target.Name, "mzb-"+cfg.Name)
		destHeld, destHoldErr := hasHold(ctx, destRunner, cfg.Dest+"@"+target.Name, "mzb-"+cfg.Name)
		if sourceHoldErr != nil || destHoldErr != nil {
			startHealthcheck(ctx, cfg, l)
			return failRun(ctx, cfg, l, started, "common", target.Name, errors.Join(sourceHoldErr, destHoldErr), true)
		}
		age := time.Since(target.When)
		if !sourceHeld || !destHeld {
			mode = modeReconcile
		} else if age < minimumInterval {
			l.info("skip", "newest protected snapshot is %s old; minimum interval is %s", age.Round(time.Second), minimumInterval)
			return nil
		} else {
			target = nil
			mode = modeIncremental
		}
	}

	startHealthcheck(ctx, cfg, l)
	if replaceDest {
		l.warn("destination", "--full replacing owned destination %s because no common snapshot exists", cfg.Dest)
		if err := replaceDestination(ctx, destRunner, cfg, destSnaps, l); err != nil {
			return failRun(ctx, cfg, l, started, "destination", "", err, true)
		}
		destSnaps = nil
		l.info("destination", "old destination destroyed; full receive will recreate it")
	}
	if target == nil {
		now := time.Now()
		created := snapshot{Name: snapshotName(cfg.Name, now, append(sourceSnaps, destSnaps...)), When: now}
		path := cfg.Source.Dataset + "@" + created.Name
		l.info("snapshot-create", "creating source snapshot %s", path)
		guid, err := createSnapshot(ctx, sourceRunner, path, cfg.Recursive, l)
		if err != nil {
			return failRun(ctx, cfg, l, started, "snapshot-create", created.Name, err, true)
		}
		created.GUID = guid
		target = &created
		l.info("snapshot-create", "source snapshot created")
	}

	bytesSent := int64(0)
	transferDuration := time.Duration(0)
	if mode != modeReconcile {
		if cfg.Progress && total == 0 {
			l.info("send-estimate", "estimating replication stream size")
			if mode == modeResume {
				total, err = estimateResume(ctx, sourceRunner, resume.Token)
			} else {
				total, err = estimateSend(ctx, sourceRunner, cfg, base, target.Name, raw)
			}
			if err != nil {
				l.warn("send-estimate", "unable to determine expected send size; showing transferred bytes only: %v", err)
			}
		}
		l.info("send", "starting %s replication snapshot=%s", mode, target.Name)
		for attempt := 0; ; attempt++ {
			var sent int64
			var elapsed time.Duration
			sent, elapsed, err = replicate(ctx, cfg, base, target.Name, resume, total, raw, l)
			bytesSent += sent
			transferDuration += elapsed
			if err == nil || !cfg.Recursive || !cfg.Source.Remote || !remoteSendFailure(err) || ctx.Err() != nil {
				break
			}
			if attempt >= cfg.SSHRetries {
				l.warn("send", "SSH retry limit reached after %d retries", cfg.SSHRetries)
				break
			}
			l.warn("send", "SSH connection was lost; resetting partial recursive receive before retry")
			if resetErr := resetRecursiveReceive(ctx, sourceRunner, destRunner, cfg, base, *target, &protection, l); resetErr != nil {
				err = errors.Join(err, fmt.Errorf("prepare recursive retry: %w", resetErr))
				break
			}
			resume = resumeState{}
			l.info("send", "retrying recursive replication snapshot=%s", target.Name)
		}
		if err != nil {
			if resume.Token != "" {
				l.warn("resume", "saved receive may need to be cleared before retrying with: zfs receive -A %s", resume.Dest)
			}
			var pe *pipelineError
			step := "send"
			if errors.As(err, &pe) {
				step = pe.Primary
				if base != nil {
					if command := rollbackCommand(pe.Receive, cfg.Dest, base.Name); command != "" {
						l.warn("receive", "discard local destination changes before retrying with: %s", command)
					}
				}
			}
			return failRun(ctx, cfg, l, started, step, target.Name, err, true)
		}
		l.info("send", "replication complete bytes=%s duration=%s average=%s/s", formatBytes(bytesSent), transferDuration.Round(time.Second), formatBytes(rate(bytesSent, transferDuration)))
		if err := setDestinationProperties(ctx, destRunner, cfg); err != nil {
			return failRun(ctx, cfg, l, started, "destination", target.Name, err, true)
		}
	}
	if err := verifyReceivedSnapshot(ctx, sourceRunner, destRunner, cfg, *target); err != nil {
		return failRun(ctx, cfg, l, started, "receive", target.Name, err, true)
	}
	if err := protection.verify(ctx, destRunner, cfg.Dest); err != nil {
		return failRun(ctx, cfg, l, started, "receive", target.Name, err, true)
	}

	tag := "mzb-" + cfg.Name
	if err := ensureHold(ctx, sourceRunner, tag, cfg.Source.Dataset+"@"+target.Name, cfg.Recursive, "hold-source", l); err != nil {
		return failRun(ctx, cfg, l, started, "hold-source", target.Name, err, true)
	}
	if err := ensureHold(ctx, destRunner, tag, cfg.Dest+"@"+target.Name, cfg.Recursive, "hold-dest", l); err != nil {
		return failRun(ctx, cfg, l, started, "hold-dest", target.Name, err, true)
	}
	protection.release()
	cleanup(ctx, sourceRunner, tag, cfg.Source.Dataset, sourceSnaps, target.Name, cfg.Recursive, "cleanup-source", l)
	destTag := tag
	if cfg.Recursive && mode == modeFull {
		// A full send -R copies earlier source snapshots without their holds.
		destSnaps, destTag = sourceSnaps, ""
	}
	cleanup(ctx, destRunner, destTag, cfg.Dest, destSnaps, target.Name, cfg.Recursive, "cleanup-dest", l)
	if err := ctx.Err(); err != nil {
		return failRun(ctx, cfg, l, started, "cleanup", target.Name, err, true)
	}
	l.info("complete", "backup %s completed snapshot=%s mode=%s bytes=%s duration=%s", cfg.Name, target.Name, mode, formatBytes(bytesSent), time.Since(started).Round(time.Second))
	if err := pingHealthcheck(ctx, cfg.HealthcheckURL, "", l); err != nil {
		l.warn("healthcheck", "success notification failed: %v", err)
	}
	return nil
}

func snapshotName(name string, now time.Time, existing []snapshot) string {
	base := "mzb-" + name + "-" + strconv.FormatInt(now.Unix()/256, 36)
	for suffix := 0; ; suffix++ {
		candidate := base
		if suffix > 0 {
			candidate += "-" + strconv.Itoa(suffix)
		}
		found := false
		for _, snap := range existing {
			found = found || snap.Name == candidate
		}
		if !found {
			return candidate
		}
	}
}

func lockDirectory() string {
	if dir := os.Getenv("MODD_ZFS_BACKUP_LOCK_DIR"); dir != "" {
		return dir
	}
	return "/run/lock/modd-zfs-backup"
}

func lockName(cfg Config) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(formatSource(cfg.Source)+"\n"+cfg.Dest)))
}

func acquireLock(name string) (*os.File, bool, error) {
	dir := lockDirectory()
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, false, err
	}
	path := filepath.Join(dir, name+".lock")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, false, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, false, nil
		}
		return nil, false, err
	}
	if err := f.Truncate(0); err == nil {
		_, _ = fmt.Fprintf(f, "%d\n", os.Getpid())
	}
	return f, true, nil
}

func requireDataset(ctx context.Context, runner ZFSRunner, dataset string) error {
	ok, err := datasetExists(ctx, runner, dataset)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("dataset %s does not exist", dataset)
	}
	return nil
}

func requireDestinationParent(ctx context.Context, runner ZFSRunner, dest string) error {
	i := strings.LastIndexByte(dest, '/')
	if i < 0 {
		return fmt.Errorf("destination pool %s does not exist", dest)
	}
	return requireDataset(ctx, runner, dest[:i])
}

func datasetExists(ctx context.Context, runner ZFSRunner, dataset string) (bool, error) {
	_, err := runner.Output(ctx, "list", "-H", "-o", "name", dataset)
	if err == nil {
		return true, nil
	}
	var ce *commandError
	if errors.As(err, &ce) && ce.ExitCode == 1 && strings.Contains(strings.ToLower(ce.Stderr), "does not exist") {
		return false, nil
	}
	return false, err
}

func encryptedSource(ctx context.Context, runner ZFSRunner, dataset string) (bool, error) {
	out, err := runner.Output(ctx, "get", "-H", "-o", "value", "-r", "encryptionroot", dataset)
	if err != nil {
		return false, err
	}
	for _, value := range strings.Fields(string(out)) {
		if value != "-" {
			return true, nil
		}
	}
	return false, nil
}

var (
	compactStampRE = regexp.MustCompile(`^[1-9a-z][0-9a-z]{4,10}$`)
	legacyStampRE  = regexp.MustCompile(`^[1-9][0-9]{18}$`)
	collisionRE    = regexp.MustCompile(`^[1-9][0-9]*$`)
)

// Snapshot names have a compact timestamp and optional collision number.
// Older releases used a decimal UnixNano timestamp without a collision number.
func snapshotOwner(short string, created int64) string {
	i := strings.LastIndexByte(short, '-')
	if i < 0 {
		return ""
	}
	owner, last := short[:i], short[i+1:]
	stamp := compactStampRE.MatchString(last) || legacyStampRE.MatchString(last)
	if j := strings.LastIndexByte(owner, '-'); j >= 0 && collisionRE.MatchString(last) && compactStampRE.MatchString(owner[j+1:]) {
		if !stamp {
			return owner[:j]
		}
		// A large collision number can also be a timestamp for a longer
		// backup name. Only claim it when the creation time disambiguates.
		left := matchesCreation(owner[j+1:], created)
		right := matchesCreation(last, created)
		if left == right {
			return ""
		}
		if left {
			return owner[:j]
		}
	}
	if stamp {
		return owner
	}
	return ""
}

func matchesCreation(stamp string, created int64) bool {
	if legacyStampRE.MatchString(stamp) {
		ns, err := strconv.ParseInt(stamp, 10, 64)
		return err == nil && ns/1e9 >= created-256 && ns/1e9 <= created+256
	}
	bucket, err := strconv.ParseInt(stamp, 36, 64)
	return err == nil && bucket >= created/256-1 && bucket <= created/256+1
}

func listSnapshots(ctx context.Context, runner ZFSRunner, dataset, name string) ([]snapshot, error) {
	out, err := runner.Output(ctx, "list", "-H", "-p", "-t", "snapshot", "-o", "name,guid,creation", "-s", "creation", "-r", dataset)
	if err != nil {
		return nil, err
	}
	prefix := "mzb-" + name + "-"
	byName := map[string]map[string]uint64{}
	var result []snapshot
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 3 {
			continue
		}
		path, snapName, ok := strings.Cut(fields[0], "@")
		if !ok || path != dataset && !strings.HasPrefix(path, dataset+"/") || !strings.HasPrefix(snapName, prefix) {
			continue
		}
		guid, guidErr := strconv.ParseUint(fields[1], 10, 64)
		created, timeErr := strconv.ParseInt(fields[2], 10, 64)
		if guidErr != nil || timeErr != nil {
			return nil, fmt.Errorf("invalid zfs snapshot listing %q", line)
		}
		if snapshotOwner(strings.TrimPrefix(snapName, "mzb-"), created) != name {
			continue
		}
		if byName[snapName] == nil {
			byName[snapName] = map[string]uint64{}
		}
		byName[snapName][strings.TrimPrefix(path, dataset)] = guid
		if path == dataset {
			result = append(result, snapshot{Name: snapName, GUID: guid, When: time.Unix(created, 0), GUIDs: byName[snapName]})
		}
	}
	return result, nil
}

func listRootSnapshots(ctx context.Context, runner ZFSRunner, dataset string) ([]snapshot, error) {
	out, err := runner.Output(ctx, "list", "-H", "-p", "-t", "snapshot", "-o", "name,guid,creation", "-s", "creation", "-r", dataset)
	if err != nil {
		return nil, err
	}
	var result []snapshot
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 3 || !strings.HasPrefix(fields[0], dataset+"@") {
			continue
		}
		guid, guidErr := strconv.ParseUint(fields[1], 10, 64)
		created, timeErr := strconv.ParseInt(fields[2], 10, 64)
		if guidErr != nil || timeErr != nil {
			return nil, fmt.Errorf("invalid zfs snapshot listing %q", line)
		}
		result = append(result, snapshot{Name: strings.TrimPrefix(fields[0], dataset+"@"), GUID: guid, When: time.Unix(created, 0)})
	}
	return result, nil
}

func commonSnapshot(source, dest []snapshot) *snapshot {
	byGUID := make(map[uint64]bool, len(dest))
	for _, s := range dest {
		byGUID[s.GUID] = true
	}
	for i := len(source) - 1; i >= 0; i-- {
		if byGUID[source[i].GUID] {
			return &source[i]
		}
	}
	return nil
}

func commonRecursiveSnapshot(sourceSnaps, destSnaps []snapshot) *snapshot {
	destByGUID := make(map[uint64]snapshot, len(destSnaps))
	for _, snap := range destSnaps {
		destByGUID[snap.GUID] = snap
	}
	for i := len(sourceSnaps) - 1; i >= 0; i-- {
		candidate := &sourceSnaps[i]
		destCandidate, ok := destByGUID[candidate.GUID]
		if !ok {
			continue
		}
		complete := len(candidate.GUIDs) > 0
		for dataset, guid := range candidate.GUIDs {
			complete = complete && destCandidate.GUIDs[dataset] == guid
		}
		if complete {
			return candidate
		}
	}
	return nil
}

func snapshotGUID(ctx context.Context, runner ZFSRunner, path string) (uint64, error) {
	out, err := runner.Output(ctx, "get", "-H", "-p", "-o", "value", "guid", path)
	if err != nil {
		return 0, err
	}
	return strconv.ParseUint(strings.TrimSpace(string(out)), 10, 64)
}

func createSnapshot(ctx context.Context, runner ZFSRunner, path string, recursive bool, l logger) (uint64, error) {
	args := []string{"snapshot"}
	if recursive {
		args = append(args, "-r")
	}
	firstErr := runner.Run(ctx, append(args, path)...)
	if firstErr != nil {
		if !sshFailure(firstErr) {
			return 0, firstErr
		}
		l.warn("snapshot-create", "snapshot attempt lost its SSH connection; checking whether it completed")
		exists, checkErr := datasetExists(ctx, runner, path)
		if checkErr != nil {
			return 0, errors.Join(firstErr, checkErr)
		}
		if !exists {
			retryErr := runner.Run(ctx, append(args, path)...)
			if retryErr != nil {
				exists, checkErr = datasetExists(ctx, runner, path)
				if checkErr != nil {
					return 0, errors.Join(firstErr, retryErr, checkErr)
				}
				if !exists {
					return 0, errors.Join(firstErr, retryErr)
				}
			}
		}
	}
	return snapshotGUID(ctx, runner, path)
}

type resumeState struct {
	Token, Dest string
}

func destinationResume(ctx context.Context, runner ZFSRunner, dest string, recursive bool) (resumeState, error) {
	args := []string{"get", "-H", "-o", "name,value"}
	if recursive {
		args = append(args, "-r")
	}
	out, err := runner.Output(ctx, append(args, "receive_resume_token", dest)...)
	if err != nil {
		return resumeState{}, err
	}
	var resume resumeState
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 {
			return resumeState{}, fmt.Errorf("invalid receive resume token listing %q", line)
		}
		if fields[1] == "-" {
			continue
		}
		if resume.Token != "" {
			return resumeState{}, errors.New("destination has multiple interrupted receives")
		}
		resume = resumeState{Token: fields[1], Dest: fields[0]}
	}
	return resume, nil
}

func listDatasetNames(ctx context.Context, runner ZFSRunner, root string) ([]string, error) {
	out, err := runner.Output(ctx, "list", "-H", "-o", "name", "-r", root)
	if err != nil {
		return nil, err
	}
	return strings.Fields(string(out)), nil
}

func resetRecursiveReceive(ctx context.Context, source, dest ZFSRunner, cfg Config, base *snapshot, target snapshot, protection *recoveryHolds, l logger) error {
	resume, err := destinationResume(ctx, dest, cfg.Dest, true)
	if err != nil {
		return err
	}
	if base == nil {
		if resume.Token != "" {
			l.warn("send", "aborting partial receive on %s before retry", resume.Dest)
			if err := dest.Run(ctx, "receive", "-A", resume.Dest); err != nil {
				return err
			}
		}
		exists, err := datasetExists(ctx, dest, cfg.Dest)
		if err != nil || !exists {
			return err
		}
		l.warn("send", "removing partial destination %s before retry", cfg.Dest)
		return dest.Run(ctx, "destroy", "-r", cfg.Dest)
	}

	// Newly created snapshots only have the root GUID until the first retry.
	if len(target.GUIDs) == 0 {
		guids, err := snapshotGUIDs(ctx, source, cfg.Source.Dataset, target.Name)
		if err != nil {
			return err
		}
		if guids[cfg.Source.Dataset] != target.GUID {
			return errors.New("source snapshot changed before retry")
		}
		target.GUIDs = make(map[string]uint64, len(guids))
		for path, guid := range guids {
			target.GUIDs[strings.TrimPrefix(path, cfg.Source.Dataset)] = guid
		}
	}
	if err := restartFromHeldBase(ctx, source, dest, cfg, base, &target, resume, "", protection, l); err != nil {
		return err
	}

	// Children first created by this running transfer have no base to roll
	// back to. Only remove a completed new subtree with the expected GUID.
	destDatasets, err := listDatasetNames(ctx, dest, cfg.Dest)
	if err != nil {
		return err
	}
	var removed []string
	for _, dataset := range destDatasets {
		suffix := strings.TrimPrefix(dataset, cfg.Dest)
		if base.GUIDs[suffix] != 0 || target.GUIDs[suffix] == 0 {
			continue
		}
		if slices.ContainsFunc(removed, func(parent string) bool { return strings.HasPrefix(dataset, parent+"/") }) {
			continue
		}
		guid, err := snapshotGUID(ctx, dest, dataset+"@"+target.Name)
		if err != nil || guid != target.GUIDs[suffix] {
			return fmt.Errorf("cannot safely reset new destination dataset %s", dataset)
		}
		l.warn("send", "removing partially replicated dataset %s before retry", dataset)
		if err := dest.Run(ctx, "destroy", "-r", dataset); err != nil {
			return err
		}
		removed = append(removed, dataset)
	}
	return nil
}

func ownershipValues(cfg Config) map[string]string {
	return map[string]string{ownerNameProp: cfg.Name, ownerSourceProp: formatSource(cfg.Source), ownerRecurProp: strconv.FormatBool(cfg.Recursive)}
}

func verifyOwnership(ctx context.Context, runner ZFSRunner, cfg Config) error {
	for prop, want := range ownershipValues(cfg) {
		out, err := runner.Output(ctx, "get", "-H", "-o", "value", prop, cfg.Dest)
		if err != nil {
			return fmt.Errorf("destination ownership property %s: %w", prop, err)
		}
		if got := strings.TrimSpace(string(out)); got != want {
			return fmt.Errorf("destination is not owned by this backup: %s=%q, want %q", prop, got, want)
		}
	}
	return nil
}

func setDestinationProperties(ctx context.Context, runner ZFSRunner, cfg Config) error {
	args := []string{"set", "readonly=on", "canmount=off", "mountpoint=none"}
	for prop, value := range ownershipValues(cfg) {
		args = append(args, prop+"="+value)
	}
	return runner.Run(ctx, append(args, cfg.Dest)...)
}

func replaceDestination(ctx context.Context, runner ZFSRunner, cfg Config, snaps []snapshot, l logger) error {
	tag := "mzb-" + cfg.Name
	for _, snap := range snaps {
		path := cfg.Dest + "@" + snap.Name
		held, err := hasHold(ctx, runner, path, tag)
		if err != nil {
			return err
		}
		if !held {
			continue
		}
		l.info("destination", "releasing application hold from %s before full replacement", snap.Name)
		args := []string{"release"}
		if cfg.Recursive {
			args = append(args, "-r")
		}
		if err := runner.Run(ctx, append(args, tag, path)...); err != nil {
			return err
		}
	}
	return runner.Run(ctx, "destroy", "-r", cfg.Dest)
}

func receiveArgs(cfg Config, dest string) []string {
	args := []string{"receive", "-s", "-u"}
	args = append(args, "-o", "readonly=on", "-o", "canmount=off", "-o", "mountpoint=none")
	for prop, value := range ownershipValues(cfg) {
		args = append(args, "-o", prop+"="+value)
	}
	return append(args, dest)
}

func sendArgs(cfg Config, base *snapshot, snapName string, estimate, raw bool) []string {
	args := []string{"send"}
	if estimate {
		args = append(args, "-nP")
	}
	if raw {
		args = append(args, "-w")
	}
	if cfg.Recursive {
		args = append(args, "-R")
	}
	if base != nil {
		incremental := "-I"
		if cfg.SkipIntermediate {
			incremental = "-i"
		}
		args = append(args, incremental, cfg.Source.Dataset+"@"+base.Name)
	}
	return append(args, cfg.Source.Dataset+"@"+snapName)
}

func estimateSend(ctx context.Context, runner ZFSRunner, cfg Config, base *snapshot, snapName string, raw bool) (int64, error) {
	out, err := runner.Output(ctx, sendArgs(cfg, base, snapName, true, raw)...)
	if err != nil {
		return 0, err
	}
	return parseSendField(out, "size")
}

func estimateResume(ctx context.Context, runner ZFSRunner, token string) (int64, error) {
	out, err := runner.Output(ctx, "send", "-nP", "-t", token)
	if err != nil {
		return 0, err
	}
	return parseSendField(out, "size")
}

func parseSendField(out []byte, key string) (int64, error) {
	value := sendField(out, key)
	if value != "" {
		return strconv.ParseInt(value, 10, 64)
	}
	return 0, fmt.Errorf("zfs send output did not contain %s", key)
}

func sendField(out []byte, key string) string {
	for _, line := range strings.Split(string(out), "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 2 && fields[0] == key {
			if fields[1] == "=" && len(fields) >= 3 {
				return fields[2]
			}
			return fields[1]
		}
	}
	return ""
}

// OpenZFS can return 255 for this error even when the SSH connection is healthy.
func expiredResumeTarget(err error) string {
	ce, ok := err.(*commandError)
	if !ok || ce.Truncated {
		return ""
	}
	name, ok := strings.CutPrefix(ce.Stderr, "cannot resume send: '")
	if !ok {
		return ""
	}
	name, ok = strings.CutSuffix(name, "' used in the initial send no longer exists")
	if !ok || strings.ContainsAny(name, "'\r\n") {
		return ""
	}
	return name
}

type recursiveRestartError struct {
	targetName string
	livePath   string // relative to the source root, empty for an expired target
}

func (e *recursiveRestartError) Error() string {
	if e.livePath == "" {
		return fmt.Sprintf("cannot resume recursive backup: source snapshot %s no longer exists", e.targetName)
	}
	return fmt.Sprintf("cannot resume %s outside its recursive replication stream", e.targetName)
}

func validateRecoveryTarget(livePath string, sent map[string]uint64, target *snapshot, skipIntermediate bool) error {
	if livePath == "" {
		return nil
	}
	_, name, _ := strings.Cut(livePath, "@")
	if sent[livePath] == 0 || (skipIntermediate && name != target.Name) {
		return fmt.Errorf("resume target %q is outside the incremental retry stream", livePath)
	}
	return nil
}

func prepareResume(ctx context.Context, source, dest ZFSRunner, cfg Config, snaps []snapshot, base *snapshot, resume resumeState, protection *recoveryHolds, l logger) (*snapshot, int64, runMode, error) {
	target, total, err := validateResumeToken(ctx, source, cfg, snaps, resume)
	var restartErr *recursiveRestartError
	if !errors.As(err, &restartErr) || base == nil || len(snaps) == 0 {
		return target, total, modeResume, err
	}
	target = &snaps[len(snaps)-1]
	child := strings.TrimPrefix(resume.Dest, cfg.Dest)
	if target.GUID == base.GUID || base.GUIDs[child] == 0 || target.GUIDs[child] == 0 {
		return nil, 0, modeRetry, err
	}
	l.warn("resume", "%v; checking held snapshot %s for incremental retry", err, base.Name)
	if resetErr := restartFromHeldBase(ctx, source, dest, cfg, base, target, resume, restartErr.livePath, protection, l); resetErr != nil {
		return nil, 0, modeRetry, fmt.Errorf("cannot restart from %s: %w", base.Name, resetErr)
	}
	return target, 0, modeRetry, nil
}

// Unlike a disconnect during our own send, saved progress at startup may belong
// to an older run. Never destroy datasets or roll back unverified snapshots.
func restartFromHeldBase(ctx context.Context, source, dest ZFSRunner, cfg Config, base, target *snapshot, resume resumeState, livePath string, protection *recoveryHolds, l logger) error {
	tag := "mzb-" + cfg.Name
	sent, err := recoverySnapshots(ctx, source, cfg.Source.Dataset, tag, base, target, true)
	if err != nil {
		return err
	}
	if err := validateRecoveryTarget(livePath, sent, target, cfg.SkipIntermediate); err != nil {
		return err
	}
	received, err := recoverySnapshots(ctx, dest, cfg.Dest, tag, base, target, false)
	if err != nil {
		return err
	}
	if err := selectRecoveryRollbacks(cfg, target, sent, received); err != nil {
		return err
	}
	if err := protection.pin(ctx, source, cfg.Source.Dataset, received, target, l); err != nil {
		return err
	}
	current, err := destinationResume(ctx, dest, cfg.Dest, true)
	if err != nil {
		return err
	}
	if current != resume {
		return errors.New("saved receive changed during validation")
	}
	if resume.Token != "" {
		l.warn("resume", "aborting partial receive on %s to retry from %s", resume.Dest, base.Name)
		if err := dest.Run(ctx, "receive", "-A", resume.Dest); err != nil {
			return err
		}
	}
	return rollbackRecoverySnapshots(ctx, dest, cfg.Dest, base, received, l)
}

// A recursive receive can finish the parent before it stops on a child.
// Leave completed datasets intact, including intermediates since pruned on
// the source. A non-forced receive can skip streams it already has by GUID.
func selectRecoveryRollbacks(cfg Config, target *snapshot, sent, received map[string]uint64) error {
	complete := make(map[string]bool)
	for suffix, guid := range target.GUIDs {
		path := suffix + "@" + target.Name
		if guid != 0 && received[path] == guid && sent[path] == guid {
			complete[suffix] = true
		}
	}
	for path, guid := range sent {
		suffix, _, _ := strings.Cut(path, "@")
		if complete[suffix] && !cfg.SkipIntermediate && received[path] != guid {
			return fmt.Errorf("missing or mismatched intermediate on completed dataset: %s%s", cfg.Dest, path)
		}
	}
	for path, guid := range received {
		suffix, name, _ := strings.Cut(path, "@")
		if complete[suffix] {
			delete(received, path)
			continue
		}
		if sent[path] != guid || strings.Contains(name, "%") || (cfg.SkipIntermediate && name != target.Name) {
			return fmt.Errorf("refusing to discard unexpected snapshot %s%s", cfg.Dest, path)
		}
	}
	return nil
}

func recoverySnapshots(ctx context.Context, runner ZFSRunner, root, tag string, base, target *snapshot, source bool) (map[string]uint64, error) {
	holds, err := runner.Output(ctx, "holds", "-H", "-r", root+"@"+base.Name)
	if err != nil {
		return nil, err
	}
	held := map[string]bool{}
	for _, line := range strings.Split(string(holds), "\n") {
		if f := strings.Fields(line); len(f) >= 2 && f[1] == tag {
			held[f[0]] = true
		}
	}
	for suffix := range base.GUIDs {
		path := root + suffix + "@" + base.Name
		if !held[path] {
			return nil, fmt.Errorf("missing hold %s on %s", tag, path)
		}
	}
	return recoverySnapshotRange(ctx, runner, root, base, target, source)
}

// Compare snapshots by dataset relative to the replication root. Creation
// timestamps can tie, so use each pool's transaction ordering for its range.
func recoverySnapshotRange(ctx context.Context, runner ZFSRunner, root string, base, target *snapshot, source bool) (map[string]uint64, error) {
	types := "snapshot"
	if !source {
		// A newer bookmark prevents a plain rollback to the base.
		types = "snapshot,bookmark"
	}
	out, err := runner.Output(ctx, "list", "-H", "-p", "-t", types, "-o", "name,guid,userrefs", "-s", "createtxg", "-r", root)
	if err != nil {
		return nil, err
	}
	started, finished := map[string]bool{}, map[string]bool{}
	snaps := map[string]uint64{}
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		f := strings.Fields(line)
		if len(f) != 3 {
			return nil, fmt.Errorf("invalid recovery snapshot listing %q", line)
		}
		path, inTree := strings.CutPrefix(f[0], root)
		if !inTree || (!strings.HasPrefix(path, "/") && !strings.HasPrefix(path, "@") && !strings.HasPrefix(path, "#")) {
			return nil, fmt.Errorf("unexpected recovery path %q", f[0])
		}
		if suffix, _, bookmark := strings.Cut(path, "#"); bookmark {
			if started[suffix] {
				return nil, fmt.Errorf("refusing to discard bookmark %s", f[0])
			}
			continue
		}
		suffix, name, ok := strings.Cut(path, "@")
		guid, err := strconv.ParseUint(f[1], 10, 64)
		if !ok || err != nil || guid == 0 {
			return nil, fmt.Errorf("invalid recovery snapshot listing %q", line)
		}
		if base.GUIDs[suffix] == 0 || target.GUIDs[suffix] == 0 {
			continue
		}
		if name == base.Name && guid == base.GUIDs[suffix] {
			started[suffix] = true
			continue
		}
		if !started[suffix] || (source && finished[suffix]) {
			continue
		}
		if finished[suffix] {
			return nil, fmt.Errorf("unexpected snapshot after recovery target: %s", f[0])
		}
		if !source && f[2] != "0" {
			return nil, fmt.Errorf("refusing to discard held snapshot %s", f[0])
		}
		snaps[path] = guid
		if name == target.Name && guid == target.GUIDs[suffix] {
			finished[suffix] = true
		}
	}
	for suffix := range base.GUIDs {
		if target.GUIDs[suffix] != 0 && (!started[suffix] || (source && !finished[suffix])) {
			return nil, fmt.Errorf("snapshot range changed on %s%s", root, suffix)
		}
	}
	return snaps, nil
}

func validateResumeToken(ctx context.Context, runner ZFSRunner, cfg Config, snaps []snapshot, resume resumeState) (*snapshot, int64, error) {
	out, err := runner.Output(ctx, "send", "-nP", "-t", resume.Token)
	toName := sendField(out, "toname")
	if err != nil {
		toName = expiredResumeTarget(err)
		if !cfg.Recursive || toName == "" {
			return nil, 0, err
		}
	}
	total, _ := strconv.ParseInt(sendField(out, "size"), 10, 64)
	toDataset, short, found := strings.Cut(toName, "@")
	sourceDataset := cfg.Source.Dataset
	if resume.Dest != cfg.Dest {
		if !cfg.Recursive || !strings.HasPrefix(resume.Dest, cfg.Dest+"/") {
			return nil, 0, fmt.Errorf("resume destination %q is not part of this backup", resume.Dest)
		}
		sourceDataset += strings.TrimPrefix(resume.Dest, cfg.Dest)
	}
	if !found || toDataset != sourceDataset || !datasetPartRE.MatchString(short) {
		return nil, 0, fmt.Errorf("resume token targets %q, not this backup", toName)
	}
	if cfg.Recursive && (err != nil || resume.Dest != cfg.Dest || !strings.HasPrefix(short, "mzb-")) {
		if strings.HasPrefix(short, "mzb-") && (len(snaps) == 0 || short != snaps[len(snaps)-1].Name) {
			return nil, 0, fmt.Errorf("resume token targets %q, not this backup", toName)
		}
		restart := &recursiveRestartError{targetName: toName}
		if err == nil {
			restart.livePath = strings.TrimPrefix(toName, cfg.Source.Dataset)
		}
		return nil, 0, restart
	}
	for i := range snaps {
		if snaps[i].Name == short {
			return &snaps[i], total, nil
		}
	}
	if !strings.HasPrefix(short, "mzb-"+cfg.Name+"-") {
		return nil, 0, fmt.Errorf("resume token targets %q, not this backup", toName)
	}
	return nil, 0, fmt.Errorf("resume target %s no longer exists on source", toName)
}

func sourceCommand(ctx context.Context, source Source, identity string, args ...string) *exec.Cmd {
	if source.Remote {
		return newCommand(ctx, "ssh", remoteArgs(source.SSHHost, identity, source.controlPath, args...)...)
	}
	return newCommand(ctx, "zfs", args...)
}

func remoteArgs(host, identity, controlPath string, args ...string) []string {
	ssh := sshOptions(identity)
	if controlPath != "" {
		ssh = append(ssh, "-o", "ControlMaster=auto", "-o", "ControlPersist=1h", "-o", "ControlPath="+controlPath)
	}
	ssh = append(ssh, "--", host, "zfs")
	return append(ssh, args...)
}

func masterArgs(host, identity, controlPath string) []string {
	ssh := sshOptions(identity)
	ssh = append(ssh, "-o", "ControlMaster=yes", "-o", "ControlPersist=1h", "-o", "ControlPath="+controlPath, "--", host, "true")
	return ssh
}

func sshOptions(identity string) []string {
	ssh := []string{"-o", "BatchMode=yes", "-o", "ConnectTimeout=10", "-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=3"}
	if identity != "" {
		ssh = append(ssh, "-o", "IdentitiesOnly=yes", "-i", identity)
	}
	return ssh
}

type pipelineError struct {
	Primary       string
	Send, Receive error
	Copy          error
}

func (e *pipelineError) Error() string {
	parts := []string{"replication pipeline failed"}
	if e.Send != nil {
		parts = append(parts, "send: "+e.Send.Error())
	}
	if e.Receive != nil {
		parts = append(parts, "receive: "+e.Receive.Error())
	}
	if e.Copy != nil {
		parts = append(parts, "stream: "+e.Copy.Error())
	}
	return strings.Join(parts, "\n")
}

func rollbackCommand(err error, dest, snapshot string) string {
	if err == nil {
		return ""
	}
	message := err.Error()
	dataset := ""
	if _, rest, found := strings.Cut(message, "destination "); found {
		dataset, _, _ = strings.Cut(rest, " has been modified")
	} else if _, rest, found := strings.Cut(message, "most recent snapshot of "); found {
		dataset, _, _ = strings.Cut(rest, " does not")
	}
	dataset = strings.Trim(dataset, "'\"")
	if validateDataset(dataset) != nil || dataset != dest && !strings.HasPrefix(dataset, dest+"/") {
		return ""
	}
	return "zfs rollback -r " + dataset + "@" + snapshot
}

func replicate(ctx context.Context, cfg Config, base *snapshot, snapName string, resume resumeState, total int64, raw bool, l logger) (int64, time.Duration, error) {
	started := time.Now()
	args := sendArgs(cfg, base, snapName, false, raw)
	receiveDest := cfg.Dest
	if resume.Token != "" {
		args = []string{"send", "-t", resume.Token}
		receiveDest = resume.Dest
	}
	send := sourceCommand(ctx, cfg.Source, cfg.SSHKey, args...)
	recv := newCommand(ctx, "zfs", receiveArgs(cfg, receiveDest)...)
	sendErr, recvErr := &limitedBuffer{limit: stderrLimit}, &limitedBuffer{limit: stderrLimit}
	send.Stderr, recv.Stderr = sendErr, recvErr
	stream, err := send.StdoutPipe()
	if err != nil {
		return 0, 0, &pipelineError{Primary: "send", Send: err}
	}
	recvIn, err := recv.StdinPipe()
	if err != nil {
		return 0, 0, &pipelineError{Primary: "receive", Receive: err}
	}
	if err := recv.Start(); err != nil {
		return 0, 0, &pipelineError{Primary: "receive", Receive: commandFailure("local zfs receive", err, recvErr)}
	}
	if err := send.Start(); err != nil {
		_ = recvIn.Close()
		_ = recv.Wait()
		return 0, 0, &pipelineError{Primary: "send", Send: commandFailure(commandType(cfg.Source)+" zfs send", err, sendErr)}
	}
	progress := newProgress(stream, total, cfg.Progress && stderrIsTerminal(), snapName, l.out)
	_, copyErr := io.Copy(recvIn, progress)
	_ = stream.Close()
	_ = recvIn.Close()
	sendWait, recvWait := send.Wait(), recv.Wait()
	progress.finish()
	var sendFailure, recvFailure error
	if sendWait != nil {
		sendFailure = commandFailure(commandType(cfg.Source)+" zfs send", sendWait, sendErr)
	}
	if recvWait != nil {
		recvFailure = commandFailure("local zfs receive", recvWait, recvErr)
	}
	if sendFailure != nil || recvFailure != nil || copyErr != nil {
		primary := "send"
		if recvFailure != nil && copyErr != nil {
			primary = "receive"
		} else if sendFailure == nil && recvFailure != nil {
			primary = "receive"
		}
		return progress.read, time.Since(started), &pipelineError{Primary: primary, Send: sendFailure, Receive: recvFailure, Copy: copyErr}
	}
	return progress.read, time.Since(started), nil
}

func commandType(s Source) string {
	if s.Remote {
		return "remote"
	}
	return "local"
}

type progressReader struct {
	reader        io.Reader
	total, read   int64
	enabled       bool
	name          string
	out           io.Writer
	started, last time.Time
}

func newProgress(r io.Reader, total int64, enabled bool, name string, out io.Writer) *progressReader {
	now := time.Now()
	p := &progressReader{reader: r, total: total, enabled: enabled, name: name, out: out, started: now, last: now}
	if enabled {
		fmt.Fprintf(out, "Replicating %s\n", name)
	}
	return p
}

func (p *progressReader) Read(buf []byte) (int, error) {
	n, err := p.reader.Read(buf)
	p.read += int64(n)
	if p.enabled && time.Since(p.last) >= time.Second {
		speed := rate(p.read, time.Since(p.started))
		if p.total > 0 {
			percent := float64(p.read) * 100 / float64(p.total)
			eta := time.Duration(0)
			if speed > 0 && p.total > p.read {
				eta = time.Duration(float64(p.total-p.read) / float64(speed) * float64(time.Second))
			}
			fmt.Fprintf(p.out, "\r%s / %s  %.1f%%  %s/s  ETA %s", formatBytes(p.read), formatBytes(p.total), percent, formatBytes(speed), eta.Round(time.Second))
		} else {
			fmt.Fprintf(p.out, "\r%s transferred  %s/s", formatBytes(p.read), formatBytes(speed))
		}
		p.last = time.Now()
	}
	return n, err
}

func (p *progressReader) finish() {
	if p.enabled {
		fmt.Fprintln(p.out)
	}
}

func stderrIsTerminal() bool {
	info, err := os.Stderr.Stat()
	return err == nil && info.Mode()&os.ModeCharDevice != 0
}

func hasHold(ctx context.Context, runner ZFSRunner, snap, tag string) (bool, error) {
	out, err := runner.Output(ctx, "holds", "-H", snap)
	if err != nil {
		return false, err
	}
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 2 && fields[1] == tag {
			return true, nil
		}
	}
	return false, nil
}

func ensureHold(ctx context.Context, runner ZFSRunner, tag, snap string, recursive bool, step string, l logger) error {
	held, err := hasHold(ctx, runner, snap, tag)
	if err != nil {
		return err
	}
	if held {
		l.info(step, "hold %s already present on %s", tag, snap)
		return nil
	}
	l.info(step, "applying hold %s to %s", tag, snap)
	args := []string{"hold"}
	if recursive {
		args = append(args, "-r")
	}
	if err := runner.Run(ctx, append(args, tag, snap)...); err != nil {
		l.warn(step, "hold attempt failed; checking before retry: %v", err)
		held, checkErr := hasHold(ctx, runner, snap, tag)
		if checkErr != nil {
			return errors.Join(err, checkErr)
		}
		if !held {
			l.info(step, "retrying hold %s on %s", tag, snap)
			if retryErr := runner.Run(ctx, append(args, tag, snap)...); retryErr != nil {
				held, checkErr = hasHold(ctx, runner, snap, tag)
				if checkErr != nil {
					return errors.Join(err, retryErr, checkErr)
				}
				if !held {
					return errors.Join(err, retryErr)
				}
			}
		}
	}
	l.info(step, "hold applied")
	return nil
}

func cleanup(ctx context.Context, runner ZFSRunner, tag, dataset string, snaps []snapshot, keep string, recursive bool, step string, l logger) {
	for _, snap := range snaps {
		if snap.Name == keep || ctx.Err() != nil {
			continue
		}
		path := dataset + "@" + snap.Name
		if tag != "" {
			args := []string{"release"}
			if recursive {
				args = append(args, "-r")
			}
			l.info(step, "releasing old snapshot %s", snap.Name)
			if err := runner.Run(ctx, append(args, tag, path)...); err != nil {
				l.warn(step, "unable to release old snapshot %s: %v", snap.Name, err)
			}
		}
		args := []string{"destroy"}
		if recursive {
			args = append(args, "-r")
		}
		l.info(step, "destroying old snapshot %s", snap.Name)
		if err := runner.Run(ctx, append(args, path)...); err != nil {
			l.warn(step, "unable to destroy old snapshot %s (another hold may exist): %v", snap.Name, err)
		}
	}
}

func verifyReceivedSnapshot(ctx context.Context, source, dest ZFSRunner, cfg Config, want snapshot) error {
	if !cfg.Recursive {
		got, err := snapshotGUID(ctx, dest, cfg.Dest+"@"+want.Name)
		if err != nil {
			return err
		}
		if got != want.GUID {
			return fmt.Errorf("received snapshot GUID mismatch: got %d, want %d", got, want.GUID)
		}
		return nil
	}
	sourceGUIDs, err := snapshotGUIDs(ctx, source, cfg.Source.Dataset, want.Name)
	if err != nil {
		return err
	}
	if guid, ok := sourceGUIDs[cfg.Source.Dataset]; !ok || guid != want.GUID {
		return errors.New("source snapshot changed during replication verification")
	}
	destGUIDs, err := snapshotGUIDs(ctx, dest, cfg.Dest, want.Name)
	if err != nil {
		return err
	}
	for sourceDataset, sourceGUID := range sourceGUIDs {
		destDataset := cfg.Dest + strings.TrimPrefix(sourceDataset, cfg.Source.Dataset)
		if destGUID, ok := destGUIDs[destDataset]; !ok {
			return fmt.Errorf("received snapshot is missing from %s", destDataset)
		} else if destGUID != sourceGUID {
			return fmt.Errorf("received snapshot GUID mismatch on %s: got %d, want %d", destDataset, destGUID, sourceGUID)
		}
	}
	return nil
}

func snapshotGUIDs(ctx context.Context, runner ZFSRunner, root, name string) (map[string]uint64, error) {
	out, err := runner.Output(ctx, "list", "-H", "-p", "-t", "snapshot", "-o", "name,guid", "-r", root)
	if err != nil {
		return nil, err
	}
	result := map[string]uint64{}
	suffix := "@" + name
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		fields := strings.Fields(line)
		if len(fields) != 2 || !strings.HasSuffix(fields[0], suffix) {
			continue
		}
		guid, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("invalid zfs snapshot listing %q", line)
		}
		result[strings.TrimSuffix(fields[0], suffix)] = guid
	}
	return result, nil
}

type commandError struct {
	Program, Stderr string
	ExitCode        int
	Truncated       bool
	Err             error
}

func (e *commandError) Error() string {
	message := fmt.Sprintf("%s failed with exit status %d: %v", e.Program, e.ExitCode, e.Err)
	if e.Stderr != "" {
		message += "\nstderr: " + e.Stderr
	}
	if e.Truncated {
		message += "\nstderr: [truncated at 64 KiB]"
	}
	return message
}
func (e *commandError) Unwrap() error { return e.Err }

func sshFailure(err error) bool {
	var commandErr *commandError
	return errors.As(err, &commandErr) && commandErr.Program == "ssh" && commandErr.ExitCode == 255
}

func remoteSendFailure(err error) bool {
	var pipeline *pipelineError
	var commandErr *commandError
	return errors.As(err, &pipeline) && errors.As(pipeline.Send, &commandErr) && commandErr.ExitCode == 255
}

type limitedBuffer struct {
	bytes.Buffer
	limit     int
	truncated bool
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	original := len(p)
	remaining := b.limit - b.Len()
	if remaining <= 0 {
		b.truncated = true
		return original, nil
	}
	if len(p) > remaining {
		p = p[:remaining]
		b.truncated = true
	}
	_, _ = b.Buffer.Write(p)
	return original, nil
}

func runCommand(ctx context.Context, program string, args ...string) error {
	stderr := &limitedBuffer{limit: stderrLimit}
	cmd := newCommand(ctx, program, args...)
	cmd.Stderr = stderr
	if err := cmd.Run(); err != nil {
		return commandFailure(program, err, stderr)
	}
	return nil
}

func commandOutput(ctx context.Context, program string, args ...string) ([]byte, error) {
	var stdout bytes.Buffer
	stderr := &limitedBuffer{limit: stderrLimit}
	cmd := newCommand(ctx, program, args...)
	cmd.Stdout, cmd.Stderr = &stdout, stderr
	if err := cmd.Run(); err != nil {
		return nil, commandFailure(program, err, stderr)
	}
	return stdout.Bytes(), nil
}

func newCommand(ctx context.Context, program string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, program, args...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return os.ErrProcessDone
		}
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		if errors.Is(err, syscall.ESRCH) {
			return os.ErrProcessDone
		}
		return err
	}
	cmd.WaitDelay = 5 * time.Second
	return cmd
}

func commandFailure(program string, err error, stderr *limitedBuffer) error {
	exitCode := -1
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		exitCode = exitErr.ExitCode()
	}
	return &commandError{Program: program, ExitCode: exitCode, Stderr: strings.TrimSpace(stderr.String()), Truncated: stderr.truncated, Err: err}
}

func pingHealthcheck(ctx context.Context, base, suffix string, l logger) error {
	if base == "" {
		return nil
	}
	kind := "success"
	if suffix != "" {
		kind = suffix
	}
	l.info("healthcheck", "sending %s notification", kind)
	u, err := url.Parse(base)
	if err != nil {
		return err
	}
	if suffix != "" {
		u.Path = strings.TrimRight(u.Path, "/") + "/" + suffix
	}
	method := http.MethodGet
	var body io.Reader
	logs := l.captured()
	if suffix != "start" && logs != "" {
		method = http.MethodPost
		body = strings.NewReader(logs)
	}
	req, err := http.NewRequestWithContext(ctx, method, u.String(), body)
	if err != nil {
		return err
	}
	if body != nil {
		req.Header.Set("Content-Type", "text/plain; charset=utf-8")
	}
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("HTTP status %s", resp.Status)
	}
	return nil
}

func startHealthcheck(ctx context.Context, cfg Config, l logger) {
	if err := pingHealthcheck(ctx, cfg.HealthcheckURL, "start", l); err != nil {
		l.warn("healthcheck", "start notification failed: %v", err)
	}
}

func failRun(ctx context.Context, cfg Config, l logger, started time.Time, step, snap string, err error, attempted bool) error {
	l.err(step, "%v", err)
	result := finishFailure(cfg, l, started, step, snap, err)
	if attempted {
		pingCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		if pingErr := pingHealthcheck(pingCtx, cfg.HealthcheckURL, "fail", l); pingErr != nil {
			l.warn("healthcheck", "failure notification failed: %v", pingErr)
		}
	}
	return result
}

func finishFailure(cfg Config, l logger, started time.Time, step, snap string, err error) error {
	l.err("complete", "backup %s failed step=%s snapshot=%s duration=%s", cfg.Name, step, snap, time.Since(started).Round(time.Second))
	return err
}

func rate(bytes int64, duration time.Duration) int64 {
	if duration <= 0 {
		return 0
	}
	return int64(float64(bytes) / duration.Seconds())
}

func formatBytes(n int64) string {
	if n < 1024 {
		return fmt.Sprintf("%dB", n)
	}
	units := []string{"KiB", "MiB", "GiB", "TiB", "PiB"}
	v := float64(n)
	for _, unit := range units {
		v /= 1024
		if v < 1024 || unit == units[len(units)-1] {
			return fmt.Sprintf("%.1f%s", v, unit)
		}
	}
	return fmt.Sprintf("%dB", n)
}
