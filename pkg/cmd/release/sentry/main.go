// Copyright 2019 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"time"

	"cloud.google.com/go/storage"
	"github.com/cockroachdb/cockroach/pkg/util/timeutil"
	"github.com/cockroachdb/errors"
)

const (
	sentryAPIURL  = "https://sentry.io/api/0"
	sentryOrg     = "cockroach-labs"
	sentryProject = "164528"

	// sentryIngestTimeout bounds how long we wait for Sentry to ingest the
	// panic's event. Ingestion usually takes seconds but can lag by minutes when
	// Sentry is backed up.
	sentryIngestTimeout  = 3 * time.Minute
	sentryPollInterval   = 15 * time.Second
	sentryRequestTimeout = 30 * time.Second

	// panicCommandTimeout bounds the demo panic, which runs while holding the
	// sentry-panic lock.
	panicCommandTimeout = time.Minute

	// maxErrorBody caps how much of an error response we log.
	maxErrorBody = 1 << 10
)

var sentryHTTPClient = &http.Client{Timeout: sentryRequestTimeout}

// eventIDRe matches the line the crash reporter logs once it has handed the
// panic to the Sentry client, e.g.
// "Queued as error ebaab435395c43869ee63c2f2e168111".
var eventIDRe = regexp.MustCompile(`Queued as error ([0-9a-f]{32})`)

// eventIDFromPanicOutput checks that the demo panic was reported to Sentry and
// returns the event ID the crash reporter logged for it.
func eventIDFromPanicOutput(out string) (string, error) {
	// The crash reporter shouts "a panic has occurred!" (and "a SQL panic has
	// occurred...") to stderr precisely so it is always visible. If that marker
	// is absent the SQL errored before reaching force_panic (e.g. a missing
	// privilege), so no event was emitted.
	if !strings.Contains(out, "panic has occurred") {
		return "", errors.Newf("panic command did not trigger a panic (output: %q)", out)
	}
	// The event ID is logged before the report is flushed, and this is shouted
	// if the flush times out, in which case the event likely never reached
	// Sentry.
	if strings.Contains(out, "Timeout trying to submit crash report") {
		return "", errors.Newf("crash reporter could not send the panic to Sentry (output: %q)", out)
	}
	m := eventIDRe.FindStringSubmatch(out)
	if m == nil {
		return "", errors.Newf("crash reporter did not log a Sentry event ID (output: %q)", out)
	}
	return m[1], nil
}

// waitForSentryIssue polls Sentry until it has ingested the event and returns
// the ID of the issue the event was grouped into.
func waitForSentryIssue(
	ctx context.Context, baseURL, token, eventID string, timeout, interval time.Duration,
) (string, error) {
	reqURL := fmt.Sprintf("%s/projects/%s/%s/events/%s/", baseURL, sentryOrg, sentryProject, eventID)
	log.Printf("Waiting up to %s for Sentry to ingest event %s", timeout, eventID)
	deadline := timeutil.Now().Add(timeout)
	for {
		select {
		case <-time.After(interval):
		case <-ctx.Done():
			return "", ctx.Err()
		}
		groupID, retry, err := fetchEventGroupID(ctx, reqURL, token)
		if err == nil {
			return groupID, nil
		}
		if !retry {
			return "", errors.Wrapf(err, "looking up Sentry event %s", eventID)
		}
		if timeutil.Now().After(deadline) {
			return "", errors.Wrapf(err, "Sentry event %s still unavailable after %s; if it arrives "+
				"later, delete its issue in Sentry, or later runs will refuse to reuse it",
				eventID, timeout)
		}
		log.Printf("Sentry event %s not available yet (will retry): %v", eventID, err)
	}
}

// fetchEventGroupID fetches an event and returns its issue ID. retry reports
// whether the error may go away on its own: the event isn't ingested yet (404)
// or Sentry is rate limiting us or having trouble (429, 5xx, network errors).
func fetchEventGroupID(
	ctx context.Context, reqURL, token string,
) (groupID string, retry bool, _ error) {
	var event struct {
		GroupID string `json:"groupID"`
	}
	status, err := sentryRequest(ctx, "GET", reqURL, token, http.StatusOK, &event)
	if err != nil {
		retry = status == 0 || status == http.StatusNotFound ||
			status == http.StatusTooManyRequests || status >= 500
		return "", retry, err
	}
	if event.GroupID == "" {
		return "", false, errors.New("event has no issue")
	}
	return event.GroupID, false, nil
}

// issueOpenedByThisRun reports whether an issue first seen at firstSeen was
// opened by a panic triggered at panicStart. The minute of slack absorbs clock
// skew; an unknown (zero) firstSeen counts as older.
func issueOpenedByThisRun(firstSeen, panicStart time.Time) bool {
	return !firstSeen.Before(panicStart.Add(-time.Minute))
}

// fetchIssueFirstSeen returns when Sentry first saw an event in the issue.
func fetchIssueFirstSeen(ctx context.Context, baseURL, token, issueID string) (time.Time, error) {
	var issue struct {
		FirstSeen time.Time `json:"firstSeen"`
	}
	reqURL := fmt.Sprintf("%s/issues/%s/", baseURL, issueID)
	if _, err := sentryRequest(ctx, "GET", reqURL, token, http.StatusOK, &issue); err != nil {
		return time.Time{}, err
	}
	return issue.FirstSeen, nil
}

func deleteSentryIssue(ctx context.Context, baseURL, token, issueID string) error {
	log.Printf("Deleting Sentry issue: %s", issueID)
	reqURL := fmt.Sprintf("%s/issues/%s/", baseURL, issueID)
	_, err := sentryRequest(ctx, "DELETE", reqURL, token, http.StatusAccepted, nil)
	return err
}

// sentryRequest sends an authenticated Sentry API request and, if out is
// non-nil, decodes the JSON response into it. A response other than want is an
// error. The returned status is 0 if no response was received.
func sentryRequest(
	ctx context.Context, method, reqURL, token string, want int, out interface{},
) (status int, _ error) {
	req, err := http.NewRequestWithContext(ctx, method, reqURL, nil)
	if err != nil {
		return 0, errors.Wrap(err, "creating request")
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := sentryHTTPClient.Do(req)
	if err != nil {
		return 0, errors.Wrap(err, "executing request")
	}
	defer resp.Body.Close()

	if resp.StatusCode != want {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBody))
		return resp.StatusCode, errors.Newf(
			"unexpected status code: %d, body: %s", resp.StatusCode, string(body))
	}
	if out != nil {
		if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
			return resp.StatusCode, errors.Wrap(err, "parsing response")
		}
	}
	return resp.StatusCode, nil
}

type GitHubIssue struct {
	Number    int    `json:"number"`
	Title     string `json:"title"`
	Body      string `json:"body"`
	CreatedAt string `json:"created_at"`
	HTMLURL   string `json:"html_url"`
}

type GitHubSearchResponse struct {
	TotalCount int           `json:"total_count"`
	Items      []GitHubIssue `json:"items"`
}

// findGitHubIssues searches for GitHub issues in the cockroachlabs/cockroach
// repo, where cockroach-sentry files them, with the specified parameters
func findGitHubIssues(token string, version string) ([]GitHubIssue, error) {
	today := timeutil.Now().Format("2006-01-02")
	query := url.QueryEscape(
		fmt.Sprintf("repo:cockroachlabs/cockroach is:issue author:cockroach-sentry label:O-sentry sort:updated-desc \"panic\" in:title \"| Cockroach Release | %s |\" in:body created:%s",
			version, today),
	)

	reqURL := fmt.Sprintf("https://api.github.com/search/issues?q=%s&per_page=100", query)

	req, err := http.NewRequest("GET", reqURL, nil)
	if err != nil {
		return nil, fmt.Errorf("creating GitHub request: %w", err)
	}

	// Add authorization if token is provided
	if token != "" {
		req.Header.Set("Authorization", fmt.Sprintf("token %s", token))
	}

	req.Header.Set("Accept", "application/vnd.github.v3+json")
	client := &http.Client{Timeout: 30 * time.Second}

	log.Printf("Querying GitHub API: %s", reqURL)
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("executing GitHub request: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("unexpected GitHub status code: %d, body: %s", resp.StatusCode, string(body))
	}

	var searchResp GitHubSearchResponse
	if err := json.NewDecoder(resp.Body).Decode(&searchResp); err != nil {
		return nil, fmt.Errorf("parsing GitHub response: %w", err)
	}

	log.Printf("GitHub search found %d matching issues", searchResp.TotalCount)
	return searchResp.Items, nil
}

func main() {
	// Needs project:read to look up the panic's event, and event:read and
	// event:admin to fetch and delete its issue.
	sentryToken := os.Getenv("SENTRY_AUTH_TOKEN")
	if sentryToken == "" {
		log.Fatal("SENTRY_AUTH_TOKEN environment variable is required")
	}

	// Create temp directory
	tmpDir, err := os.MkdirTemp("", "cockroach-sentry-*")
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		_ = os.RemoveAll(tmpDir) // Clean up temp directory at the end
	}()
	log.Printf("Created temp directory: %s", tmpDir)

	// Change to temp directory
	originalDir, err := os.Getwd()
	if err != nil {
		log.Fatal(err)
	}
	if err := os.Chdir(tmpDir); err != nil {
		log.Fatal(err)
	}
	// Ensure we change back to original directory when done
	defer func() {
		_ = os.Chdir(originalDir)
	}()

	// Set Google credentials and log into gcloud
	if credJSON := os.Getenv("GOOGLE_CREDENTIALS"); credJSON != "" {
		log.Println("Setting Google credentials")
		credFile := filepath.Join(tmpDir, "google-credentials.json")
		if err := os.WriteFile(credFile, []byte(credJSON), 0o600); err != nil {
			log.Fatal(err)
		}
		// Point Application Default Credentials at the same file so the GCS Go
		// SDK (used for the sentry-panic lock) also authenticates. This only
		// matters on the TeamCity path: GitHub Actions leaves GOOGLE_CREDENTIALS
		// unset and run_bazel_github sets ADC up itself.
		if err := os.Setenv("GOOGLE_APPLICATION_CREDENTIALS", credFile); err != nil {
			log.Fatal(err)
		}
		// Log in to GCP using the credentials file
		log.Println("Logging in to Google Cloud Platform...")
		gcloudCmd := exec.Command("gcloud", "auth", "activate-service-account", "--key-file", credFile)
		if out, err := gcloudCmd.CombinedOutput(); err != nil {
			log.Fatalf("Failed to log in to GCP: %v\n%s", err, string(out))
		}
		log.Println("Successfully logged in to GCP")
	}

	// Read version from file (using absolute path)
	versionBytes, err := os.ReadFile(filepath.Join(originalDir, "pkg/build/version.txt"))
	if err != nil {
		log.Fatal(err)
	}
	version := strings.TrimSpace(strings.Split(string(versionBytes), "\n")[0])
	if strings.HasPrefix(version, "#") {
		version = strings.TrimSpace(strings.Split(string(versionBytes), "\n")[1])
	}
	if envVersion := os.Getenv("VERSION"); envVersion != "" {
		log.Printf("Overriding version with VERSION environment variable: %s", envVersion)
		version = envVersion
	}
	log.Printf("Using version: %s", version)

	platform := "linux-amd64"
	if runtime.GOOS == "darwin" {
		platform = "darwin-11.0-arm64"
	}
	artifactName := fmt.Sprintf("cockroach-%s.%s.tgz", version, platform)
	log.Printf("Downloading artifact: %s", artifactName)
	// Use `gcloud storage cp` rather than `gsutil cp`: under Workload
	// Identity Federation, gsutil does not honor the credentials file
	// google-github-actions/auth writes and silently falls back to the
	// runner VM's metadata service account.
	downloadCmd := exec.Command("gcloud", "storage", "cp",
		fmt.Sprintf("gs://cockroach-release-artifacts-staged-prod/%s", artifactName),
		"./")
	downloadCmd.Stdout = os.Stdout
	downloadCmd.Stderr = os.Stderr
	if err := downloadCmd.Run(); err != nil {
		log.Fatal(err)
	}
	log.Printf("Downloaded artifact: %s", artifactName)

	tarCmd := exec.Command("tar", "xf", artifactName)
	if err := tarCmd.Run(); err != nil {
		log.Fatal(err)
	}

	cockroachPath := fmt.Sprintf("./cockroach-%s.%s/cockroach", version, platform)

	ctx := context.Background()
	storageClient, err := storage.NewClient(ctx)
	if err != nil {
		log.Fatalf("creating GCS client: %v", err)
	}
	defer func() { _ = storageClient.Close() }()

	// Trigger the panic and clean up the resulting Sentry issue under a global
	// lock so parallel releases don't clobber each other (see lock.go). The work
	// lives in a helper that returns errors rather than calling log.Fatal, so its
	// deferred lock release always runs; only after it returns do we turn a
	// failure into the fatal exit.
	if err := triggerPanicAndCleanup(ctx, storageClient, sentryToken, cockroachPath, version); err != nil {
		log.Fatalf("sentry panic and cleanup failed: %v", err)
	}

	// After handling Sentry issues, search GitHub issues
	githubToken := os.Getenv("GITHUB_TOKEN")
	if githubToken == "" {
		log.Println("Warning: GITHUB_TOKEN not set, GitHub API requests may be rate limited")
	}

	githubIssues, err := findGitHubIssues(githubToken, version)
	if err != nil {
		log.Printf("Error finding GitHub issues: %v", err)
	} else {
		log.Printf("Found %d GitHub issues", len(githubIssues))
		for _, issue := range githubIssues {
			log.Printf("GitHub Issue #%d: %s\n  URL: %s\n  Created: %s",
				issue.Number, issue.Title, issue.HTMLURL, issue.CreatedAt)
		}
	}
}

// triggerPanicAndCleanup triggers the demo panic and then finds and deletes the
// resulting Sentry issue, holding the global sentry-panic lock for the whole
// sequence so that releases running in parallel do not clobber each other's
// issues (see lock.go for why). The lock is released via defer before this
// function returns, so the caller may log.Fatal on the returned error without
// leaking the lock.
func triggerPanicAndCleanup(
	ctx context.Context, storageClient *storage.Client, sentryToken, cockroachPath, version string,
) error {
	// AcquiredAt is intentionally left unset here: acquireSentryLock stamps it on
	// the attempt that actually wins the lock, so the TTL measures held duration
	// rather than time spent waiting (see acquireSentryLock).
	release, err := acquireSentryLock(ctx, storageClient, lockMetadata{
		Version: version,
		RunID:   runID(),
	})
	if err != nil {
		return errors.Wrap(err, "acquiring sentry-panic lock")
	}
	defer release()

	// crdb_internal.force_panic is ungated in this release series, so trigger
	// the panic directly. (The allow_unsafe_internals session variable that
	// gates it on later releases does not exist here.)
	panicStart := timeutil.Now()
	panicCtx, cancel := context.WithTimeout(ctx, panicCommandTimeout)
	defer cancel()
	panicCmd := exec.CommandContext(panicCtx, cockroachPath, "demo", "--insecure", "-e",
		"select crdb_internal.force_panic('testing');")
	out, runErr := panicCmd.CombinedOutput()
	output := string(out)
	log.Printf("panic command output: %s", output)
	if panicCtx.Err() != nil {
		return errors.Newf("panic command timed out after %s (output: %q)", panicCommandTimeout, output)
	}

	// force_panic crashes the single-process demo, so a non-zero exit (an
	// *exec.ExitError) is the expected, successful outcome and its exit code is
	// deliberately ignored. Any other error means the command never ran to
	// completion — a missing/unexecutable binary, wrong working directory, etc. —
	// so no panic (and no Sentry event) was produced.
	var exitErr *exec.ExitError
	if runErr != nil && !errors.As(runErr, &exitErr) {
		return errors.Wrapf(runErr, "running panic command (output: %q)", output)
	}

	eventID, err := eventIDFromPanicOutput(output)
	if err != nil {
		return err
	}
	issueID, err := waitForSentryIssue(
		ctx, sentryAPIURL, sentryToken, eventID, sentryIngestTimeout, sentryPollInterval)
	if err != nil {
		return err
	}
	log.Printf("Sentry ingested event %s as issue %s", eventID, issueID)

	// Delete the issue so the next release's panic opens a new one, but only if
	// this run's panic opened it: an older issue the event was grouped into may
	// hold real crash reports. Fail rather than skip, since later panics will keep
	// landing in that issue until someone deletes it by hand.
	firstSeen, err := fetchIssueFirstSeen(ctx, sentryAPIURL, sentryToken, issueID)
	if err != nil {
		return errors.Wrapf(err, "fetching Sentry issue %s", issueID)
	}
	if !issueOpenedByThisRun(firstSeen, panicStart) {
		return errors.Newf("Sentry grouped event %s into issue %s, first seen at %s, before this "+
			"run's panic; delete that issue in Sentry if it only holds release-check panics, "+
			"then re-run this job",
			eventID, issueID, firstSeen.Format(time.RFC3339))
	}
	if err := deleteSentryIssue(ctx, sentryAPIURL, sentryToken, issueID); err != nil {
		return errors.Wrapf(err, "deleting Sentry issue %s", issueID)
	}
	log.Printf("Successfully deleted Sentry issue %s", issueID)
	return nil
}

// runID returns a best-effort identifier for the current release run. It is used
// only in lock metadata, to make it easy to see which run holds the lock.
func runID() string {
	if id := os.Getenv("GITHUB_RUN_ID"); id != "" {
		return id
	}
	if h, err := os.Hostname(); err == nil {
		return h
	}
	return "unknown"
}
