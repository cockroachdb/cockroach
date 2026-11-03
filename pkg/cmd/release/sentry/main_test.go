// Copyright 2026 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestEventIDFromPanicOutput(t *testing.T) {
	// Trimmed from a real v25.2.27 release run.
	const panicked = `*
* ERROR: a SQL panic has occurred while executing the following statement:
* SELECT crdb_internal.force_panic('testing')
*
* ERROR: a panic has occurred!
`
	const queued = "* ERROR: Queued as error ebaab435395c43869ee63c2f2e168111\n"
	for _, tc := range []struct {
		name    string
		out     string
		wantID  string
		wantErr string
	}{
		{"reported", panicked + queued, "ebaab435395c43869ee63c2f2e168111", ""},
		{"no panic", "ERROR: permission denied\n", "", "did not trigger a panic"},
		{"no event ID", panicked, "", "did not log a Sentry event ID"},
		{
			"flush timed out",
			panicked + queued + "* ERROR: Timeout trying to submit crash report\n",
			"", "could not send the panic to Sentry",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			id, err := eventIDFromPanicOutput(tc.out)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("expected an error containing %q, got %v", tc.wantErr, err)
			}
			if id != tc.wantID {
				t.Errorf("event ID = %q, want %q", id, tc.wantID)
			}
		})
	}
}

func TestWaitForSentryIssue(t *testing.T) {
	const eventID = "ebaab435395c43869ee63c2f2e168111"
	wantPath := fmt.Sprintf("/projects/%s/%s/events/%s/", sentryOrg, sentryProject, eventID)

	// serve answers successive requests with the given status codes, then with
	// the event once they run out.
	serve := func(t *testing.T, statuses ...int) *httptest.Server {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != wantPath {
				t.Errorf("unexpected path %q", r.URL.Path)
			}
			if got := r.Header.Get("Authorization"); got != "Bearer token" {
				t.Errorf("unexpected Authorization header %q", got)
			}
			if len(statuses) > 0 {
				w.WriteHeader(statuses[0])
				statuses = statuses[1:]
				return
			}
			fmt.Fprint(w, `{"eventID": "`+eventID+`", "groupID": "7827662587"}`)
		}))
		t.Cleanup(srv.Close)
		return srv
	}
	wait := func(srv *httptest.Server, timeout time.Duration) (string, error) {
		return waitForSentryIssue(
			context.Background(), srv.URL, "token", eventID, timeout, time.Millisecond)
	}

	t.Run("ingested after retries", func(t *testing.T) {
		srv := serve(t,
			http.StatusNotFound, http.StatusBadGateway, http.StatusTooManyRequests, http.StatusNotFound)
		got, err := wait(srv, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if got != "7827662587" {
			t.Errorf("issue = %q, want 7827662587", got)
		}
	})

	t.Run("never ingested", func(t *testing.T) {
		// Far more 404s than fit in the timeout, so only the deadline can end the
		// wait.
		srv := serve(t, slices.Repeat([]int{http.StatusNotFound}, 1000)...)
		_, err := wait(srv, 20*time.Millisecond)
		if err == nil || !strings.Contains(err.Error(), "event "+eventID+" still unavailable") {
			t.Errorf("expected an ingest timeout, got %v", err)
		}
	})

	t.Run("permission error is not retried", func(t *testing.T) {
		srv := serve(t, http.StatusForbidden)
		_, err := wait(srv, time.Minute)
		if err == nil || !strings.Contains(err.Error(), "403") {
			t.Errorf("expected a 403 error, got %v", err)
		}
	})
}

func TestIssueOpenedByThisRun(t *testing.T) {
	panicStart := time.Date(2026, 11, 3, 21, 16, 53, 0, time.UTC)
	for _, tc := range []struct {
		name      string
		firstSeen time.Time
		want      bool
	}{
		{"after the panic", panicStart.Add(time.Second), true},
		{"clock skew", panicStart.Add(-30 * time.Second), true},
		{"slack boundary", panicStart.Add(-time.Minute), true},
		{"just past slack", panicStart.Add(-time.Minute - time.Second), false},
		{"older issue", panicStart.Add(-time.Hour), false},
		{"unknown", time.Time{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := issueOpenedByThisRun(tc.firstSeen, panicStart); got != tc.want {
				t.Errorf("issueOpenedByThisRun(%s) = %v, want %v", tc.firstSeen, got, tc.want)
			}
		})
	}
}

func TestFetchIssueFirstSeen(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/issues/7827662587/" {
			t.Errorf("unexpected path %q", r.URL.Path)
		}
		fmt.Fprint(w, `{"id": "7827662587", "firstSeen": "2026-11-03T21:16:54.123000Z"}`)
	}))
	defer srv.Close()

	got, err := fetchIssueFirstSeen(context.Background(), srv.URL, "token", "7827662587")
	if err != nil {
		t.Fatal(err)
	}
	if want := time.Date(2026, 11, 3, 21, 16, 54, 123000000, time.UTC); !got.Equal(want) {
		t.Errorf("firstSeen = %s, want %s", got, want)
	}
}
