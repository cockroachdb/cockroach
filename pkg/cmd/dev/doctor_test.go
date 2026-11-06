// Copyright 2026 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log"
	stdos "os"
	stdexec "os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cockroachdb/cockroach/pkg/cmd/dev/io/exec"
	"github.com/cockroachdb/cockroach/pkg/cmd/dev/io/os"
	"github.com/cockroachdb/cockroach/pkg/testutils/skip"
	"github.com/stretchr/testify/require"
)

// TestInstallGitHooks runs installGitHooks against real repos with a linked
// worktree, each checkout having its own githooks/pre-commit that appends the
// checkout's name to $HOOK_LOG.
func TestInstallGitHooks(t *testing.T) {
	// The test sets GIT_CONFIG_GLOBAL, which needs git 2.32. This branch's CI
	// image has an older git.
	version, _ := stdexec.Command("git", "version").Output()
	var major, minor int
	if _, err := fmt.Sscanf(string(version), "git version %d.%d", &major, &minor); err != nil ||
		major < 2 || (major == 2 && minor < 32) {
		skip.IgnoreLintf(t, "needs git 2.32 or later, found %q", strings.TrimSpace(string(version)))
	}
	writeHook := func(t *testing.T, dir, name string) {
		t.Helper()
		require.NoError(t, stdos.MkdirAll(dir, 0755))
		script := "#!/bin/sh\necho " + name + " >> \"$HOOK_LOG\"\n"
		require.NoError(t, stdos.WriteFile(filepath.Join(dir, "pre-commit"), []byte(script), 0755))
	}
	git := func(t *testing.T, dir string, args ...string) string {
		t.Helper()
		cmd := stdexec.Command("git", args...)
		cmd.Dir = dir
		out, err := cmd.CombinedOutput()
		require.NoError(t, err, "git %s: %s", strings.Join(args, " "), out)
		return strings.TrimSpace(string(out))
	}
	// setup creates the repo and its worktree with an empty global git config,
	// which the caller may overwrite.
	setup := func(t *testing.T) (tmp, mainDir, wt, globalConfig string) {
		t.Helper()
		// Keep an enclosing repo or git invocation (e.g. a hook running go test)
		// from leaking in.
		for _, k := range []string{
			"GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "GIT_CONFIG_PARAMETERS", "GIT_CONFIG_COUNT",
		} {
			t.Setenv(k, "")
			require.NoError(t, stdos.Unsetenv(k))
		}
		tmp = t.TempDir()
		globalConfig = filepath.Join(tmp, "gitconfig")
		require.NoError(t, stdos.WriteFile(globalConfig, nil, 0644))
		t.Setenv("GIT_CONFIG_GLOBAL", globalConfig)
		t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
		t.Setenv("HOOK_LOG", filepath.Join(tmp, "hook.log"))
		for _, role := range []string{"GIT_AUTHOR", "GIT_COMMITTER"} {
			t.Setenv(role+"_NAME", "test")
			t.Setenv(role+"_EMAIL", "test@example.com")
		}
		mainDir = filepath.Join(tmp, "main")
		git(t, tmp, "init", "-q", "-b", "master", mainDir)
		writeHook(t, filepath.Join(mainDir, "githooks"), "main")
		git(t, mainDir, "add", ".")
		git(t, mainDir, "commit", "-q", "--no-verify", "-m", "main")
		wt = filepath.Join(tmp, "wt")
		git(t, mainDir, "worktree", "add", "-q", "-b", "other", wt)
		writeHook(t, filepath.Join(wt, "githooks"), "wt")
		git(t, wt, "commit", "-q", "--no-verify", "-am", "wt")
		return tmp, mainDir, wt, globalConfig
	}
	// install runs installGitHooks from dir, as doctor does from the workspace,
	// and returns what it logged.
	install := func(t *testing.T, dir string) (string, error) {
		// Like t.Chdir, which needs Go 1.24: returning via a handle on the
		// old directory still works after a test deletes it.
		prev, openErr := stdos.Open(".")
		require.NoError(t, openErr)
		require.NoError(t, stdos.Chdir(dir))
		t.Cleanup(func() {
			defer prev.Close()
			require.NoError(t, prev.Chdir())
		})
		var logged bytes.Buffer
		defer log.SetOutput(log.Writer())
		log.SetOutput(&logged)
		logger := log.New(io.Discard, "", 0)
		d := &dev{
			log:  logger,
			exec: exec.New(exec.WithLogger(logger)),
			os:   os.New(os.WithLogger(logger)),
		}
		err := d.installGitHooks(context.Background())
		return logged.String(), err
	}

	t.Run("overrides global hooksPath", func(t *testing.T) {
		tmp, mainDir, wt, globalConfig := setup(t)
		globalHooks := filepath.Join(tmp, "global-hooks")
		writeHook(t, globalHooks, "global")
		require.NoError(t, stdos.WriteFile(globalConfig, []byte("[core]\n\thooksPath = "+globalHooks+"\n"), 0644))

		// Older doctors symlinked every hook into the shared hooks directory;
		// this one points into a worktree that has since been deleted. The other
		// link was not made by doctor and must survive.
		sharedHooks := filepath.Join(mainDir, ".git", "hooks")
		require.NoError(t, stdos.MkdirAll(sharedHooks, 0755))
		legacyLink := filepath.Join(sharedHooks, "pre-commit")
		require.NoError(t, stdos.Symlink(filepath.Join(tmp, "deleted", "githooks", "pre-commit"), legacyLink))
		userLink := filepath.Join(sharedHooks, "post-commit")
		require.NoError(t, stdos.Symlink(filepath.Join(tmp, "elsewhere", "post-commit"), userLink))

		logged, err := install(t, wt)
		require.NoError(t, err)
		require.Contains(t, logged, "overriding core.hooksPath="+globalHooks+" with githooks")
		require.Equal(t, gitHooksPath, git(t, mainDir, "config", "--local", "core.hooksPath"))
		require.FileExists(t, filepath.Join(globalHooks, "pre-commit"))
		_, err = stdos.Lstat(legacyLink)
		require.ErrorIs(t, err, stdos.ErrNotExist)
		_, err = stdos.Lstat(userLink)
		require.NoError(t, err)

		logged, err = install(t, mainDir)
		require.NoError(t, err)
		require.Empty(t, logged)

		// Each worktree runs its own branch's hooks, and removing the worktree
		// doctor first ran in leaves the others working.
		git(t, mainDir, "commit", "-q", "--allow-empty", "-m", "a")
		git(t, wt, "commit", "-q", "--allow-empty", "-m", "b")
		git(t, mainDir, "worktree", "remove", "--force", wt)
		git(t, mainDir, "commit", "-q", "--allow-empty", "-m", "c")
		got, err := stdos.ReadFile(filepath.Join(tmp, "hook.log"))
		require.NoError(t, err)
		require.Equal(t, "main\nwt\nmain\n", string(got))
	})

	t.Run("sets unset hooksPath", func(t *testing.T) {
		_, mainDir, wt, _ := setup(t)
		logged, err := install(t, wt)
		require.NoError(t, err)
		require.Empty(t, logged)
		require.Equal(t, gitHooksPath, git(t, mainDir, "config", "--local", "core.hooksPath"))
	})

	t.Run("fails when a higher scope still wins", func(t *testing.T) {
		_, mainDir, wt, _ := setup(t)
		t.Setenv("GIT_CONFIG_COUNT", "1")
		t.Setenv("GIT_CONFIG_KEY_0", "core.hooksPath")
		t.Setenv("GIT_CONFIG_VALUE_0", "elsewhere")
		_, err := install(t, wt)
		require.ErrorContains(t, err, "core.hooksPath is still elsewhere after setting it to githooks")
		require.Equal(t, gitHooksPath, git(t, mainDir, "config", "--local", "core.hooksPath"))
	})

	for _, tc := range []struct {
		name   string
		remove func(t *testing.T, wt string)
	}{
		{
			// What an older doctor leaves behind once core.hooksPath is set.
			name: "fails when githooks is emptied",
			remove: func(t *testing.T, wt string) {
				require.NoError(t, stdos.RemoveAll(filepath.Join(wt, "githooks")))
				require.NoError(t, stdos.Mkdir(filepath.Join(wt, "githooks"), 0755))
			},
		},
		{
			// What switching an emptied worktree to another branch leaves behind.
			name: "fails when some hooks are deleted",
			remove: func(t *testing.T, wt string) {
				require.NoError(t, stdos.WriteFile(filepath.Join(wt, "githooks", "README"), nil, 0644))
				git(t, wt, "add", "githooks")
				git(t, wt, "commit", "-q", "--no-verify", "-m", "readme")
				require.NoError(t, stdos.Remove(filepath.Join(wt, "githooks", "pre-commit")))
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, mainDir, wt, _ := setup(t)
			tc.remove(t, wt)
			_, err := install(t, wt)
			require.ErrorContains(t, err, "restore them with `git checkout -- githooks`")
			require.Equal(t, gitHooksPath, git(t, mainDir, "config", "--local", "core.hooksPath"))

			git(t, wt, "checkout", "--", "githooks")
			_, err = install(t, wt)
			require.NoError(t, err)
		})
	}

	t.Run("reports the failing git command and its stderr", func(t *testing.T) {
		tmp, _, _, _ := setup(t)
		notRepo := filepath.Join(tmp, "not-a-repo")
		require.NoError(t, stdos.MkdirAll(notRepo, 0755))
		t.Setenv("GIT_CEILING_DIRECTORIES", tmp)
		_, err := install(t, notRepo)
		require.ErrorContains(t, err, "git config --local core.hooksPath githooks: exit status")
		require.ErrorContains(t, err, "fatal:")
	})
}
