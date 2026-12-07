package session

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/gfx-labs/protocol7/pkg/domain"
)

func runGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	command := exec.Command("git", args...)
	command.Dir = dir
	command.Env = append(os.Environ(),
		"GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@example.com",
		"GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@example.com",
		"GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_SYSTEM=/dev/null")
	out, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("git %v: %v: %s", args, err, out)
	}
	return strings.TrimSpace(string(out))
}

// remote makes a bare repository with one commit on main, and a working copy
// to push more from.
func remote(t *testing.T) (bare, work string) {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not installed")
	}
	root := t.TempDir()
	bare = filepath.Join(root, "remote.git")
	work = filepath.Join(root, "work")
	runGit(t, root, "init", "--quiet", "--bare", "--initial-branch=main", bare)
	runGit(t, root, "clone", "--quiet", bare, work)
	commit(t, work, "a.txt", "one")
	runGit(t, work, "push", "--quiet", "origin", "HEAD:main")
	return bare, work
}

func commit(t *testing.T, work, name, content string) string {
	t.Helper()
	if err := os.WriteFile(filepath.Join(work, name), []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit(t, work, "add", name)
	runGit(t, work, "commit", "--quiet", "-m", content)
	return runGit(t, work, "rev-parse", "HEAD")
}

func packs(t *testing.T, repo string) []string {
	t.Helper()
	found, err := filepath.Glob(filepath.Join(repo, ".git", "objects", "pack", "*.pack"))
	if err != nil {
		t.Fatal(err)
	}
	return found
}

func sameFile(t *testing.T, a, b string) bool {
	t.Helper()
	infoA, err := os.Stat(a)
	if err != nil {
		t.Fatal(err)
	}
	infoB, err := os.Stat(b)
	if err != nil {
		t.Fatal(err)
	}
	return os.SameFile(infoA, infoB) && infoA.Sys().(*syscall.Stat_t).Nlink > 1
}

func TestCloneFromTheCacheLinksObjectsAndKeepsTheRealOrigin(t *testing.T) {
	bare, work := remote(t)
	cache := filepath.Join(t.TempDir(), "cache")
	ctx := context.Background()

	first := t.TempDir()
	got, err := materialize(ctx, first, cache, domain.Input{Kind: domain.InputGitClone, Repository: bare, Destination: "/work/repo"})
	if err != nil {
		t.Fatal(err)
	}
	head := runGit(t, work, "rev-parse", "HEAD")
	if got.Commit != head {
		t.Fatalf("commit %s, want %s", got.Commit, head)
	}
	repo := filepath.Join(first, "work", "repo")
	if origin := runGit(t, repo, "remote", "get-url", "origin"); origin != bare {
		t.Fatalf("origin %q, want the real remote %q", origin, bare)
	}
	if runGit(t, repo, "branch", "--show-current") != "main" {
		t.Fatal("the clone is not on main")
	}
	if content, _ := os.ReadFile(filepath.Join(repo, "a.txt")); string(content) != "one" {
		t.Fatalf("a.txt is %q", content)
	}
	if _, err := os.Stat(filepath.Join(repo, ".git", "objects", "info", "alternates")); err == nil {
		t.Fatal("the clone borrows objects from the cache; a snapshot restored elsewhere would lose them")
	}

	// A commit pushed since is in the next clone, and two clones share files.
	pushed := commit(t, work, "b.txt", "two")
	runGit(t, work, "push", "--quiet", "origin", "HEAD:main")
	second := t.TempDir()
	got, err = materialize(ctx, second, cache, domain.Input{Kind: domain.InputGitClone, Repository: bare, Destination: "/work/repo"})
	if err != nil {
		t.Fatal(err)
	}
	if got.Commit != pushed {
		t.Fatalf("second clone at %s, want the new commit %s", got.Commit, pushed)
	}
	caches, _ := filepath.Glob(filepath.Join(cache, "*.git"))
	if len(caches) != 1 {
		t.Fatalf("cache copies %v, want one for one repository", caches)
	}
	shared := 0
	loose, _ := filepath.Glob(filepath.Join(second, "work", "repo", ".git", "objects", "??", "*"))
	for _, path := range loose {
		relative, _ := filepath.Rel(filepath.Join(second, "work", "repo", ".git"), path)
		if _, err := os.Stat(filepath.Join(caches[0], relative)); err == nil && sameFile(t, path, filepath.Join(caches[0], relative)) {
			shared++
		}
	}
	for _, path := range packs(t, filepath.Join(second, "work", "repo")) {
		if sameFile(t, path, filepath.Join(caches[0], "objects", "pack", filepath.Base(path))) {
			shared++
		}
	}
	if shared == 0 {
		t.Fatal("no object file of the clone is a link to the cache's")
	}

	// Pruning and repacking the cache must not harm the clone made from it.
	runGit(t, caches[0], "gc", "--quiet", "--prune=now")
	runGit(t, filepath.Join(second, "work", "repo"), "fsck", "--strict")
}

func TestCloneFromTheCacheResolvesARef(t *testing.T) {
	bare, work := remote(t)
	runGit(t, work, "checkout", "--quiet", "-b", "feature")
	feature := commit(t, work, "f.txt", "feature")
	runGit(t, work, "push", "--quiet", "origin", "feature")
	cache := filepath.Join(t.TempDir(), "cache")
	workspace := t.TempDir()

	got, err := materialize(context.Background(), workspace, cache, domain.Input{
		Kind: domain.InputGitClone, Repository: bare, Destination: "repo", Ref: "feature", Branch: "chat/x",
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.Commit != feature {
		t.Fatalf("commit %s, want %s", got.Commit, feature)
	}
	if runGit(t, filepath.Join(workspace, "repo"), "branch", "--show-current") != "chat/x" {
		t.Fatal("the branch was not made")
	}
}

func TestDefaultBranchRenamedAtTheRemote(t *testing.T) {
	bare, work := remote(t)
	cache := filepath.Join(t.TempDir(), "cache")
	ctx := context.Background()
	input := domain.Input{Kind: domain.InputGitClone, Repository: bare, Destination: "repo"}
	if _, err := materialize(ctx, t.TempDir(), cache, input); err != nil {
		t.Fatal(err)
	}
	runGit(t, work, "push", "--quiet", "origin", "HEAD:refs/heads/trunk")
	runGit(t, bare, "symbolic-ref", "HEAD", "refs/heads/trunk")
	runGit(t, bare, "update-ref", "-d", "refs/heads/main")

	workspace := t.TempDir()
	if _, err := materialize(ctx, workspace, cache, input); err != nil {
		t.Fatal(err)
	}
	if runGit(t, filepath.Join(workspace, "repo"), "branch", "--show-current") != "trunk" {
		t.Fatal("the clone did not follow the remote's default branch")
	}
	if _, err := os.Stat(filepath.Join(workspace, "repo", "a.txt")); err != nil {
		t.Fatalf("nothing was checked out: %v", err)
	}
}

func TestConcurrentClonesOfOneRepository(t *testing.T) {
	bare, _ := remote(t)
	cache := filepath.Join(t.TempDir(), "cache")
	var group sync.WaitGroup
	errs := make(chan error, 8)
	for range 8 {
		group.Add(1)
		go func() {
			defer group.Done()
			_, err := materialize(context.Background(), t.TempDir(), cache, domain.Input{Kind: domain.InputGitClone, Repository: bare, Destination: "repo"})
			errs <- err
		}()
	}
	group.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Error(err)
		}
	}
}

func TestACacheThatCannotBeUsedFallsBackToTheNetworkClone(t *testing.T) {
	bare, _ := remote(t)
	// The cache root is a file, so no directory can be made in it.
	blocked := filepath.Join(t.TempDir(), "cache")
	if err := os.WriteFile(blocked, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	workspace := t.TempDir()
	if _, err := materialize(context.Background(), workspace, blocked, domain.Input{Kind: domain.InputGitClone, Repository: bare, Destination: "repo"}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(workspace, "repo", "a.txt")); err != nil {
		t.Fatal(err)
	}
}

func TestNoCacheRootClonesFromTheNetwork(t *testing.T) {
	bare, _ := remote(t)
	workspace := t.TempDir()
	if _, err := materialize(context.Background(), workspace, "", domain.Input{Kind: domain.InputGitClone, Repository: bare, Destination: "repo"}); err != nil {
		t.Fatal(err)
	}
	if origin := runGit(t, filepath.Join(workspace, "repo"), "remote", "get-url", "origin"); origin != bare {
		t.Fatalf("origin %q", origin)
	}
}
