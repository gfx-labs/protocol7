package session

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// gitCacheName is the directory of Config.Root that holds the bare copies of
// the repositories the machine has cloned. It is beside "sessions" and on the
// same volume, which is what lets a clone share its objects.
const gitCacheName = "git-cache"

func (m *Manager) gitCacheDir() string { return filepath.Join(m.config.Root, gitCacheName) }

// cloneInput makes a clone of repository at destination, with the default
// branch checked out and origin pointing at repository.
//
// With a cache root the machine keeps one bare copy of each repository,
// fetched under a lock, and clones from it with git's local clone, which links
// the object files instead of copying them. A clone then costs a fetch of what
// is new and a checkout, and the packfiles of every session's clone of one
// repository are the same files: a block-level deduplicating volume would
// have to find them in separate packs, which it does poorly, because each
// clone's pack is laid out by its own fetch.
//
// It does not use "git clone --reference". That records the cache's path in
// the clone's objects/info/alternates, and a snapshot restored on another
// worker (or after the cache was lost) would hold a repository whose objects
// are missing. Linked objects are ordinary files in the clone: git only ever
// writes an object file once, and a gc or prune in either repository removes
// its own link and not the other's.
//
// If the cache fails (a full disk, a copy that cannot be updated), the clone
// is made from the network as it was before the cache, so that a cache never
// makes an input fail that would have worked.
func cloneInput(ctx context.Context, cacheRoot, repository, destination string) error {
	if cacheRoot != "" {
		err := cloneFromCache(ctx, cacheRoot, repository, destination)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return err
		}
		if err := os.RemoveAll(destination); err != nil {
			return err
		}
	}
	_, err := git(ctx, "", "clone", "--quiet", repository, destination)
	return err
}

func cloneFromCache(ctx context.Context, cacheRoot, repository, destination string) error {
	cacheRoot, err := filepath.Abs(cacheRoot)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(cacheRoot, 0o700); err != nil {
		return err
	}
	sum := sha256.Sum256([]byte(repository))
	key := hex.EncodeToString(sum[:16])
	bare := filepath.Join(cacheRoot, key+".git")

	// The lock covers the update and the local clone: a gc of the cache
	// must not remove a pack while the clone links it.
	unlock, err := lockFile(ctx, filepath.Join(cacheRoot, key+".lock"))
	if err != nil {
		return err
	}
	err = refreshCache(ctx, bare, repository)
	if err == nil {
		_, err = git(ctx, "", "clone", "--quiet", "--no-checkout", bare, destination)
	}
	unlock()
	if err != nil {
		return err
	}

	// The clone's origin is the repository the input named, not the cache.
	// A relative path is made absolute, as "git clone" does.
	origin := repository
	if _, err := os.Stat(repository); err == nil {
		if origin, err = filepath.Abs(repository); err != nil {
			return err
		}
	}
	if _, err := git(ctx, destination, "remote", "set-url", "origin", origin); err != nil {
		return err
	}
	// The checkout is outside the lock. reset keeps the branch the clone
	// made, as a clone that checked out would have.
	_, err = git(ctx, destination, "reset", "--quiet", "--hard")
	return err
}

// refreshCache brings the bare copy at path up to date with repository,
// making it first if it is not there. It must run under the copy's lock.
func refreshCache(ctx context.Context, bare, repository string) error {
	if _, err := os.Stat(bare); err != nil {
		if !os.IsNotExist(err) {
			return err
		}
		// Cloned beside the final name, so that a clone that was cut short
		// is never taken for a copy.
		partial := bare + ".partial"
		if err := os.RemoveAll(partial); err != nil {
			return err
		}
		if _, err := git(ctx, "", "clone", "--quiet", "--bare", repository, partial); err != nil {
			os.RemoveAll(partial)
			return err
		}
		return os.Rename(partial, bare)
	}
	// Branches and tags only. Hidden refs such as pull requests are fetched
	// into a session's clone when an input names one. Nothing is pruned from
	// the object store: a clone that links an object keeps it either way,
	// and gc's own two-week grace covers the rest.
	if _, err := git(ctx, bare, "-c", "gc.autoDetach=false", "fetch", "--quiet", "--prune", "--tags", "--force", "origin", "+refs/heads/*:refs/heads/*"); err != nil {
		return err
	}
	// A repository that renamed its default branch would leave the copy's
	// HEAD on a ref that is gone, and a clone of it would check out nothing.
	if out, err := git(ctx, bare, "ls-remote", "--symref", "origin", "HEAD"); err == nil {
		if ref, ok := strings.CutPrefix(strings.SplitN(out, "\n", 2)[0], "ref: "); ok {
			if name, _, _ := strings.Cut(ref, "\t"); strings.HasPrefix(name, "refs/heads/") {
				if current, err := git(ctx, bare, "symbolic-ref", "HEAD"); err != nil || current != name {
					if _, err := git(ctx, bare, "symbolic-ref", "HEAD", name); err != nil {
						return fmt.Errorf("point the copy's HEAD at %s: %w", name, err)
					}
				}
			}
		}
	}
	return nil
}
