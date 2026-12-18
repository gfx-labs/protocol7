package build

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"path"
	"strings"
	"sync"

	"github.com/gfx-labs/protocol7/pkg/transport/githubapi"
)

// Gateway opens an mTLS connection to PDP as this workload.
// egress.Egress satisfies it.
type Gateway interface {
	DialGateway(ctx context.Context) (net.Conn, error)
}

// Forwarder is an in-process stand-in for `pdp forward`: a loopback listener
// whose connections are copied to PDP, so that git, which cannot present a
// client certificate to a proxy, reaches PDP as the builder.
type Forwarder struct {
	listener net.Listener
	gateway  Gateway
	wait     sync.WaitGroup
}

// NewForwarder listens on a free loopback port.
func NewForwarder(gateway Gateway) (*Forwarder, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	return &Forwarder{listener: listener, gateway: gateway}, nil
}

// ProxyURL is what HTTPS_PROXY should be for a subprocess.
func (f *Forwarder) ProxyURL() string { return "http://" + f.listener.Addr().String() }

// Serve copies each accepted connection to PDP until the listener closes.
func (f *Forwarder) Serve(ctx context.Context) error {
	for {
		local, err := f.listener.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				f.wait.Wait()
				return nil
			}
			return err
		}
		f.wait.Add(1)
		go func() {
			defer f.wait.Done()
			defer local.Close()
			remote, err := f.gateway.DialGateway(ctx)
			if err != nil {
				return
			}
			defer remote.Close()
			done := make(chan struct{}, 2)
			go func() { _, _ = io.Copy(remote, local); done <- struct{}{} }()
			go func() { _, _ = io.Copy(local, remote); done <- struct{}{} }()
			<-done
		}()
	}
}

// Close stops accepting connections.
func (f *Forwarder) Close() error { return f.listener.Close() }

type gitTreeEntry struct {
	Path string `json:"path"`
	Mode string `json:"mode"`
	Type string `json:"type"`
	SHA  string `json:"sha"`
}

func (e gitTreeEntry) opaqueID() string {
	return e.Mode + ":" + e.Type + ":" + e.SHA
}

func isManifestPath(p string) bool {
	if !strings.HasPrefix(p, "kubernetes/") {
		return false
	}
	ext := path.Ext(p)
	return ext == ".yaml" || ext == ".yml"
}

func (e gitTreeEntry) isRegularManifest() bool {
	return e.Type == "blob" && e.Mode == "100644" && isManifestPath(e.Path)
}

func (e gitTreeEntry) isWritableManifest() bool {
	return e.Type == "blob" && (e.Mode == "100644" || e.Mode == "100755") && isManifestPath(e.Path)
}

// fetchGitTree lists every non-tree entry of a commit via the recursive GitHub
// trees API, returning the root tree SHA and the entries indexed by path.
func fetchGitTree(ctx context.Context, client *githubapi.Client, repository, commit string) (string, map[string]gitTreeEntry, error) {
	var listing struct {
		SHA       string         `json:"sha"`
		Truncated bool           `json:"truncated"`
		Tree      []gitTreeEntry `json:"tree"`
	}
	if err := client.Do(ctx, "GET", "/repos/"+repository+"/git/trees/"+commit+"?recursive=1", nil, &listing); err != nil {
		return "", nil, githubapi.Settle(err)
	}
	if listing.Truncated {
		return "", nil, fmt.Errorf("build: tree of %s at %s is truncated", repository, commit)
	}
	entries := make(map[string]gitTreeEntry, len(listing.Tree))
	for _, entry := range listing.Tree {
		if entry.Type != "tree" {
			entries[entry.Path] = entry
		}
	}
	return listing.SHA, entries, nil
}

// fetchGitBlob reads and base64-decodes a blob from the GitHub git data API.
func fetchGitBlob(ctx context.Context, client *githubapi.Client, repository, sha string) (string, error) {
	var blob struct {
		Content  string `json:"content"`
		Encoding string `json:"encoding"`
	}
	if err := client.Do(ctx, "GET", "/repos/"+repository+"/git/blobs/"+sha, nil, &blob); err != nil {
		return "", githubapi.Settle(err)
	}
	if blob.Encoding != "base64" {
		return "", fmt.Errorf("build: unsupported blob encoding %q", blob.Encoding)
	}
	content, err := base64.StdEncoding.DecodeString(strings.ReplaceAll(blob.Content, "\n", ""))
	if err != nil {
		return "", fmt.Errorf("build: decode blob %s: %w", sha, err)
	}
	return string(content), nil
}

// fetchManifestTreePair reads two commits' trees for pin comparison. Non-manifest
// entries are kept as opaque mode:type:sha identities so additions, deletions,
// mode changes and changes outside kubernetes/ YAML fail closed. When diffOnly is
// true, unchanged manifest blobs are also kept as opaque identities to avoid
// fetching blobs that did not change.
func fetchManifestTreePair(ctx context.Context, client *githubapi.Client, repository, base, head string, diffOnly bool) (map[string]string, map[string]string, error) {
	_, before, err := fetchGitTree(ctx, client, repository, base)
	if err != nil {
		return nil, nil, err
	}
	_, after, err := fetchGitTree(ctx, client, repository, head)
	if err != nil {
		return nil, nil, err
	}
	blobs := make(map[string]string)
	materialize := func(entries, others map[string]gitTreeEntry) (map[string]string, error) {
		out := make(map[string]string, len(entries))
		for name, entry := range entries {
			if !entry.isRegularManifest() {
				out[name] = entry.opaqueID()
				continue
			}
			if diffOnly {
				if other, ok := others[name]; ok && other == entry {
					out[name] = entry.opaqueID()
					continue
				}
			}
			content, cached := blobs[entry.SHA]
			if !cached {
				content, err = fetchGitBlob(ctx, client, repository, entry.SHA)
				if err != nil {
					return nil, err
				}
				blobs[entry.SHA] = content
			}
			out[name] = content
		}
		return out, nil
	}
	beforeFiles, err := materialize(before, after)
	if err != nil {
		return nil, nil, err
	}
	afterFiles, err := materialize(after, before)
	if err != nil {
		return nil, nil, err
	}
	return beforeFiles, afterFiles, nil
}

// GitHubTree lists a commit's tree with the GitHub trees API.
func GitHubTree(github *githubapi.Client) func(ctx context.Context, repository, commit string) (map[string]string, error) {
	return func(ctx context.Context, repository, commit string) (map[string]string, error) {
		_, entries, err := fetchGitTree(ctx, github, repository, commit)
		if err != nil {
			return nil, err
		}
		files := make(map[string]string, len(entries))
		for name, entry := range entries {
			files[name] = entry.SHA
		}
		return files, nil
	}
}
