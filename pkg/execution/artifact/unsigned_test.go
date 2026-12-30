package artifact

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/gfx-labs/protocol7/pkg/execution/snapshot/snapshottest"
)

// A pod that holds no key sends its requests unsigned, through a proxy that
// signs them. The proxy here only records them: the fake S3 takes any.
func TestUnsignedStoreSendsNoSignature(t *testing.T) {
	fake := snapshottest.Start(t)
	target, _ := url.Parse(fake.URL)
	var mu sync.Mutex
	var shapes []string
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" || r.URL.Query().Has("X-Amz-Signature") {
			t.Errorf("%s %s carries a signature", r.Method, r.URL)
		}
		keys := make([]string, 0, len(r.URL.Query()))
		for key := range r.URL.Query() {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		mu.Lock()
		shapes = append(shapes, r.Method+" "+r.URL.Path+" ?"+strings.Join(keys, ","))
		mu.Unlock()
		httputil.NewSingleHostReverseProxy(target).ServeHTTP(w, r)
	}))
	defer proxy.Close()

	blobs, err := NewS3(S3Config{Endpoint: strings.TrimPrefix(proxy.URL, "http://"), Bucket: snapshottest.Bucket, Unsigned: true})
	if err != nil {
		t.Fatal(err)
	}
	store := &Store{Blobs: blobs, TempDir: t.TempDir()}
	ctx := context.Background()
	// Large enough to be uploaded in parts.
	data := bytes.Repeat([]byte("artifact "), 3<<20)
	version, err := store.Save(ctx, "selfdev", "shots/one.png", "session s1", bytes.NewReader(data))
	if err != nil {
		t.Fatalf("save: %v", err)
	}
	if _, err := store.Lookup(ctx, "selfdev", "shots/one.png"); err != nil {
		t.Fatalf("lookup: %v", err)
	}
	entries, err := store.List(ctx, "selfdev", "shots/")
	if err != nil || len(entries) != 1 {
		t.Fatalf("list: %v, %v", entries, err)
	}
	file, cleanup, err := store.Fetch(ctx, version.Digest)
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	defer cleanup()
	if got, _ := io.ReadAll(file); !bytes.Equal(got, data) {
		t.Fatalf("fetched %d bytes, want %d", len(got), len(data))
	}
	mu.Lock()
	defer mu.Unlock()
	for _, shape := range shapes {
		t.Log(shape)
		if strings.Contains(shape, "location") {
			t.Errorf("asked for the bucket's location: %s", shape)
		}
	}
}

func TestUnsignedNeedsNoKey(t *testing.T) {
	if _, err := NewS3(S3Config{Endpoint: "s3.example:8333", Bucket: "b", Unsigned: true}); err != nil {
		t.Fatalf("unsigned: %v", err)
	}
	if _, err := NewS3(S3Config{Endpoint: "s3.example:8333", Bucket: "b"}); err == nil {
		t.Fatal("a signed store needs a key")
	}
}
