package build

import (
	"fmt"
	"net/url"
	"path"
	"regexp"
	"strings"
)

var digestPattern = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

// pinLine matches a marked image line: the opt-in marker selects the image, not
// its old registry hostname. Group 2 is the reference, group 4 the image name.
var pinLine = regexp.MustCompile(`(?m)^([\t ]*(?:-[\t ]+)?(?:[a-z][a-z0-9-]*-)?image:[\t ]*)([^\s]+)([\t ]+#[\t ]*p7-image:[\t ]*([^\s]+)[\t ]*\r?)$`)

// PinFiles returns only changed files. Keys are repository-relative paths.
// Only marked image or <name>-image settings under kubernetes/ are rewritten.
// The marker and package must agree with the build result, even when migrating
// an existing ghcr pin. Every built image must have at least one matching pin.
func PinFiles(files map[string]string, registry string, images []Image) (map[string]string, error) {
	endpoint, err := url.Parse("https://" + registry)
	if err != nil || endpoint.Host != registry || endpoint.Hostname() == "" || endpoint.User != nil || endpoint.Path != "" || endpoint.RawQuery != "" || endpoint.Fragment != "" {
		return nil, fmt.Errorf("build: registry %q must be a host[:port]", registry)
	}
	byName := make(map[string]Image, len(images))
	for _, image := range images {
		if image.Name == "" || !packagePattern.MatchString(image.Package) || !digestPattern.MatchString(image.Digest) {
			return nil, fmt.Errorf("build: invalid image result %+v", image)
		}
		if _, exists := byName[image.Name]; exists {
			return nil, fmt.Errorf("build: duplicate image name %q", image.Name)
		}
		byName[image.Name] = image
	}
	pin := pinLine
	matched := make(map[string]bool, len(images))
	changed := make(map[string]string)
	for filename, contents := range files {
		if path.Clean(filename) != filename || !strings.HasPrefix(filename, "kubernetes/") {
			continue
		}
		var pinError error
		updated := pin.ReplaceAllStringFunc(contents, func(line string) string {
			parts := pin.FindStringSubmatch(line)
			image, known := byName[parts[4]]
			if !known {
				return line
			}
			_, reference, hasHost := strings.Cut(parts[2], "/")
			pkg, digest, hasDigest := strings.Cut(reference, "@")
			if !hasHost || !hasDigest || pkg != image.Package || !digestPattern.MatchString(digest) {
				pinError = fmt.Errorf("build: %s: marker %q must pin package %s by digest", filename, image.Name, image.Package)
				return line
			}
			matched[image.Name] = true
			return parts[1] + image.Reference(registry) + parts[3]
		})
		if pinError != nil {
			return nil, pinError
		}
		if updated != contents {
			changed[filename] = updated
		}
	}
	for _, image := range images {
		if !matched[image.Name] {
			return nil, fmt.Errorf("build: no kubernetes pin marked p7-image: %s for %s", image.Name, image.Package)
		}
	}
	return changed, nil
}

// PinOnly accepts exactly the rewrite produced by PinFiles from a trusted build.
// Callers must supply the complete file set, not a possibly truncated diff.
func PinOnly(before, after map[string]string, registry string, images []Image) error {
	if len(images) == 0 || len(before) != len(after) {
		return fmt.Errorf("build: pin-only change requires images and no added or removed files")
	}
	expected, err := PinFiles(before, registry, images)
	if err != nil {
		return err
	}
	if len(expected) == 0 {
		return fmt.Errorf("build: no image pins changed")
	}
	for filename, original := range before {
		want := original
		if updated, ok := expected[filename]; ok {
			want = updated
		}
		actual, ok := after[filename]
		if !ok || actual != want {
			return fmt.Errorf("build: %s differs from the trusted build's pin-only rewrite", filename)
		}
	}
	return nil
}

// IsPinRewrite says whether after differs from before only in the references
// of marked "# p7-image:" lines in YAML files under kubernetes/: the same files
// and modes, every other byte equal, and at least one marked reference changed.
// It is the shape of a pin pull request, whoever made it, and it does not look
// at which images or digests, so a push that is such a rewrite is not built
// into another one. Callers supply the complete tree, as PinOnly does: a file
// that is only in one of the trees is a different change.
func IsPinRewrite(before, after map[string]string) bool {
	if len(before) != len(after) {
		return false
	}
	changed := false
	for filename, original := range before {
		updated, ok := after[filename]
		if !ok {
			return false
		}
		if updated == original {
			continue
		}
		if !strings.HasPrefix(filename, "kubernetes/") || path.Clean(filename) != filename {
			return false
		}
		if normalizePins(original) != normalizePins(updated) {
			return false
		}
		changed = true
	}
	return changed
}

// normalizePins replaces the reference of each marked line with a constant.
func normalizePins(contents string) string {
	return pinLine.ReplaceAllStringFunc(contents, func(line string) string {
		parts := pinLine.FindStringSubmatch(line)
		return parts[1] + "<pin>" + parts[3]
	})
}
