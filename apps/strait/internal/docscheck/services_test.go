package docscheck

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// serviceImages is the one release of every service Strait ships, develops
// against and tests against. An upgrade changes this list and every place the
// test below then names.
var serviceImages = map[string]string{
	"adminer":                      "6.3.2",
	"clickhouse/clickhouse-server": "26.11.16.15-alpine",
	"edoburu/pgbouncer":            "v1.26.1-p0",
	"grafana/grafana":              "13.4.0",
	"postgres":                     "19.0-alpine",
	"prom/prometheus":              "v3.16.0",
	"redis":                        "8.12.2-alpine",
	"redis/redisinsight":           "3.10.2",
}

// otherReleases are the references that name another release on purpose.
var otherReleases = map[string]string{
	// The server migrations must refuse.
	"apps/strait/internal/store/migrations_integration_test.go": "postgres:18.7-alpine",
}

// locallyBuiltImages are built from this checkout, so they have no release.
var locallyBuiltImages = []string{
	"${STRAIT_APP_IMAGE:-strait-app-selfhost:local}",
	"${STRAIT_IMAGE:-strait-selfhost:local}",
	"strait-dev-local:latest",
}

var (
	// A reference starts a word, or follows the ":-" of a shell default. A URL
	// host such as redis://redis:6379 follows a slash or an at sign.
	serviceRefRE = regexp.MustCompile(`(?:^|:-|[^\w./@:-])(adminer|clickhouse/clickhouse-server|edoburu/pgbouncer|grafana/grafana|postgres|prom/prometheus|redis/redisinsight|redis):(v?\d[\w.-]*|latest)`)
	// An image named by a compose file or a workflow service.
	yamlImageRE = regexp.MustCompile(`(?m)^\s+(?:- )?image:\s*(?:&[\w-]+\s+)?["']?([^"'\s#]+)`)
	// An image named by Go code that starts a container.
	goImageRE = regexp.MustCompile(`(?:\b\w*[Ii]mage\w*\s*(?::|=)\s*|\.Run\(ctx,\s*)"([a-z0-9./-]+:[\w.-]+)"`)
)

// Directories the walk leaves out. skippedNames hold dependencies and build
// output wherever they are. skippedPaths hold the private plan repository,
// frozen migrations and recorded measurements, which name the releases they ran
// on.
var (
	skippedNames = []string{".cache", ".git", ".output", ".strait", ".turbo", "dist", "node_modules"}
	skippedPaths = []string{"docs", "apps/strait/docs/perf", "apps/strait/migrations", "apps/strait/test/loadtest/sysbench/ledger"}
)

func serviceFiles(t *testing.T) []string {
	t.Helper()
	root := filepath.Join("..", "..", "..", "..")
	var files []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if d.IsDir() {
			if slices.Contains(skippedPaths, rel) || slices.Contains(skippedNames, d.Name()) {
				return filepath.SkipDir
			}
			return nil
		}
		if !d.Type().IsRegular() || rel == "CHANGELOG.md" || rel == "apps/strait/internal/docscheck/services_test.go" {
			return nil
		}
		switch filepath.Ext(rel) {
		case ".go", ".md", ".mdx", ".mjs", ".sh", ".ts", ".yaml", ".yml":
		default:
			if name := d.Name(); name != "Makefile" && !strings.HasSuffix(name, "Dockerfile") {
				return nil
			}
		}
		files = append(files, rel)
		return nil
	})
	require.NoError(t, err)
	return files
}

func TestTOOL057_ServiceImagesMatchEverywhere(t *testing.T) {
	t.Parallel()

	t.Run("every release is an exact version", func(t *testing.T) {
		t.Parallel()
		exact := regexp.MustCompile(`^v?\d+\.\d+(\.\d+)*(-[a-z0-9]+)?$`)
		for repo, tag := range serviceImages {
			assert.Regexp(t, exact, tag, repo)
		}
	})

	t.Run("every reference names the listed release", func(t *testing.T) {
		t.Parallel()
		seen := map[string][]string{}
		for _, file := range serviceFiles(t) {
			content := string(repoFile(t, file))
			for line, text := range strings.Split(content, "\n") {
				for _, m := range serviceRefRE.FindAllStringSubmatch(text, -1) {
					repo, tag := m[1], m[2]
					if port, err := strconv.Atoi(tag); err == nil && port >= 1000 {
						continue
					}
					ref := repo + ":" + tag
					seen[file] = append(seen[file], ref)
					if otherReleases[file] == ref {
						continue
					}
					assert.Equal(t, repo+":"+serviceImages[repo], ref, "%s:%d", file, line+1)
				}
			}
		}

		for file, ref := range otherReleases {
			assert.Contains(t, seen[file], ref, "otherReleases names a reference %s no longer holds", file)
		}
		// The places that must agree. A file that stops naming its service would
		// otherwise pass by naming nothing.
		for file, repos := range map[string][]string{
			".github/workflows/crash.yml":                     {"postgres", "redis"},
			".github/workflows/e2e.yml":                       {"postgres", "redis"},
			".github/workflows/test.yml":                      {"postgres", "redis"},
			"apps/strait/docker-compose.yml":                  {"adminer", "redis/redisinsight"},
			"apps/strait/internal/testutil/testclickhouse.go": {"clickhouse/clickhouse-server"},
			"apps/strait/internal/testutil/testdb.go":         {"postgres"},
			"apps/strait/internal/testutil/testredis.go":      {"redis"},
			"apps/strait/monitoring/grafana/smoke.sh":         {"grafana/grafana"},
			"docker-compose.base.yml":                         {"postgres", "prom/prometheus", "redis"},
			"docker-compose.selfhost.yml":                     {"postgres"},
		} {
			for _, repo := range repos {
				assert.Contains(t, seen[file], repo+":"+serviceImages[repo], file)
			}
		}
	})

	t.Run("no container starts an image outside the list", func(t *testing.T) {
		t.Parallel()
		listed := slices.Clone(locallyBuiltImages)
		for repo, tag := range serviceImages {
			listed = append(listed, repo+":"+tag)
		}
		for _, file := range serviceFiles(t) {
			var re *regexp.Regexp
			switch {
			case strings.HasPrefix(file, ".github/workflows/"),
				strings.HasPrefix(filepath.Base(file), "docker-compose"):
				re = yamlImageRE
			case filepath.Ext(file) == ".go":
				re = goImageRE
			default:
				continue
			}
			for _, m := range re.FindAllStringSubmatch(string(repoFile(t, file)), -1) {
				image := m[1]
				// An alias or an expression names an image listed elsewhere.
				if strings.HasPrefix(image, "*") || strings.HasPrefix(image, "${{") || otherReleases[file] == image {
					continue
				}
				assert.Contains(t, listed, image, file)
			}
		}
	})

	t.Run("no workflow runs the suites on PostgreSQL 18", func(t *testing.T) {
		t.Parallel()
		_, err := os.Stat(filepath.Join("..", "..", "..", "..", ".github", "workflows", "test-postgres18.yml"))
		assert.ErrorIs(t, err, os.ErrNotExist, "only PostgreSQL 19 is supported")
	})
}
