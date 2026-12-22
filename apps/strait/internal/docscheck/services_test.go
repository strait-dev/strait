package docscheck

import (
	"go/ast"
	"go/parser"
	"go/token"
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
	"postgres":                     "19.0",
	"prom/prometheus":              "v3.17.0",
	"redis":                        "8.12.2-alpine",
	"redis/redisinsight":           "3.10.2",
}

// otherReleases are the references that name another release on purpose.
var otherReleases = map[string]string{
	// The server migrations must refuse.
	"apps/strait/internal/store/migrations_integration_test.go": "postgres:18.7",
}

// locallyBuiltImages are built from this checkout, so they have no release.
var locallyBuiltImages = []string{
	"${STRAIT_APP_IMAGE:-strait-app-selfhost:local}",
	"${STRAIT_IMAGE:-strait-selfhost:local}",
	"strait-app:ci",
	"strait-dev-local:latest",
}

// otherImages are started by a command and run no service.
var otherImages = []string{
	// Runs the strait binary of the chaos stack.
	"alpine:3.23",
}

// serviceNames matches the repositories of serviceImages in a pattern.
const serviceNames = `adminer|clickhouse/clickhouse-server|edoburu/pgbouncer|grafana/grafana|postgres|prom/prometheus|redis/redisinsight|redis`

var (
	// A reference starts a word, or follows the ":-" of a shell default. A URL
	// host such as redis://redis:6379 follows a slash or an at sign. A tag is a
	// release, "latest" or a variant alone, as in redis:alpine.
	serviceRefRE = regexp.MustCompile(`(?:^|:-|[^\w./@:-])(` + serviceNames + `):(v?\d[\w.-]*|latest\b|alpine[\d.]*\b|bookworm\b|bullseye\b|trixie\b|slim\b)`)
	// An image named by a compose file or a workflow service.
	yamlImageRE = regexp.MustCompile(`(?m)^\s+(?:- )?image:\s*(?:&[\w-]+\s+)?["']?([^"'\s#]+)`)
	// An image named by Go code that starts a container: a field or variable that
	// holds one, tagged or a service by its bare name, or the image argument of
	// a testcontainers Run.
	goImageRE  = regexp.MustCompile(`\b\w*[Ii]mage\w*\s*(?::=|[:=])\s*"([a-z0-9./-]+:[\w.-]+|(?:` + serviceNames + `))"`)
	goRunRE    = regexp.MustCompile(`\b(?:tc\w+|testcontainers)\.Run\(\s*[^,]+,\s*"([^"]*)"`)
	fromLineRE = regexp.MustCompile(`(?m)^FROM\s+(?:--\S+\s+)*(\S+)`)
	dockerRE   = regexp.MustCompile(`\bdocker\s+(?:container\s+)?(?:run|pull|create)\s+(.*)`)
	// A word keeps its quoted and substituted parts, as in A="b c".
	shellWord = regexp.MustCompile(`(?:"[^"]*"|'[^']*'|\$\([^)]*\)|[^\s"'])+`)
)

// serviceRefs is the matches of serviceRefRE in text. The pattern is slow over the whole repository, and most
// text has no service name with a tag, so a plain search comes first.
func serviceRefs(text string) [][]string {
	for name := range strings.SplitSeq(serviceNames, "|") {
		if strings.Contains(text, name+":") {
			return serviceRefRE.FindAllStringSubmatch(text, -1)
		}
	}
	return nil
}

// dockerSwitches take no value, so the word after one can be the image.
var dockerSwitches = []string{"-a", "-d", "-i", "-it", "-q", "-t", "--all-tags", "--init", "--privileged", "--quiet", "--rm"}

// dockerImages is the images the docker run, pull and create commands of a
// script, workflow or Makefile name. A variable names an image given elsewhere.
func dockerImages(content string) []string {
	var images []string
	for line := range strings.Lines(strings.ReplaceAll(content, "\\\n", " ")) {
		if strings.HasPrefix(strings.TrimSpace(line), "#") {
			continue
		}
		m := dockerRE.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		if image := imageArgument(shellWord.FindAllString(m[1], -1)); image != "" {
			images = append(images, image)
		}
	}
	return images
}

// imageArgument is the image among the arguments of docker run, pull or create:
// the first that is no flag and no flag's value. It is empty when that one is a
// variable.
func imageArgument(words []string) string {
	for i := 0; i < len(words); i++ {
		word := words[i]
		if strings.HasPrefix(word, "-") {
			if !slices.Contains(dockerSwitches, word) && !strings.Contains(word, "=") {
				i++
			}
			continue
		}
		if word = strings.Trim(word, `"'`); strings.HasPrefix(word, "$") {
			return ""
		}
		return word
	}
	return ""
}

// stringLiteral is the value of a string literal, or empty for anything else.
func stringLiteral(e ast.Expr) string {
	lit, ok := e.(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return ""
	}
	value, err := strconv.Unquote(lit.Value)
	if err != nil {
		return ""
	}
	return value
}

// goDockerImages is the images that Go code passes to docker run, pull or create
// as arguments: in a call that names docker, or in an argument list that starts
// with the command and a flag.
func goDockerImages(content string) []string {
	file, err := parser.ParseFile(token.NewFileSet(), "", content, parser.SkipObjectResolution)
	if err != nil {
		return nil
	}
	commands := []string{"run", "pull", "create"}
	var images []string
	ast.Inspect(file, func(n ast.Node) bool {
		var args []ast.Expr
		docker := false
		switch n := n.(type) {
		case *ast.CallExpr:
			args = n.Args
			switch fn := n.Fun.(type) {
			case *ast.Ident:
				docker = strings.Contains(strings.ToLower(fn.Name), "docker")
			case *ast.SelectorExpr:
				docker = strings.Contains(strings.ToLower(fn.Sel.Name), "docker")
			}
		case *ast.CompositeLit:
			args = n.Elts
			docker = len(args) > 1 && slices.Contains(commands, stringLiteral(args[0])) &&
				strings.HasPrefix(stringLiteral(args[1]), "-")
		default:
			return true
		}
		for i, arg := range args {
			value := stringLiteral(arg)
			docker = docker || value == "docker"
			if !docker || !slices.Contains(commands, value) {
				continue
			}
			words := make([]string, 0, len(args)-i-1)
			for _, rest := range args[i+1:] {
				word := stringLiteral(rest)
				if word == "" {
					word = "$"
				}
				words = append(words, word)
			}
			if image := imageArgument(words); image != "" {
				images = append(images, image)
			}
			break
		}
		return true
	})
	return images
}

// startedImages is every image a file starts a container of, or builds on when
// that is a service image.
func startedImages(file, content string) []string {
	var images []string
	submatches := func(re *regexp.Regexp) {
		for _, m := range re.FindAllStringSubmatch(content, -1) {
			images = append(images, m[1])
		}
	}
	name := filepath.Base(file)
	switch {
	case strings.HasPrefix(name, "docker-compose"):
		submatches(yamlImageRE)
	case strings.HasPrefix(file, ".github/"):
		submatches(yamlImageRE)
		images = append(images, dockerImages(content)...)
	case name == "Makefile" || filepath.Ext(name) == ".sh":
		images = append(images, dockerImages(content)...)
	case filepath.Ext(name) == ".go":
		// The words each pattern needs, searched for first because the patterns are slow.
		if strings.Contains(content, "mage") {
			submatches(goImageRE)
		}
		if strings.Contains(content, ".Run(") {
			submatches(goRunRE)
		}
		images = append(images, goDockerImages(content)...)
	case strings.HasSuffix(name, "Dockerfile"):
		// A base image is no service, unless it is one of the listed ones.
		for _, m := range fromLineRE.FindAllStringSubmatch(content, -1) {
			ref, _, _ := strings.Cut(m[1], "@")
			repo, _, _ := strings.Cut(ref, ":")
			if _, service := serviceImages[repo]; service {
				images = append(images, ref)
			}
		}
	}
	return images
}

// unlistedImages is the images of a file that are not the release this test
// holds, with the references the file may keep on purpose left out.
func unlistedImages(file, content string) []string {
	listed := slices.Concat(locallyBuiltImages, otherImages)
	for repo, tag := range serviceImages {
		listed = append(listed, repo+":"+tag)
	}
	return slices.DeleteFunc(startedImages(file, content), func(image string) bool {
		// An alias or an expression names an image listed elsewhere.
		return strings.HasPrefix(image, "*") || strings.HasPrefix(image, "${{") ||
			otherReleases[file] == image || slices.Contains(listed, image)
	})
}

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
				for _, m := range serviceRefs(text) {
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
			".github/actions/service-images/action.yml":       {"postgres", "redis"},
			"apps/strait/docker-compose.yml":                  {"adminer", "postgres", "redis/redisinsight"},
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
		for _, file := range serviceFiles(t) {
			assert.Empty(t, unlistedImages(file, string(repoFile(t, file))), file)
		}
	})

	// The Alpine image sorts text as bytes whatever the locale says, so a suite or
	// a stack on it would not see the order production has.
	t.Run("TOOL-210 no file names an Alpine image of PostgreSQL", func(t *testing.T) {
		t.Parallel()
		for _, file := range serviceFiles(t) {
			for _, m := range serviceRefs(string(repoFile(t, file))) {
				if m[1] == "postgres" {
					assert.NotContains(t, m[2], "alpine", file)
				}
			}
		}
	})

	t.Run("no workflow runs the suites on PostgreSQL 18", func(t *testing.T) {
		t.Parallel()
		_, err := os.Stat(filepath.Join("..", "..", "..", "..", ".github", "workflows", "test-postgres18.yml"))
		assert.ErrorIs(t, err, os.ErrNotExist, "only PostgreSQL 19 is supported")
	})
}

func TestImageReferencesThatSlipPastAReleaseList(t *testing.T) {
	t.Parallel()

	t.Run("TOOL-154 a tag that names a variant and no release is a reference", func(t *testing.T) {
		t.Parallel()
		for _, text := range []string{
			"image: redis:alpine", "docker run redis:alpine3.22", `"postgres:bookworm"`, "grafana/grafana:slim",
			`tcredis.Run(ctx, "redis:alpine")`,
		} {
			assert.Regexp(t, serviceRefRE, text)
		}
		// A key or a host and port is no image.
		for _, text := range []string{"redis://redis:6379", "redis:key", "postgres: the database"} {
			assert.NotRegexp(t, serviceRefRE, text)
		}
	})

	for name, tc := range map[string]struct {
		file, content string
		want          []string
	}{
		"a workflow run block": {
			".github/workflows/x.yml",
			"        run: |\n          docker run -d --name r -p 6379:6379 redis:alpine\n          docker pull postgres\n",
			[]string{"redis:alpine", "postgres"},
		},
		"an action with the image on a continued line": {
			".github/actions/x/action.yml",
			"        docker run -d --rm --network n \\\n          -e 'A=b c' \\\n          redis:8 redis-server\n",
			[]string{"redis:8"},
		},
		"a Makefile recipe": {
			"apps/strait/Makefile",
			"\tdocker run --rm -v $(VOLUME):/data -e URL=\"postgres://u@h/db\" --entrypoint=sh postgres:18 -c 'true'\n",
			[]string{"postgres:18"},
		},
		"a script": {"scripts/x.sh", "docker create --name x clickhouse/clickhouse-server\n", []string{"clickhouse/clickhouse-server"}},
		"a Dockerfile built on a service image": {
			"apps/x/Dockerfile",
			"FROM --platform=$BUILDPLATFORM golang:1.27.5-alpine AS b\nFROM redis\nFROM postgres:alpine@sha256:abc\n",
			[]string{"redis", "postgres:alpine"},
		},
		"a testcontainers module run": {
			"apps/strait/internal/x/x_test.go",
			"tcredis.Run(context.Background(), \"redis:alpine\")\ntcpostgres.Run(t.Context(),\n\t\"postgres\")\n",
			[]string{"redis:alpine", "postgres"},
		},
		"what may stay": {
			".github/workflows/x.yml",
			"    image: redis:8.12.2-alpine\n          docker run -d \"$POSTGRES\"\n          docker run alpine:3.23 true\n          # docker run redis\n          docker rm -f redis\n",
			[]string{},
		},
	} {
		t.Run("TOOL-154 an unlisted image of "+name, func(t *testing.T) {
			t.Parallel()
			assert.ElementsMatch(t, tc.want, unlistedImages(tc.file, tc.content))
		})
	}
}

func TestBareImageNamesInGoCode(t *testing.T) {
	t.Parallel()
	const header = "package x\n\nfunc f() {\n"

	for name, tc := range map[string]struct {
		body string
		want []string
	}{
		"a container request field":     {`_ = Request{Image: "redis"}`, []string{"redis"}},
		"a short variable declaration":  {`image := "postgres"`, []string{"postgres"}},
		"a tagged short declaration":    {`image := "redis:7"`, []string{"redis:7"}},
		"a docker command":              {`exec.CommandContext(ctx, "docker", "run", "--rm", "postgres", "true")`, []string{"postgres"}},
		"a docker helper":               {`dockerOutput(ctx, "pull", "redis")`, []string{"redis"}},
		"an argument list built before": {`args := []string{"run", "-d", "--name", name, "-p", port(), "clickhouse/clickhouse-server"}`, []string{"clickhouse/clickhouse-server"}},
		"a variable image":              {`docker(ctx, "run", "-d", "--name", name, redisImage, "redis-server")`, []string{}},
		"another docker command":        {`exec.Command("docker", "kill", "redis")`, []string{}},
		"another program's run":         {`exec.Command(bin, "run", "--enable-only", "depguard")`, []string{}},
		"a list that is no command":     {`_ = []string{"run", "runID"}`, []string{}},
		"a path in an image variable":   {`diskImage := "/chaos-disk/postgres.ext4"`, []string{}},
	} {
		t.Run("TOOL-169 "+name, func(t *testing.T) {
			t.Parallel()
			assert.ElementsMatch(t, tc.want, unlistedImages("apps/strait/internal/x/x.go", header+tc.body+"\n}\n"))
		})
	}
}
