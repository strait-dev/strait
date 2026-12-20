package bundle

import (
	"fmt"
	"strings"
	"unicode/utf8"
)

// Problem is one thing that is wrong with a bundle.
type Problem struct {
	// Path names the place, such as resources.schedules[2].cron.
	Path string `json:"path"`
	// Line is the line of the document, or 0 when the problem was found after reading it.
	Line    int    `json:"line,omitempty"`
	Message string `json:"message"`
}

func (p Problem) String() string {
	if p.Line > 0 {
		return fmt.Sprintf("%s (line %d): %s", p.Path, p.Line, p.Message)
	}
	return p.Path + ": " + p.Message
}

// InvalidError reports every problem found in a bundle, up to maxProblems. No message repeats a
// value of the bundle, which may be a secret.
type InvalidError struct {
	Problems []Problem
}

const problemsInMessage = 10

func (e *InvalidError) Error() string {
	var out strings.Builder
	out.WriteString("invalid bundle: ")
	for i, problem := range e.Problems {
		if i == problemsInMessage {
			fmt.Fprintf(&out, "; and %d more", len(e.Problems)-i)
			break
		}
		if i > 0 {
			out.WriteString("; ")
		}
		out.WriteString(problem.String())
	}
	return out.String()
}

// maxProblems keeps the answer to a hostile document small.
const maxProblems = 100

type problemList struct{ problems []Problem }

func (l *problemList) add(path string, line int, message string) {
	if len(l.problems) < maxProblems {
		l.problems = append(l.problems, Problem{Path: path, Line: line, Message: message})
	}
}

func (l *problemList) err() error {
	if len(l.problems) == 0 {
		return nil
	}
	return &InvalidError{Problems: l.problems}
}

const maxPathKeyLength = 64

// joinPath adds a key to a path, cut short when the document made it long.
func joinPath(path, key string) string {
	if len(key) > maxPathKeyLength {
		cut := maxPathKeyLength
		for !utf8.RuneStart(key[cut]) {
			cut--
		}
		key = key[:cut] + "..."
	}
	if path == "" {
		return key
	}
	return path + "." + key
}

func indexPath(path string, index int) string { return fmt.Sprintf("%s[%d]", path, index) }

// Where each kind of resource is in a bundle.
const (
	pathEnvironments  = "resources.environments"
	pathJobGroups     = "resources.job_groups"
	pathJobs          = "resources.jobs"
	pathPipelines     = "resources.pipelines"
	pathSubscriptions = "resources.webhook_subscriptions"
	pathWorkflows     = "resources.workflows"
	pathSchedules     = "resources.schedules"
)
