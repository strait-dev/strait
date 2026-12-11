package main

import (
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
)

const (
	resultSuccess    = "success"
	eventPullRequest = "pull_request"
)

// planJob is the job of ci.yml that writes the plan.
const planJob = "plan"

type need struct {
	Result string `json:"result"`
}

// verdict is what ci-gate answers: nil only when the plan succeeded, nothing
// blocks the merge, every planned job succeeded and no other job failed. A
// planned job that was skipped or cancelled fails the gate, and so does a job
// the plan and ci-gate do not agree on.
//
//nolint:cyclop,gocyclo // the gate rules are read together, one case per job outcome
func verdict(w io.Writer, plan Plan, needs map[string]need) error {
	if result := needs[planJob].Result; result != resultSuccess {
		return fmt.Errorf("the plan job ended %q", result)
	}
	if plan.Blocked != "" {
		return errors.New(plan.Blocked)
	}
	if len(plan.Run) == 0 {
		return errors.New("the plan names no job")
	}
	var failed []string
	jobs := maps.Clone(plan.Run)
	for job := range needs {
		if _, ok := jobs[job]; !ok && job != planJob {
			failed = append(failed, job+" is not in the plan")
		}
	}
	for _, job := range slices.Sorted(maps.Keys(jobs)) {
		got, ok := needs[job]
		switch {
		case !ok:
			failed = append(failed, job+" is not a need of ci-gate")
			continue
		case got.Result == resultSuccess:
		case got.Result == "skipped" && !jobs[job]:
		case jobs[job]:
			failed = append(failed, fmt.Sprintf("%s ended %q and had to succeed", job, got.Result))
		default:
			failed = append(failed, fmt.Sprintf("%s ended %q", job, got.Result))
		}
		fmt.Fprintf(w, "%-18s planned=%-5t %s\n", job, jobs[job], got.Result)
	}
	if len(failed) > 0 {
		slices.Sort(failed)
		return errors.New(strings.Join(failed, "; "))
	}
	return nil
}

// The shapes below are the parts of the GitHub REST answers the release check
// reads.

type pull struct {
	MergedAt       *string `json:"merged_at"`
	MergeCommitSHA string  `json:"merge_commit_sha"`
	Head           struct {
		SHA  string     `json:"sha"`
		Ref  string     `json:"ref"`
		Repo repository `json:"repo"`
	} `json:"head"`
}

type workflowRuns struct {
	Runs []struct {
		Event          string     `json:"event"`
		HeadBranch     string     `json:"head_branch"`
		HeadRepository repository `json:"head_repository"`
		CheckSuiteID   int64      `json:"check_suite_id"`
	} `json:"workflow_runs"`
}

type checkRuns struct {
	Runs []struct {
		ID         int64  `json:"id"`
		Name       string `json:"name"`
		Status     string `json:"status"`
		Conclusion string `json:"conclusion"`
		App        struct {
			Slug string `json:"slug"`
		} `json:"app"`
		CheckSuite struct {
			ID int64 `json:"id"`
		} `json:"check_suite"`
	} `json:"check_runs"`
}

type commit struct {
	Commit struct {
		Tree struct {
			SHA string `json:"sha"`
		} `json:"tree"`
	} `json:"commit"`
}

// releaseTree passes when the tagged commit holds exactly the files of the head
// the suite ran on. A commit that reached the release branch after the suite,
// under a title that moves no release note, makes the two differ.
func releaseTree(tagged, head commit) error {
	tag, tested := tagged.Commit.Tree.SHA, head.Commit.Tree.SHA
	if tag == "" || tag != tested {
		return fmt.Errorf("the tagged commit holds tree %q and the tested release head tree %q: "+
			"it ships commits the full suite did not run, so cut a new release", tag, tested)
	}
	return nil
}

// gateCheck is the check run name branch protection requires.
const gateCheck = "ci-gate"

// releaseHead is the head of the release pull request whose merge made the
// tagged commit.
func releaseHead(pulls []pull, sha, repo string) (headSHA, headRef string, err error) {
	for _, p := range pulls {
		if p.MergedAt != nil && p.MergeCommitSHA == sha && p.Head.Repo.FullName == repo &&
			strings.HasPrefix(p.Head.Ref, releaseBranch) {
			return p.Head.SHA, p.Head.Ref, nil
		}
	}
	return "", "", fmt.Errorf("commit %s is not the merge of a release pull request", sha)
}

// releaseVerdict passes when the newest ci-gate of a pull request run of the
// release branch of repo succeeded. Another branch at the same commit does not
// count, nor does a fork's branch of the same name: neither gate needed the full
// suite.
func releaseVerdict(runs workflowRuns, checks checkRuns, ref, repo string) error {
	suites := make(map[int64]bool)
	for _, r := range runs.Runs {
		if r.Event == eventPullRequest && r.HeadBranch == ref && r.HeadRepository.FullName == repo {
			suites[r.CheckSuiteID] = true
		}
	}
	var newest int64
	state := "missing"
	for _, c := range checks.Runs {
		if c.Name != gateCheck || c.App.Slug != "github-actions" || !suites[c.CheckSuite.ID] || c.ID < newest {
			continue
		}
		newest = c.ID
		state = c.Status
		if c.Status == "completed" {
			state = c.Conclusion
		}
	}
	if state != resultSuccess {
		return fmt.Errorf("the %s of the release pull request is %s, not success", gateCheck, state)
	}
	return nil
}
