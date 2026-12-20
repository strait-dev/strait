package bundle

import (
	"strings"

	"github.com/samber/lo"
	"go.yaml.in/yaml/v4"
)

// oldNames are the fields that had another name, by the path that has them. The manifest of a deployment keeps the
// document it was made with, so a bundle with an old name is still read. It is never written.
var oldNames = []struct {
	at    string
	names map[string]string
}{
	{pathJobs, map[string]string{"execution_mode": "dispatch_mode", "execution_window_cron": "run_window_cron"}},
	{pathPipelines + ".steps", map[string]string{
		"compensation_job_slug": "undo_job_slug", "compensation_timeout_secs": "undo_timeout_secs",
	}},
	{pathSubscriptions, map[string]string{"active": "enabled"}},
}

// renameOldFields gives the old fields of a document their name of today. A field that is there with both names is
// then set twice, which the strict read refuses.
func renameOldFields(root *yaml.Node) {
	for _, old := range oldNames {
		for _, entry := range entriesAt([]*yaml.Node{root}, strings.Split(old.at, ".")) {
			for i := 0; i+1 < len(entry.Content); i += 2 {
				if name, ok := old.names[entry.Content[i].Value]; ok {
					entry.Content[i].Value = name
				}
			}
		}
	}
}

// entriesAt returns the mappings under a path of names, with the entries of each list on the way.
func entriesAt(nodes []*yaml.Node, path []string) []*yaml.Node {
	for _, name := range path {
		nodes = lo.FlatMap(nodes, func(node *yaml.Node, _ int) []*yaml.Node { return entriesOf(node, name) })
	}
	return nodes
}

// entriesOf returns what a mapping has under name: the entries of a list, or the one value.
func entriesOf(node *yaml.Node, name string) []*yaml.Node {
	if node.Kind != yaml.MappingNode {
		return nil
	}
	for i := 0; i+1 < len(node.Content); i += 2 {
		if node.Content[i].Value != name {
			continue
		}
		if value := node.Content[i+1]; value.Kind != yaml.SequenceNode {
			return []*yaml.Node{value}
		}
		return node.Content[i+1].Content
	}
	return nil
}
