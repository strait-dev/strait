package main

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"strait/internal/workers/protocol"
)

var errNoBlock = errors.New("page has no generated block")

// page is one reference page and the content of its generated blocks by name.
type page struct {
	file   string
	blocks []block
}

type block struct {
	name    string
	content string
}

func pages(list protocol.ReleaseList) []page {
	return []page{
		{file: "worker-protocol.mdx", blocks: []block{
			{name: "errors", content: errorTable(protocol.Errors())},
			{name: "limits", content: limitTable()},
		}},
		{file: "protocol-compat.mdx", blocks: []block{
			{name: "versions", content: versionTable(list.Protocol)},
			{name: "sdks", content: sdkTable(list)},
		}},
	}
}

// update returns content with every generated block replaced.
func (p page) update(content string) (string, error) {
	for _, b := range p.blocks {
		start := "{/* generated:" + b.name + ", do not edit: run make proto-release in apps/strait */}\n"
		end := "{/* end generated:" + b.name + " */}"
		before, rest, found := strings.Cut(content, start)
		_, after, closed := strings.Cut(rest, end)
		if !found || !closed {
			return "", fmt.Errorf("%w: %s", errNoBlock, b.name)
		}
		content = before + start + "\n" + b.content + "\n" + end + after
	}
	return content, nil
}

func table(header []string, rows [][]string) string {
	var out strings.Builder
	line := func(cells []string) { out.WriteString("| " + strings.Join(cells, " | ") + " |\n") }
	line(header)
	out.WriteString(strings.Repeat("|---", len(header)) + "|\n")
	for _, row := range rows {
		line(row)
	}
	return out.String()
}

func code(text string) string { return "`" + text + "`" }

func errorTable(errs []protocol.ErrorInfo) string {
	rows := make([][]string, len(errs))
	for i, e := range errs {
		reconnect := "No"
		if e.Reconnect {
			reconnect = "Yes"
		}
		rows[i] = []string{code(e.Code.String()), string(e.Category), code(e.GRPC.String()), reconnect, e.Action}
	}
	return table([]string{"Code", "Kind", "gRPC status", "Reconnect", "What the worker does"}, rows)
}

func limitTable() string {
	rows := [][]string{
		{"`task_result` or `registration`, whole message", size(protocol.MaxReceivedMessageBytes)},
		{"Any other message from a worker", size(protocol.MaxWorkerMessageBytes)},
		{"Message from a gateway", size(protocol.MaxServerMessageBytes)},
		{"Output of one call", size(protocol.MaxInlineOutputBytes)},
		{"Saved step results of one assignment, together", size(protocol.MaxSavedResultsBytes)},
		{"Credits of one worker", strconv.Itoa(protocol.MaxCredits)},
		{"Tools of one worker", strconv.Itoa(protocol.MaxTools)},
		{"Tool catalog", size(protocol.MaxToolCatalogBytes)},
		{"Input schema of one tool", size(protocol.MaxToolSchemaBytes)},
		{"Nesting of an input schema", strconv.Itoa(protocol.MaxToolSchemaDepth) + " levels"},
		{"Description of one tool", size(protocol.MaxToolDescriptionBytes)},
		{"Hidden fields of one tool", strconv.Itoa(protocol.MaxToolHiddenFields)},
		{"Timeout of one tool", strconv.Itoa(int(protocol.MaxToolTimeout.Hours())) + " hours"},
	}
	return table([]string{"What", "Largest"}, rows)
}

func size(bytes int) string {
	const kib, mib = 1 << 10, 1 << 20
	if bytes%mib == 0 {
		return strconv.Itoa(bytes/mib) + " MiB"
	}
	return strconv.Itoa(bytes/kib) + " KiB"
}

func versionTable(releases protocol.Releases) string {
	all := releases.All()
	rows := make([][]string, len(all))
	for i, version := range all {
		rows[i] = []string{code(version.String()), answer(releases.Support(version))}
	}
	return table([]string{"Protocol version", "What a current server does"}, rows)
}

func sdkTable(list protocol.ReleaseList) string {
	if len(list.SDKs) == 0 {
		return "No SDK release states a protocol version yet.\n"
	}
	rows := make([][]string, len(list.SDKs))
	for i, sdk := range list.SDKs {
		rows[i] = []string{
			code(sdk.SDK), sdk.Version, code(sdk.Protocol.String()), answer(list.Protocol.Support(sdk.Protocol)),
		}
	}
	return table([]string{"SDK", "From release", "Protocol version", "What a current server does"}, rows)
}

func answer(support protocol.Support) string {
	switch support {
	case protocol.SupportCurrent:
		return "Accepts it"
	case protocol.SupportPrevious:
		return "Accepts it, with a notice to upgrade"
	default:
		return "Refuses it, upgrade required"
	}
}
