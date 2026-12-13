package coveragecheck

import (
	"fmt"
	"slices"
)

// phaseOrder lists the phases in the order they are delivered. Closing a phase
// also closes every phase before it.
var phaseOrder = []string{"P0", "P1", "P2", "P3", "P4", "P5", "P6", "P7", "P8", "G", "P9", "M1+", "M2", "M3"}

// checkPhaseEnd lists the rows that a closed phase still owes: those marked
// missing or partial. It runs only when Options.PhaseEnd is set, so unfinished
// rows never fail an ordinary change.
//
//nolint:gocognit // one pass over the rows
func (st *state) checkPhaseEnd() []Problem {
	if st.opts.PhaseEnd == "" {
		return nil
	}
	last := slices.Index(phaseOrder, st.opts.PhaseEnd)
	if last < 0 {
		return []Problem{{Rule: RuleInput, File: st.opts.CoverageDir, Message: fmt.Sprintf("unknown phase %q", st.opts.PhaseEnd)}}
	}
	var out []Problem
	for _, m := range st.matrices {
		for i := range m.Rows {
			r := &m.Rows[i]
			if r.Mark != markMissing && r.Mark != markPartial {
				continue
			}
			at := slices.Index(phaseOrder, r.Phase)
			if at < 0 || at > last {
				continue
			}
			state := "missing"
			if r.Mark == markPartial {
				state = "partial"
			}
			out = append(out, Problem{
				Rule: RulePhaseEnd, File: m.Path, Line: r.Line, Row: r.ID,
				Message: fmt.Sprintf("is %s, and its phase %s has ended with %s", state, r.Phase, st.opts.PhaseEnd),
			})
		}
	}
	return out
}
