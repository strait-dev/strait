package domain

// ClonePipelineSteps copies mutable fields before pipeline steps cross cache boundaries.
func ClonePipelineSteps(steps []PipelineStep) []PipelineStep {
	if steps == nil {
		return nil
	}
	out := make([]PipelineStep, len(steps))
	for i := range steps {
		out[i] = steps[i]
		out[i].DependsOn = append([]string(nil), steps[i].DependsOn...)
		out[i].Condition = append([]byte(nil), steps[i].Condition...)
		out[i].Payload = append([]byte(nil), steps[i].Payload...)
		out[i].ApprovalApprovers = append([]string(nil), steps[i].ApprovalApprovers...)
		out[i].StageNotifications = append([]byte(nil), steps[i].StageNotifications...)
		out[i].EventFilterExpr = append([]byte(nil), steps[i].EventFilterExpr...)
	}
	return out
}
