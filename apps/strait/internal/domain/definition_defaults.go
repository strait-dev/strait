package domain

// The functions here are the one source of what a definition gets when a request or a bundle does not
// say. max_attempts and timeout_secs of a job are not here: the configuration of the server sets them.

// NewJobDefaults returns the settings of a job that names none.
func NewJobDefaults() Job {
	return Job{
		Enabled:            true,
		VersionPolicy:      VersionPolicyPin,
		ExecutionMode:      ExecutionModeHTTP,
		CronOverlapPolicy:  OverlapPolicyAllow,
		Queue:              "default",
		RetryPriorityBoost: 1,
	}
}

// NewPipelineDefaults returns the settings of a pipeline that names none.
func NewPipelineDefaults() Pipeline {
	return Pipeline{
		Enabled:           true,
		VersionPolicy:     VersionPolicyPin,
		CronOverlapPolicy: OverlapPolicyAllow,
	}
}

// NewPipelineStepDefaults returns the settings of a step that names none. It has no retry backoff: a step without one
// retries as its job does (RetryPolicy.ForStep).
func NewPipelineStepDefaults() PipelineStep {
	return PipelineStep{
		StepType:      PipelineStepTypeJob,
		OnFailure:     FailPipeline,
		ResourceClass: "small",
	}
}
