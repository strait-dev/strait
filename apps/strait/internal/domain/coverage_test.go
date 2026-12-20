package domain

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestDeploymentVersionStatus_IsValid(t *testing.T) {
	t.Parallel()

	tests := []struct {
		status DeploymentVersionStatus
		want   bool
	}{
		{DeploymentVersionStatusDraft, true},
		{DeploymentVersionStatusFinalized, true},
		{DeploymentVersionStatusPromoted, true},
		{DeploymentVersionStatus(""), false},
		{DeploymentVersionStatus("archived"), false},
		{DeploymentVersionStatus("DRAFT"), false},
	}

	for _, tc := range tests {
		assert.Equal(t, tc.want, tc.status.IsValid())
	}
}

func TestCronOverlapPolicy_IsValid(t *testing.T) {
	t.Parallel()

	tests := []struct {
		policy CronOverlapPolicy
		want   bool
	}{
		{OverlapPolicyAllow, true},
		{OverlapPolicySkip, true},
		{OverlapPolicyCancelRunning, true},
		{CronOverlapPolicy(""), false},
		{CronOverlapPolicy("queue"), false},
		{CronOverlapPolicy("ALLOW"), false},
	}

	for _, tc := range tests {
		assert.Equal(t, tc.want, tc.policy.IsValid())
	}
}
