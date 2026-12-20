package webhook

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"

	"strait/internal/domain"
	"strait/internal/store"
)

// A delivery of no subscription, which is a job webhook or the announcement of an event wait, is signed with the
// webhook secret of its project, in the format of a subscription.

// ProjectWebhookSecrets reads the webhook secret of a project.
type ProjectWebhookSecrets interface {
	// OpenProjectWebhookSecrets returns the secret of the project in the clear, and the one before it with the end of
	// its grace period. current is empty for a project that has made no secret yet. An error means that the secret could
	// not be read or decrypted, and never that there is none: the delivery is then not sent and tried again.
	OpenProjectWebhookSecrets(ctx context.Context, scope store.ProjectScope) (current, previous string, previousExpiresAt *time.Time, err error)
}

// WithProjectWebhookSecrets signs the deliveries of no subscription with the secrets of their projects. Without it, or
// for a project that has no secret, such a delivery is signed only when its row has a secret of its own.
func WithProjectWebhookSecrets(secrets ProjectWebhookSecrets) DeliveryWorkerOption {
	return func(w *DeliveryWorker) {
		w.projectSecrets = secrets
	}
}

var errProjectSecretUnavailable = errors.New("project webhook signing secret unavailable")

// projectSigningSecrets returns the secrets of the delivery's project. They are empty when it has none.
func (n *DeliveryWorker) projectSigningSecrets(ctx context.Context, d *domain.WebhookDelivery) (deliverySigningSecrets, error) {
	if n.projectSecrets == nil || d.ProjectID == "" || d.ProjectID == uuid.Nil.String() {
		return deliverySigningSecrets{}, nil
	}
	scope, err := store.NewProjectScope(d.ProjectID)
	if err != nil {
		return deliverySigningSecrets{}, fmt.Errorf("%w: %w", errProjectSecretUnavailable, err)
	}
	current, previous, graceExpires, err := n.projectSecrets.OpenProjectWebhookSecrets(ctx, scope)
	if err != nil {
		n.logger.Warn("failed to read the webhook signing secret of a project", "delivery_id", d.ID, "project_id", d.ProjectID, "error", err)
		return deliverySigningSecrets{}, fmt.Errorf("%w: %w", errProjectSecretUnavailable, err)
	}
	return deliverySigningSecrets{current: current, previous: previous, previousGraceExpires: graceExpires}, nil
}

// batchIsSigned reports whether a delivery of a batch is to be signed, or may be: its secret could not be read. A
// signature covers the body of one delivery, so those deliveries are sent one by one, and each reads its secret again.
// A batch holds the deliveries of one organization, which can be of several projects.
func (n *DeliveryWorker) batchIsSigned(ctx context.Context, deliveries []domain.WebhookDelivery) bool {
	if hasSignedDelivery(deliveries) {
		return true
	}
	unsigned := make(map[string]bool)
	for i := range deliveries {
		if unsigned[deliveries[i].ProjectID] {
			continue
		}
		secrets, err := n.projectSigningSecrets(ctx, &deliveries[i])
		if err != nil || secrets.current != "" {
			return true
		}
		unsigned[deliveries[i].ProjectID] = true
	}
	return false
}
