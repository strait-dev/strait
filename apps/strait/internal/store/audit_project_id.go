package store

import "github.com/google/uuid"

// The audit tables key their rows by a NOT NULL uuid project_id, but an
// internal-secret action that spans projects has none. Those rows are stored
// under the nil uuid, which no project can have (projects_id_not_nil) and which
// no tenant policy matches (rls_project_id).
//
// The nil uuid never leaves the store: signatures, advisory lock keys and key
// derivation all use "" for such a row, so every scanned project_id goes back
// through auditProjectID before it is used.
var auditNilProjectID = uuid.Nil.String()

// auditProjectKey is the project_id the audit tables store for projectID.
func auditProjectKey(projectID string) string {
	if projectID == "" {
		return auditNilProjectID
	}
	return projectID
}

// auditProjectID reverses auditProjectKey.
func auditProjectID(stored string) string {
	if stored == auditNilProjectID {
		return ""
	}
	return stored
}
