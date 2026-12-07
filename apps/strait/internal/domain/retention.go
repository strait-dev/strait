package domain

// MaxAuditRetentionDays bounds audit retention windows before code converts
// day counts into timestamps. It intentionally allows long enterprise
// retention while staying far below time.Duration overflow ranges.
const MaxAuditRetentionDays = 36500

// MinAuditRetentionDays is the shortest window entries can be trimmed at. A
// shorter setting is refused; keeping every entry is the separate value 0.
const MinAuditRetentionDays = 365
