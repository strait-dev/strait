package cache

const (
	failOpenToDB = "fail-open to DB"
)

// StrongNamespacePolicy documents and validates the consistency contract for a
// cache namespace that must not serve stale authorization or quota decisions.
type StrongNamespacePolicy struct {
	Namespace        string
	CacheKey         string
	VersionSource    string
	MutationPaths    []string
	WriteThroughPath string
	BusPath          string
	// Tables and OutboxTopics are the repair path: a change to one of the tables
	// publishes an event on one of the topics, and the outbox relay invalidates
	// the namespace.
	Tables       []string
	OutboxTopics []string
	FailureMode  string
	TestMarker   string
}

// StrongNamespacePolicies is the executable counterpart to the human-readable
// audit matrix. Keep this list in sync with docs/cache-strong-consistency.md.
var StrongNamespacePolicies = []StrongNamespacePolicy{
	{
		Namespace:     "authn_keys",
		CacheKey:      "key_hash",
		VersionSource: "api_keys.cache_version",
		MutationPaths: []string{
			"handleCreateAPIKey",
			"handleRevokeAPIKey",
			"handleRotateAPIKey",
			"store.CreateRotatedAPIKey",
			"store.CreateRotatedAPIKeyScoped",
		},
		WriteThroughPath: "apiKeyCache.Set / apiKeyCache.Invalidate via StrongWriteThrough or StrongInvalidate",
		BusPath:          "cachebus update/invalidate namespace authn_keys",
		Tables:           []string{"api_keys"},
		OutboxTopics:     []string{"cache.api_key"},
		FailureMode:      "fail-closed: DB confirmation before allow when freshness is uncertain",
		TestMarker:       "TestStrongAPIKeyCache",
	},
	{
		Namespace:     "permission",
		CacheKey:      "project_id + user_id",
		VersionSource: "max(project_member_roles.cache_version, project_roles.cache_version) for a fill; the time of the change for a revocation",
		MutationPaths: []string{
			"role create/update/delete",
			"member assign/remove",
			"resource policy create/delete",
			"tag policy create/delete",
			"system role seed",
		},
		WriteThroughPath: "permissionCache.SetWithVersion / permissionCache.InvalidateWithVersion",
		BusPath:          "cachebus invalidate namespace permission_cleared and permission_project_cleared, or permission and permission_project when the sender did not clear Redis",
		Tables: []string{
			"project_roles",
			"project_member_roles",
			"resource_policies",
			"tag_policies",
		},
		OutboxTopics: []string{"cache.project_role", "cache.member_permission"},
		FailureMode:  failOpenToDB,
		TestMarker:   "TestStrongPermissionCache",
	},
	{
		Namespace:        "quota",
		CacheKey:         "project_id",
		VersionSource:    "project_settings.cache_version",
		MutationPaths:    []string{"UpdateProjectSettings", "project quota upserts", "quota admin mutations"},
		WriteThroughPath: "quotaCache.SetWithVersion / quotaCache.InvalidateWithVersion",
		BusPath:          "cachebus update/invalidate namespace quota",
		Tables:           []string{"project_settings"},
		OutboxTopics:     []string{"cache.project_quota"},
		FailureMode:      failOpenToDB,
		TestMarker:       "TestStrongQuotaCache",
	},
	{
		Namespace:     "worker_job",
		CacheKey:      "job_id",
		VersionSource: "jobs.cache_version",
		MutationPaths: []string{
			"handleCreateJob",
			"handleUpdateJob",
			"handleDeleteJob",
			"job state mutations that change dispatch config",
		},
		WriteThroughPath: "worker job tier StrongWriteThrough / StrongInvalidate",
		BusPath:          "cachebus update/invalidate namespace worker_job",
		Tables:           []string{"jobs"},
		OutboxTopics:     []string{"cache.job"},
		FailureMode:      failOpenToDB,
		TestMarker:       "TestStrongWorkerJobCache",
	},
	{
		Namespace:     "api_job_dependencies",
		CacheKey:      "job_id + page limit + cursor",
		VersionSource: "jobs.cache_version as dependency-list version",
		MutationPaths: []string{
			"handleCreateJobDependency",
			"handleDeleteJobDependency",
			"store.CreateJobDependency",
			"store.DeleteJobDependency",
		},
		WriteThroughPath: "jobDependencyCache.RefreshJob or StrongInvalidate",
		BusPath:          "cachebus update/invalidate namespace api_job_dependencies",
		Tables:           []string{"job_dependencies"},
		OutboxTopics:     []string{"cache.job_dependency"},
		FailureMode:      failOpenToDB,
		TestMarker:       "TestStrongJobDependencyCache",
	},
}
