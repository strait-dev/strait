package config

import (
	"log/slog"
	"sort"
)

// removedEnvVars lists variables that earlier releases read and that no
// longer have any effect: the billing, plan, edition, and dashboard email settings
// removed when Strait became a single edition. A deployment that still sets one
// keeps starting; Load logs one warning that names the variable so the
// operator can delete it.
var removedEnvVars = []string{
	"APP_INTERNAL_URL",
	"BILLING_ENFORCEMENT_ENABLED",
	"BILLING_ENTITLEMENTS_AUTHORITATIVE",
	"POSTHOG_API_KEY",
	"POSTHOG_HOST",
	"PROMETHEUS_QUERY_URL",
	"PROMETHEUS_UPTIME_QUERY",
	"STRAIT_EDITION",
	"STRIPE_BUSINESS_MONTHLY_PRICE_ID",
	"STRIPE_BUSINESS_YEARLY_PRICE_ID",
	"STRIPE_ENTERPRISE_GROWTH_YEARLY_PRICE_ID",
	"STRIPE_ENTERPRISE_LARGE_YEARLY_PRICE_ID",
	"STRIPE_ENTERPRISE_PRICE_ID",
	"STRIPE_ENTERPRISE_STARTER_YEARLY_PRICE_ID",
	"STRIPE_METER_ID",
	"STRIPE_PRO_MONTHLY_PRICE_ID",
	"STRIPE_PRO_OVERAGE_PRICE_ID",
	"STRIPE_PRO_PRICE_ID",
	"STRIPE_PRO_YEARLY_PRICE_ID",
	"STRIPE_SCALE_MONTHLY_PRICE_ID",
	"STRIPE_SCALE_OVERAGE_PRICE_ID",
	"STRIPE_SCALE_PRICE_ID",
	"STRIPE_SCALE_YEARLY_PRICE_ID",
	"STRIPE_SECRET_KEY",
	"STRIPE_STARTER_MONTHLY_PRICE_ID",
	"STRIPE_STARTER_OVERAGE_PRICE_ID",
	"STRIPE_STARTER_PRICE_ID",
	"STRIPE_STARTER_YEARLY_PRICE_ID",
	"STRIPE_WEBHOOK_SECRET",
	"TRANSACTIONAL_EMAIL_TIMEOUT",
}

// RemovedEnvVarsSet returns the removed variables that lookup reports as set,
// sorted by name. Only names are returned: values can be secrets.
func RemovedEnvVarsSet(lookup func(string) (string, bool)) []string {
	var set []string
	for _, name := range removedEnvVars {
		if v, ok := lookup(name); ok && v != "" {
			set = append(set, name)
		}
	}
	sort.Strings(set)
	return set
}

// warnRemovedEnvVars logs one warning per removed variable that is set. The
// message carries the variable name and never its value.
func warnRemovedEnvVars(logger *slog.Logger, lookup func(string) (string, bool)) {
	for _, name := range RemovedEnvVarsSet(lookup) {
		logger.Warn("environment variable is no longer used and is ignored; remove it from the deployment",
			"variable", name)
	}
}
