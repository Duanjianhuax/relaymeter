package proxy

import (
	"errors"

	"github.com/Duanjianhuax/relaymeter/internal/provider"
)

// maxFailoverAttempts caps how many providers one request will try. Spec
// (M2b): at most ONE cross-provider failover, so primary + one standby = 2.
// Same-provider retries with backoff are M3's job and are not done here.
const maxFailoverAttempts = 2

// retryable reports whether an upstream error is worth trying the next
// candidate. Only "result is unknown / transient" failures qualify: connect
// errors, timeouts, 5xx, and 429. Client-facing 4xx (bad params, auth) are
// passed through verbatim — a user typo is not an upstream fault.
func retryable(err error) bool {
	var ue *provider.UpstreamError
	if errors.As(err, &ue) {
		switch ue.Kind {
		case provider.ErrTimeout, provider.ErrConn, provider.ErrUpstream5xx, provider.ErrRateLimited:
			return true
		}
	}
	return false
}

// errKindName gives a short, trace-friendly label for a failover event.
func errKindName(err error) string {
	var ue *provider.UpstreamError
	if errors.As(err, &ue) {
		switch ue.Kind {
		case provider.ErrTimeout:
			return "timeout"
		case provider.ErrConn:
			return "conn_error"
		case provider.ErrUpstream5xx:
			return "upstream_5xx"
		case provider.ErrRateLimited:
			return "rate_limited"
		case provider.ErrUpstream4xx:
			return "upstream_4xx"
		}
	}
	return "error"
}
