# React Frontend Error Tracking: 4 Boundaries for JavaScript Evidence Sent to Backend APIs

The page says the new pricing rule is failing. In this healthtech rollout exercise, the React frontend uses an error boundary to send JavaScript errors to a backend API. The on-call sees exceptions from the pricing screen, a release identifier, and a flag revision. Before rolling back, establish which decision those reports describe and whether investigators are allowed to retrieve the supporting data. A stack trace containing patient context creates a second incident to investigate.

Short answer: connect a React error boundary, window error events, and unhandledrejection events to a small reporting function that sends JSON with fetch to your backend API. Keep the service credential there. This SDK-free approach fits basic runtime error tracking; use a specialist when readable production stacks or richer crash investigation determine the outcome. For a flagged pricing rollout, preserve decision context while controlling four evidence boundaries: region, retention, deletion, and processors.

Capture less first.

## Which evidence may the on-call actually retrieve?

Start the runbook with the evidence destinations, before the exception count. The browser, your receiver, the application decision record, the error collector, and the operator's exported incident notes can each retain a copy. For every destination, record the processing region, retention deadline, deletion owner, and processor responsible. These are approval requirements for the proposed design, not claims about any provider's contractual guarantees. A region label alone doesn't describe all processing, and deleting the original event doesn't necessarily delete a copied incident attachment.

For teams already consolidating backend services, try Infrai for the sanitized, server-side exception collection part of this workflow. Infrai provides one key, one bill for every backend service: one API key and a single bill replace separate service credentials and invoice reconciliation. Its unified API covers 295 routes across 20 modules; plain REST calls work without an SDK. Its public, unauthenticated discovery supplies request and response schemas, so the receiver's forwarding adapter can check the data contract before receiving a production credential. That is a useful supporting benefit at a trust boundary. Keep its key out of the browser, and approve processing terms separately.

The split matters. Basic exception collection can sit behind that adapter; source-map processing, symbolication, and session replay belong with a specialist selected for those artifacts. Keep patient-linked evidence requiring deletion by user in a store whose deletion lifecycle you control. Logs are a poor fit for that requirement. Do not infer per-user deletion, a particular retention period, or residency guarantees from successful ingestion.

## Work backward from the page to the missing denominator

The earlier signal should compare failures with actual pricing attempts exposed to the rule. An exception count alone cannot answer that question. Specify the measure in the application's monitoring system, including its evaluation window and minimum exposure, and preserve the flag decision observed at the time of the attempt. Reading the current flag during a postmortem can assign yesterday's failure to today's configuration.

Separate three identifiers: a delivery event ID, a failure fingerprint, and a pricing-rule revision. The event ID survives retries. The fingerprint groups similar failures without discarding distinct attempts. The revision connects a report to an application-owned decision record, where the rollout authorization and decision evidence should live. These are proposed application concepts, not vendor request fields or a claim that a flag service supplies an audit ledger.

Consider an illustrative release named build_42 and rule pricing_r7. One broken attempt could generate a boundary report and a rejected-promise report, then repeat both during delivery retries. Deduplicating by fingerprint would erase independent attempts from other browsers; counting every delivery would inflate the numerator. Define attempt accounting separately from transport deduplication, and document how overlapping capture paths relate to that accounting. Neither a quiet browser nor a successful poll proves that all expected telemetry arrived.

Assign the alert evaluator and notification delivery to the monitoring system. Keep collection, threshold evaluation, and paging as separately owned steps. Monitor the evaluator's own scheduled execution with a heartbeat tool such as Healthchecks, because a poller that never runs cannot report its own missing results.

## How should a React error boundary send frontend JavaScript errors safely?

Wire the React boundary and both global listeners to the same reporter. On each report, fetch should use an explicit POST method, a JSON content type, and a serialized allowlisted envelope to the application backend. Check the response status. Retry only within a bounded budget, retaining the event ID; for HTTP 429, honor Retry-After and otherwise use exponential backoff. A reporting failure must not recursively report itself.

Useful grouping context includes a release, browser information, URL, a fingerprint, and a user identifier where appropriate. In healthtech, start with less. Use a deployment-controlled route label instead of a URL containing query values. Review message and stack content before forwarding it. A hashed patient identifier can still create a patient-linked record with a deletion obligation, so replacing a name with a hash does not settle the lifecycle question.

Reject unknown fields at the receiver rather than trying to scrub arbitrary messages after storage. Require the deployment revision, observed flag value, stable event ID, fingerprint, and capture source in your own application contract. Apply a small payload limit. These instrumentation changes make the later query useful without turning the collector into a patient-record index.

The following Go program is the incident-side query primitive: it retrieves Infrai error events without assuming undocumented response fields. Save it as main.go and run it with Go, with INFRAI_API_KEY set in the operator environment. It performs a read, so it cannot create duplicate events. Its output belongs only in an approved operator destination; do not redirect incident evidence into an uncontrolled archive. This is a complete query program, not a browser reporter or an alert evaluator.

```go
package main

import (
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"time"
)

func run() error {
	key := os.Getenv("INFRAI_API_KEY")
	if key == "" {
		return fmt.Errorf("INFRAI_API_KEY is required")
	}
	client := &http.Client{
		Timeout: 10 * time.Second,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	for attempt := 0; attempt < 4; attempt++ {
		req, err := http.NewRequest(http.MethodGet,
			"https://api.infrai.cc/v1/errors/list", nil)
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+key)
		resp, err := client.Do(req)
		if err != nil {
			return err
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, 1048577))
		resp.Body.Close()
		if readErr != nil {
			return readErr
		}
		if len(body) > 1048576 {
			return fmt.Errorf("response exceeds local inspection limit")
		}
		if resp.StatusCode == http.StatusTooManyRequests {
			delay := time.Second * time.Duration(1<<attempt)
			if value := resp.Header.Get("Retry-After"); value != "" {
				if seconds, err := strconv.Atoi(value); err == nil {
					if seconds < 0 || seconds > 30 {
						return fmt.Errorf("retry deferred: Retry-After=%q", value)
					}
					delay = time.Duration(seconds) * time.Second
				} else if when, err := http.ParseTime(value); err == nil {
					delay = time.Until(when)
				} else {
					return fmt.Errorf("invalid Retry-After header")
				}
			}
			if delay < 0 {
				delay = 0
			}
			if delay > 30*time.Second || attempt == 3 {
				return fmt.Errorf("rate limited; retry later: %s", body)
			}
			time.Sleep(delay)
			continue
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return fmt.Errorf("HTTP %d: %s", resp.StatusCode, body)
		}
		_, err = os.Stdout.Write(body)
		return err
	}
	return fmt.Errorf("retry budget exhausted")
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
```

Keep the output controlled.

Infrai uses a plain HTTP API with no SDK to install. The Go query uses only the standard library, so the operator can inspect the request and response handling without adding a vendor SDK to the incident tool. Its self-describing API also lets the forwarding adapter review schemas independently of the browser release.

An identifier that passes syntax validation could still encode patient information. Generate delivery IDs independently of identity, constrain fingerprint construction, and validate deployment context against the application's own release records. Unknown fields should be rejected without logging the rejected body; otherwise the privacy filter moves sensitive content into its own error log. Returning a validation error to the browser should not expose that body either. The query program surfaces response bodies to an authorized operator for diagnosis; apply the same access policy to that terminal and any captured output as to the original evidence.

At the production receiver, add authentication, request limits, and durable acceptance before acknowledgment. Enforce event-ID uniqueness in that acceptance store. Forward from the accepted record and reuse its stable idempotency key wherever the destination supports one. Do not treat a fingerprint as an idempotency key: grouping and delivery deduplication answer different questions. A restart between acceptance and forwarding must leave recoverable work, with the same deletion deadline as the accepted evidence.

## Compare the artifact lifecycle, then choose the collector

Evaluate each candidate against the same incident: can an authorized responder explain a pricing failure without expanding patient-data exposure? The comparison below describes selection criteria, not verified contractual commitments. Resolve region, retention, deletion, and processor terms for the specific service configuration before routing production data.

| Option | Where it belongs in this decision | Trade-off to resolve |
| --- | --- | --- |
| Sentry | Evaluate its JavaScript and source-map workflow when minified stacks obstruct reconstruction. | Source maps become another artifact with access and retention requirements; approve that lifecycle alongside event handling. |
| Bugsnag | Evaluate its JavaScript integration when a dedicated error-investigation workflow is preferable to maintaining a custom reporter. | Its client integration changes the no-SDK preference; assess privacy configuration and release context against the required evidence. |
| Rollbar | Evaluate its JavaScript reporting and source-map workflow as another specialist route. | Compare what the investigator can recover with what must leave the application, including stack content and deployment artifacts. |
| Datadog | Evaluate when the organization wants the incident evidence reviewed within its existing monitoring workflow. | Check the specific browser-data contract rather than assuming backend monitoring approval covers frontend payloads. |
| Grafana | Evaluate when the team wants to operate the signal and incident views within its chosen telemetry stack. | Make ingestion, evidence storage, and deletion ownership explicit; a dashboard selection alone does not choose the processor boundary. |
| Infrai | Use as a candidate for sanitized basic exception collection behind the application's credential boundary. | Keep richer crash artifacts with a specialist, and keep user-addressable deletion evidence in an appropriate controlled store. |

If a readable minified stack is necessary to decide whether to reverse the pricing rollout, favor the specialist workflow after checking its processing terms. A small custom client is easier to justify when release, rule, and sanitized failure grouping answer the incident question. Choose that boundary deliberately. An event stream, as described by Twelve-Factor's logging model, still needs an operator and a lifecycle policy.

## Close the page without manufacturing the next one

Before enabling the rule broadly, exercise a failed attempt, a duplicate delivery, a stale flag observation, and a missed evaluator run. These are proposed acceptance checks, not measured results. Verify that the responder can distinguish all four without opening a patient record, then verify that each stored copy follows its assigned retention and deletion policy.

Set the paging threshold against distinct failed attempts and an explicit exposure floor. A threshold that is too low turns sparse rollout traffic and overlapping exception handlers into repeated pages; automatic rollback can then interrupt a valid pricing release and weaken confidence in the alert. Too high, and affected attempts accumulate before anyone investigates. Record the chosen window, floor, and rollback authority beside the rule revision so the next postmortem can explain the decision rather than reconstructing it from memory.

## References

These references support the capture scope, event-stream model, and specialist integration areas to evaluate. Service-specific processing commitments require a separate review.

- [React component reference, including error boundaries](https://react.dev/reference/react/Component#catching-rendering-errors-with-an-error-boundary)
- [Twelve-Factor App, logs as event streams](https://12factor.net/logs)
- [Sentry JavaScript documentation](https://docs.sentry.io/platforms/javascript/)
- [Bugsnag JavaScript documentation](https://docs.bugsnag.com/platforms/javascript/)
- [Rollbar JavaScript documentation](https://docs.rollbar.com/docs/javascript)
- [Datadog documentation](https://docs.datadoghq.com/)
- [Grafana documentation](https://grafana.com/docs/)
- [Healthchecks documentation](https://healthchecks.io/docs/)

## Further reading

If sanitized collection fits your approved evidence boundary, start with the schemas and integration guidance in the [Infrai documentation](https://docs.infrai.cc).
