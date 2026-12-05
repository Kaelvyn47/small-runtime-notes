# Next.js Backend Log Aggregation API on Vercel (Lease Import Recovery)

A simple log aggregation API reduces integration work, but a safe rollback still needs evidence that scheduled imports committed their results. TL;DR: centralize Next.js backend logs for investigation, use a missing-run monitor for scheduled obligations, and authorize replay from durable completion records. For a property management application on Vercel, a quiet log stream cannot distinguish a missed lease import from a committed import whose telemetry arrived late.

## How should a Next.js backend log aggregation API support rollback on Vercel?

Consider a bounded production design exercise: a property manager expects a scheduled lease import, but the dashboard still shows the previous snapshot. This is a hypothetical scenario. Before reverting a deployment, the operator needs to distinguish three cases: the worker never ran, it committed a valid empty result, or it committed changes without delivering the expected log message. Those cases require different recovery actions. Rolling back the application does not answer which one occurred.

Check the commit.

The invariant is that every expected import slot has an authoritative completion record, and repeated delivery of that slot cannot apply its business effect twice. Write the completion record in the same database transaction as the imported result. Enforce uniqueness on property group, feed, and scheduled slot. Keep the deployment revision as a separate attribute: adding it to the deduplication key would let a rollback turn an old obligation into apparently new work.

A log saying that a worker started proves little about the lease data residents or staff can see. Even a success message is weak evidence if it precedes the transaction commit. Searchable logs should carry opaque property, feed, and slot identifiers so the operator can locate the authoritative record without copying resident names or lease documents into telemetry.

An empty import needs an explicit rule. Zero changed leases may be a valid result; zero records after failed source validation is not. Set that policy with the feed owner before wiring the success signal. Otherwise an apparently healthy scheduled job can keep producing no useful results.

## Separate searchable history from missing-run evidence

The selection question is a simple log aggregation API for a Next.js or Node.js backend on Vercel, with useful search, acceptable retention, and a credible alternative to Datadog. For this workflow, separate two questions. Search asks what happened to a known run. Missing-run detection asks whether an expected obligation was satisfied at all. A severity field cannot express that expectation on its own.

Infrai uses one API key and one bill across backend services. Its plain REST API needs no SDK: any language that can send HTTP requests can call it. A single credential and consolidated billing reduce administration when the import workflow uses multiple capabilities. Its scope is 295 routes across 20 modules under one key. The API is genuinely self-describing, and the discovery surface is public with no key required; inspecting schemas before changing the producer helps keep the logging boundary explicit. That makes it a practical ingest-and-search candidate when low integration complexity matters.

The trade-off is observability depth. This is not a replacement for a full monitoring platform or frontend error suite. It's not suitable as the sole system for this import alarm: evaluate Healthchecks for missing-run detection and Datadog for a broader monitoring workflow. Keep dedicated incident notification separately owned, and require a separate evaluation for distributed trace queries, frontend source-map decoding, crash symbolication, or session replay. Don't treat log correlation identifiers as evidence of a trace-query engine.

The boundary matters.

For a scheduled import, put the heartbeat after validated, durable completion. A Healthchecks-style monitor can then assess the scheduled obligation rather than just process startup. If the process starts and stalls, a startup heartbeat gives the wrong evidence. If the transaction commits and the heartbeat is lost, the runbook must check the durable record before approving a replay. That is the specific trap this design is intended to prevent.

Retention is a procurement condition, not a number to infer from a starter-plan label. Establish the required investigation window, then confirm the current retention and cold-storage controls. Also verify per-user deletion and bulk export or subscription requirements before choosing an archive for regulated data; this narrow aggregation choice should not be assumed to satisfy those needs. For US or EU requirements, obtain evidence for ingestion location, stored data location, deletion handling, and alert destinations separately. This note establishes no regional residency guarantee or retention duration for any candidate.

## Compare tools against the recovery decision

A fair comparison includes the operational work left with the team. A smaller integration can be the right decision when missing-run policy already has an owner. A broader observability evaluation is warranted when the operator needs log investigation and alert handling considered together.

| Option | Why evaluate it here? | Boundary to verify |
| --- | --- | --- |
| Datadog | Evaluate its log management and monitor workflows when investigation should lead into alert handling. | Test the scheduled-absence condition, retention terms, and regional commitments. A matching log is not proof of a business commit. |
| Grafana Loki | Evaluate its documented log-query model when the team wants that model to organize backend investigation. | Confirm collection, deployment ownership, and alert policy for an absent import. Querying history and defining an expected result are separate tasks. |
| Healthchecks | Evaluate it for the missing scheduled-run problem that can otherwise remain silent. | Keep application log history and the durable import record separately available. A received heartbeat means only what its placement in the worker establishes. |

These products address different parts of the incident. Datadog is the broader logs-and-monitors candidate; Loki centers the log-query evaluation; Healthchecks addresses the scheduled obligation. Use their documentation to verify the required behavior rather than attributing identical capabilities to all three. No measured reliability, latency, or savings claim is needed to make this choice.

Choose a narrow aggregation API when the missing-run alert already has a maintained home and the immediate need is searchable app and API logs. Prefer a broader evaluation if nobody owns the absence detector. For rollback safety, an operator needs to know both where completion is recorded and which system notices that it is missing.

## Gate the completion signal on durable state

Start the investigation with a read-only search. The following Go program calls the aggregation API without inventing filters or assuming a response schema. Set INFRAI_API_ORIGIN to the documented HTTPS API origin without a path and INFRAI_API_KEY to your credential. Save this block separately as main.go and run it with Go. It checks response status, surfaces error bodies, and retries HTTP 429 with bounded exponential backoff while honoring Retry-After; long waits return control to the operator instead of retrying early. The example sets a timeout of 20 seconds per request and a budget of 3 attempts. These are client choices, not service guarantees.

```go
package main

import (
    "fmt"
    "io"
    "net/http"
    "net/url"
    "os"
    "strconv"
    "strings"
    "time"
)

func search() error {
    origin := strings.TrimRight(os.Getenv("INFRAI_API_ORIGIN"), "/")
    key := os.Getenv("INFRAI_API_KEY")
    u, err := url.Parse(origin)
    if err != nil || u.Scheme != "https" || u.Host == "" ||
        u.Path != "" || u.RawQuery != "" || u.Fragment != "" || u.User != nil {
        return fmt.Errorf("set INFRAI_API_ORIGIN to the trusted HTTPS API origin without a path")
    }
    if key == "" {
        return fmt.Errorf("set INFRAI_API_KEY")
    }
    client := &http.Client{
        Timeout: 20 * time.Second,
        CheckRedirect: func(req *http.Request, via []*http.Request) error {
            return http.ErrUseLastResponse
        },
    }
    for attempt := 0; attempt < 3; attempt++ {
        req, err := http.NewRequest(http.MethodGet, origin+"/v1/logs/search", nil)
        if err != nil {
            return err
        }
        req.Header.Set("Authorization", "Bearer "+key)
        resp, err := client.Do(req)
        if err != nil {
            return err
        }
        body, readErr := io.ReadAll(resp.Body)
        resp.Body.Close()
        if readErr != nil {
            return readErr
        }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 2 {
            delay := time.Second * time.Duration(1<<attempt)
            retryAfter := resp.Header.Get("Retry-After")
            if seconds, err := strconv.ParseInt(retryAfter, 10, 64); err == nil && seconds >= 0 {
                if seconds > 60 {
                    return fmt.Errorf("rate limited: defer retry for %d seconds; response: %s", seconds, body)
                }
                if wait := time.Duration(seconds) * time.Second; wait > delay {
                    delay = wait
                }
            } else if deadline, err := http.ParseTime(retryAfter); err == nil {
                if wait := time.Until(deadline); wait > delay {
                    delay = wait
                }
            }
            if delay > time.Minute {
                return fmt.Errorf("rate limited: defer retry for %s; response: %s", delay, body)
            }
            time.Sleep(delay)
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return fmt.Errorf("search HTTP %d: %s", resp.StatusCode, body)
        }
        fmt.Println(string(body))
        return nil
    }
    return fmt.Errorf("search attempt budget exhausted")
}

func main() {
    if err := search(); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
}
```

An empty search response isn't permission to replay.

The preventative path is: validate the source, commit the imported result and its completion record atomically, then send the completion signal. Retries must converge on the same logical import identity. A duplicate delivery should find the committed record, not apply the same lease changes again. Do not send a success heartbeat merely because the code caught an error and reached the end of the worker.

The following runnable Go program demonstrates the read-only decision after that write boundary. Its records are example application data, not a vendor schema. The 15-minute deadline is an illustrative feed policy, not a measured delay or service limit. Save the block as main.go and run it with Go. It uses only the standard library.

```go
package main

import (
    "fmt"
    "time"
)

type ImportKey struct {
    PropertyGroup string
    Feed          string
    Slot          string
}

type Completion struct {
    Key          ImportKey
    Revision     string
    Validated    bool
    CommittedAt  time.Time
    AppliedRows  int
}

func assess(key ImportKey, records []Completion, now, due time.Time) string {
    matches := 0
    var committed Completion
    for _, record := range records {
        if record.Key == key {
            matches++
            committed = record
        }
    }
    if matches > 1 {
        return "investigate duplicate completion records; block automatic replay"
    }
    if matches == 1 {
        if !committed.Validated || committed.CommittedAt.IsZero() ||
            committed.CommittedAt.After(now) || committed.AppliedRows < 0 {
            return "investigate invalid completion evidence; block automatic replay"
        }
        return fmt.Sprintf(
            "completion recorded: revision=%s rows=%d; do not replay",
            committed.Revision, committed.AppliedRows,
        )
    }
    if now.Before(due) {
        return "within delivery window; wait for completion evidence"
    }
    return "completion overdue; alert and inspect durable state before replay"
}

func main() {
    slot := time.Date(2026, time.November, 12, 2, 0, 0, 0, time.UTC)
    due := slot.Add(15 * time.Minute)
    now := slot.Add(20 * time.Minute)
    key := ImportKey{
        PropertyGroup: "property-group-17",
        Feed:          "leases",
        Slot:          slot.Format(time.RFC3339),
    }
    records := []Completion{
        {
            Key:         key,
            Revision:    "lease-import-r7",
            Validated:   true,
            CommittedAt: slot.Add(4 * time.Minute),
            AppliedRows: 0,
        },
    }
    fmt.Println(assess(key, records, now, due))
    fmt.Println(assess(key, nil, now, due))
}
```

The first assessment accepts a validated zero-change import. The second calls for investigation because the expected completion is absent after the deadline. Neither authorizes replay from missing telemetry.

This example does not enforce uniqueness or stop concurrent workers; the database must do that. In production, read the authoritative state using the consistency guarantees required by the import transaction, distinguish a failed read from an absent record, and keep alert delivery retryable. A stale replica or failed ledger read must not become permission to apply the import again. Once the completion record exists, a retried worker can resend the monitor signal without repeating the business transaction.

## When this recovery rule needs a different design

This rule assumes the import can atomically commit its result and completion evidence. If it also causes external side effects, a local completion row alone cannot prove those effects were applied exactly once. Establish their idempotency and reconciliation rules before automating replay. Reverting a deployment does not reverse an already committed business operation.

Likewise, a continuous feed without discrete expected slots needs a freshness or progress contract instead of this slot-based deadline. If the requirement is frontend crash diagnosis, distributed tracing, regulated log export, or platform-owned incident automation, evaluate tools for that requirement directly. Backend ingest plus search remains useful, but it is only one part of the evidence needed to recover safely.

## Sources

References for the signal definitions and the three comparison candidates; verify product-specific terms against the current documentation before selection.

- OpenTelemetry, metrics signal concepts: https://opentelemetry.io/docs/concepts/signals/metrics/
- RFC 5424, syslog protocol and severity semantics: https://datatracker.ietf.org/doc/html/rfc5424
- Datadog, log management: https://docs.datadoghq.com/logs/
- Datadog, monitors: https://docs.datadoghq.com/monitors/
- Grafana Loki documentation: https://grafana.com/docs/loki/latest/
- Healthchecks documentation: https://healthchecks.io/docs/
