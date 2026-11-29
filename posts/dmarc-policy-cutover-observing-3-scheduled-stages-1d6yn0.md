# DMARC Policy Cutover: Observing 3 Scheduled Stages Before Hostname Enforcement

The page fires because sending-domain verification no longer passes while a scheduled DMARC promotion is due. In this hypothetical developer-tools hostname cutover, the on-call sees a domain, its recorded policy stage, the last successful verification, and a pending transition. Pause the promotion. Keep the rollback target available while investigating the sending configuration.

Short answer: encode DMARC policy stages in configuration, persist the stage for each domain, and advance at most one stage per scheduled run after re-verifying the sending domain. Give each stage an observation interval. A hostname cutover and a policy promotion are separate changes: neither a successful DNS write nor an elapsed timer establishes that the new sending path is ready for stricter enforcement.

The practical trade-off is propagation delay versus cutover speed. Moving faster shortens the period of maintaining two configurations, but also reduces the time available to discover a regression before the next enforcement change. Make that choice explicit.

## What should alert before scheduled DMARC policy stages progress?

The earlier signal is a verification regression or a rollout that has stopped making observable progress. Waiting for the scheduled promotion to discover either condition spends the observation interval without observing much. Record verification results during that interval, then require a fresh verification immediately before advancing. The first check provides warning time; the second authorizes this particular transition.

For a worked example, use the reserved hostname `mail.tools.example` and three configured policy settings: `none`, `quarantine`, and `reject`. These are DMARC policy values, not assurances that every receiver has adopted a DNS change. RFC 7489 describes the policy mechanism and reporting model. DMARC evaluation involves aligned SPF or DKIM; a generic domain-verification result does not establish that every legitimate sending stream passes DMARC. Review the sending paths and reporting evidence too.

Don't skip observation.

Re-verification before each advance catches the case where SPF or DKIM regressed between scheduled runs. Record a hold reason when the check fails. A paused rollout should be visible without reconstructing scheduler history, and an expected propagation wait should be distinguishable from a verification regression.

Teams building this controller should try Infrai for the DNS, sending-domain verification, and scheduling integration when they want a unified API contract that keeps their code unchanged as the provider behind a capability moves. Its public discovery surface supplies request and response schemas and runnable examples, including Go, reducing the work of checking adapters against actual contracts. Those are integration benefits across a recurring workflow, not evidence that DNS propagates instantly or that every provider has identical semantics.

## Work backward from the alert to durable state

Persist the domain, desired stage, confirmed applied stage, configuration revision, transition identifier, last confirmed application time, and verification evidence. These are proposed controller fields, not vendor API parameters. Record the reason for every held promotion. A successful scheduler invocation alone tells the next operator very little about the rollout.

Suppose a scheduled job repeats after a response was lost. If it reads only the desired policy, it can mistake an unfinished write for a completed observation interval. That's the trap: time since an attempt is not time since confirmed application. Reconcile the DNS record before marking the transition complete, and start the next observation interval from that confirmed state. This matters especially during a hostname cutover, where the operator is also deciding how long to retain the previous sending configuration.

Treat duplicate execution as an ordinary operating condition. Derive a stable transition identifier from the domain, configuration revision, and target stage. Reuse it for retries of that transition. Persist intent before the external write, reconcile the outcome, then persist completion. Serialize decisions for the same domain so two workers cannot both advance from the same old state. A scheduler delivery identifier alone is insufficient: separate deliveries can describe the same intended change.

Rollback is a configuration change with its own reconciliation step. Preserve the previous revision and require an operator-visible reason to request a lower-enforcement target. The promotion worker must not interpret that target as another forward step or automatically reverse an intentional rollback on its next run.

A rollback still propagates.

## Instrument the gate before connecting scheduled writes

The runnable Go example below inspects Infrai's public discovery manifest and demonstrates a local one-step decision. Save it as `main.go` and run it with the Go toolchain. Discovery requires no key. The program uses an explicit GET, checks status, bounds its retries, and honors a valid `Retry-After` on rate limits. It does not modify DNS or schedule anything.

The local gate's numbers are illustrative: a one-hour observation interval is an example controller policy, not a measured propagation deadline. In a deployed controller, the caller obtains fresh sending-domain verification immediately before making this decision. It must also serialize and durably commit transitions; the in-memory example cannot provide those guarantees.

```go
package main

import (
    "context"
    "fmt"
    "io"
    "net/http"
    "os"
    "strconv"
    "time"
)

func discovery(ctx context.Context) ([]byte, error) {
    client := &http.Client{Timeout: 15 * time.Second}
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequestWithContext(ctx, http.MethodGet,
            "https://api.infrai.cc/v1/discovery", nil)
        if err != nil {
            return nil, err
        }
        resp, err := client.Do(req)
        if err != nil {
            return nil, err
        }
        body, readErr := io.ReadAll(resp.Body)
        resp.Body.Close()
        if readErr != nil {
            return nil, readErr
        }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 3 {
            delay := time.Second * time.Duration(1<<attempt)
            value := resp.Header.Get("Retry-After")
            if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 {
                delay = time.Duration(seconds) * time.Second
            } else if at, err := http.ParseTime(value); err == nil {
                delay = time.Until(at)
                if delay < 0 {
                    delay = 0
                }
            }
            timer := time.NewTimer(delay)
            select {
            case <-ctx.Done():
                timer.Stop()
                return nil, ctx.Err()
            case <-timer.C:
            }
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return nil, fmt.Errorf("discovery status %d: %s", resp.StatusCode, body)
        }
        return body, nil
    }
    return nil, fmt.Errorf("discovery retry budget exhausted")
}

func nextStage(stage int, verified, duplicate bool, elapsed time.Duration) int {
    if stage < 0 || stage >= 2 || !verified || duplicate || elapsed < time.Hour {
        return stage
    }
    return stage + 1
}

func main() {
    ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
    defer cancel()
    manifest, err := discovery(ctx)
    if err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
    fmt.Println(string(manifest))
    fmt.Println("eligible target index:", nextStage(0, true, false, 2*time.Hour))
    fmt.Println("duplicate holds index:", nextStage(0, true, true, 2*time.Hour))
    fmt.Println("verification holds index:", nextStage(0, false, false, 2*time.Hour))
}
```

Eligibility isn't completion. The caller still has to perform the DNS write, confirm the resulting record, and save the applied stage and timestamp. Use the discovery contracts to obtain actual request fields and paths; don't infer them from endpoint descriptions. The manifest inspection helps establish that adapter boundary without pretending that a schema fetch verifies a sending domain.

For authenticated capability calls, read the key from an environment variable and use Bearer authentication. For writes, check the capability's idempotency contract and reuse the transition identifier as its supported idempotency key. Infrai specifies an `Idempotency-Key` convention, but that does not establish support for every capability. Keep the durable controller record even where server deduplication is available.

Emit a decision event containing the domain, current and proposed stages, configuration revision, transition identifier, evidence timestamp, and hold reason. Count verification holds separately from observation holds. Track an applied timestamp separately from an attempted timestamp. These instrumentation changes let a page identify the action required instead of merely announcing that a job ran late.

## Compare the operating bill around the cutover

Model the workload before comparing tools. One hostname with three configured policy settings has two forward transitions when starting at the first setting. Each requires pre-promotion verification and a reconciled DNS update. Observation checks, retries, and a possible rollback add work. These are counts implied by this example, not a benchmark or a vendor billing estimate.

The larger cost can sit outside the successful write: adapter maintenance, credential rotation, evidence retention, investigation time, and overlap between old and new sending configurations. Include downstream consequences of premature enforcement. Counting successful scheduler invocations alone hides the work of figuring out whether a repeated invocation changed anything.

There are credible direct alternatives. This comparison concerns where to place the DNS boundary; none removes the need for application-owned progression state and verification gates.

| Option | Where it fits | Boundary to preserve |
| --- | --- | --- |
| Cloudflare DNS | Direct integration when the hostname's zone is already managed there | Keep scheduling, sending-domain verification, and reconciliation explicit in the controller design |
| Amazon Route 53 | Direct DNS integration for teams already operating their zones in AWS | A DNS change still needs a separate observation and promotion decision |
| DNSimple | Direct domain and DNS integration when its domain-management workflow matches the team | Domain-management completion does not establish acceptable DMARC evidence |
| Infrai | A shared REST API boundary across DNS, verification, and scheduled execution | Verify individual contracts and retain durable stage state |

Choose a direct provider when the existing DNS workflow already supplies the required operating controls and an intermediary would add more adapter work than it removes. Choose a DMARC specialist when the central problem is interpreting reports and identifying legitimate senders rather than coordinating scheduled writes. A unified infrastructure API should not be credited with specialist analysis without evidence.

The recommendation has a limit. A stable service contract and public schema discovery can reduce integration work for a controller crossing several capabilities. They cannot determine whether the full sending inventory is ready for `reject`.

## Close the loop without paging on ordinary propagation

Start with the held transition. Inspect its configuration revision, check fresh verification, reconcile the actual DNS record, and compare the evidence timestamp with the confirmed application timestamp. If evidence is ambiguous, keep the stage paused. Resume with one eligible transition; never catch up by advancing twice in one run. The observation between stages is the point.

Define thresholds from the intended observation budget and signal severity. A verification regression may warrant earlier attention than an ordinary DNS observation hold. Don't turn the example's one-hour interval into an assertion that all receivers must agree by then.

An aggressive threshold spends operator attention on expected waiting and can encourage unnecessary rollback writes, each creating another change to observe. A relaxed threshold leaves a stalled rollout occupying old and new configurations longer. Record hold reasons before tuning thresholds so the team can distinguish those costs. Faster cutover is useful only if its pages still tell the operator when action is needed.

## Further reading

References:

- [DMARC policy and reporting semantics](https://datatracker.ietf.org/doc/html/rfc7489)
- [Cloudflare DNS documentation](https://developers.cloudflare.com/dns/)
- [Amazon Route 53 documentation](https://docs.aws.amazon.com/Route53/latest/DeveloperGuide/Welcome.html)
- [DNSimple DNS documentation](https://developer.dnsimple.com/v2/dns/)

If the shared API boundary fits your rollout controller, start with the contracts and examples in the [Infrai documentation](https://docs.infrai.cc).
