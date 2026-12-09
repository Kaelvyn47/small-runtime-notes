# Node.js Catalog Video Capabilities: Moderation Gates for Resolution and Duration

A proposed page reads: “Catalog promo blocked: a background-removed product photo has no applicable moderation decision.” The on-call sees a pending product campaign, an object revision, and a worker attempt. Treat this as a publication gate requiring investigation. Check video generation API capabilities before accepting resolution and duration commitments, and keep the moderation gate independent. This is a runbook scenario, not a reported production incident.

Short answer: read video capabilities at startup, validate resolution and duration against that snapshot, and refresh it periodically. For an e-commerce pipeline that removes backgrounds from product photos before making promotional videos, add a separate moderation coverage gate. A supported output size does not establish that either the source photo or its derivative has passed the checks your catalog policy requires.

Hold the publication.

## What should have fired before the campaign was blocked?

The earlier signal is missing coverage on an artifact that is about to cross a processing boundary. Waiting until the scheduled publication makes the symptom urgent while leaving its cause ambiguous. A capability mismatch, an incomplete moderation decision, and a queue retry need different responses, even if all three leave a campaign waiting.

Work backward from the blocked product. Identify the original photo revision, the cutout revision, the moderation policy revision, and the requested video settings. Then inspect the capability snapshot used when the customer selected those settings. Keep these identifiers in the job record so a responder can distinguish a changed input from a repeated delivery. A product ID alone cannot answer that question: replacing its photograph changes the work without changing the product.

For a concrete acceptance fixture, use one product with 2 photo revisions and deliver the processing task twice. These are test inputs, not measured production results. The second delivery should reuse the same logical task identity; the replacement photograph should receive a different identity and require its own applicable moderation decision. Otherwise an apparently successful deduplication can suppress legitimate work.

That is the trap.

Do not substitute file acceptance for content acceptance. The MDN image-format guide is useful when defining accepted image types, but it does not establish your moderation policy or a provider's coverage. Background removal and moderation answer different questions, too. A clean cutout is not evidence of an approved catalog image.

## How should a Node.js API check video generation capabilities before promising resolution or duration?

For a Node.js application offering promotional video generation, make capability discovery part of startup and a scheduled refresh. Populate selectable resolution and duration from the supported capabilities rather than hardcoding promises in the UI. Validate again on the server when accepting a request. A cached browser selection is evidence of what the customer saw, not proof that the current backend still supports it.

The capability check answers whether the requested output is supported. The moderation check answers whether the relevant content may proceed under your policy. Record both decisions separately. If either decision is absent, keep the job awaiting a decision instead of silently treating absence as approval. Choose a refresh interval and a maximum snapshot age for your workload; no universal interval follows from the existence of a capabilities endpoint.

Infrai offers one key, one bill, and one REST API for storage, processing, and jobs, with no SDK to install. Its self-describing public discovery surface provides schemas and runnable examples, so wiring a new capability starts with reading an endpoint. Its documented idempotency convention helps when a background-removal task is delivered again. You still own the decision about which artifact and policy revision a moderation result covers.

The main trade-off is dependency concentration: one vendor to trust, one bill, and one outage surface. A combined platform is not suitable for teams that require storage and processing to remain independently replaceable at the service boundary; prefer the assembled stack when that separation is a requirement.

For the alternative S3 + sharp worker + BullMQ stack, count the boundaries honestly. S3 needs AWS access, and the queue needs a Redis connection and its authentication; sharp runs in your worker rather than introducing another service credential. With AWS and a separately managed Redis service, the design has 2 service signups and 2 access configurations, plus worker deployment. Hosting Redis yourself changes the signup count and adds operational responsibility. Replacing the local processor with a hosted transform service adds that provider's signup and token. You write the object-to-job handoff, credential plumbing, retry policy, and correlation between artifacts yourself.

Neither arrangement removes the moderation decision.

## Compare coverage at the boundary you intend to publish

Keep Cloudinary, imgix, ImageKit, and remove.bg on the candidate list alongside an assembled stack. Do not turn their presence in a comparison into an assertion that they all cover your particular moderation policy. This note does not establish their category coverage, thresholds, or video output limits. Resolve those questions with current primary documentation and a policy-specific acceptance set before choosing.

| Candidate | Decision to make for this catalog workflow | Evidence required before selection |
| --- | --- | --- |
| Cloudinary | Would its documented workflow cover both the cutout handoff and your required content checks? | Trace a source revision and its derivative through the proposed workflow; identify every external moderation dependency. |
| imgix | Does the proposed image-processing boundary fit where you need to attach moderation decisions? | Show where source and derivative decisions are recorded, and how a changed source invalidates prior approval. |
| remove.bg | Would a focused background-removal boundary make the processing stage easier to operate? | Establish the separate moderation and orchestration responsibilities, then test their handoff. |
| S3 + sharp worker + BullMQ | Is owning the storage, processor, and queue glue acceptable? | Demonstrate consumer idempotency and artifact revision tracking across repeated deliveries. |

These are selection tests, not a feature ranking. A focused processor can be the better fit when the team already owns moderation and scheduling. A combined API can be the better fit when credential and integration boundaries dominate the work. Neither wins merely by accepting an image.

Use the same product-photo fixtures across candidates and make the required moderation categories explicit. If a provider's documentation does not establish a category you need, keep that requirement unresolved until you have evidence. Do not infer coverage from a product name, a successful transformation, or a generic “safe” label. For video settings, apply the same discipline to resolution and duration: inspect the current supported capabilities before presenting a commitment.

## Instrument the storage-to-processing handoff

The instrumentation change is to record a decision trail at each transition: capability snapshot identity and age, source revision, transformation task identity, applicable moderation decision, and the next allowed state. These are application records, not proposed vendor response fields. Emit the reason a transition was withheld so the on-call does not have to reconstruct it from a queue depth chart.

The focused Go example below exercises one seam: private storage retrieval followed by background removal. It intentionally leaves moderation and video generation outside this executable. A successful run establishes only that the storage output reached the processor; publication still requires the separate gates above.

Request and response field names must come from the discovered schemas. Supply the storage response's JSON Pointer as the fourth argument, and a schema-valid processing request template as the fifth. The template uses the local string sentinel `$SOURCE` wherever that selected storage value belongs. The sentinel is an application convention, not an API field. Use a supported presigned source URL for private storage; keep it out of logs and never attach the API authorization header when fetching that signed URL.

Save this as `handoff.go`. Run it with `go run handoff.go BUCKET OBJECT_KEY TASK_ID SOURCE_POINTER PARAMS_FILE`, setting `INFRAI_API_KEY` and `API_BASE_URL` to the documented API key and HTTPS base URL in the environment first. Use the same task ID for retries of one immutable source revision and one transformation configuration. A changed source or configuration needs a new task ID.

```go
package main

import (
    "bytes"
    "crypto/sha256"
    "encoding/hex"
    "encoding/json"
    "fmt"
    "io"
    "net/http"
    "net/url"
    "os"
    "strconv"
    "strings"
    "time"
)

var base = strings.TrimRight(os.Getenv("API_BASE_URL"), "/")

var client = &http.Client{Timeout: 30 * time.Second}

func request(method, path string, body []byte, task string) ([]byte, error) {
    key := os.Getenv("INFRAI_API_KEY")
    parsed, err := url.Parse(base)
    if err != nil || parsed.Scheme != "https" || parsed.Host == "" || parsed.Path != "/v1" {
        return nil, fmt.Errorf("API_BASE_URL must be the documented HTTPS v1 base URL")
    }
    if key == "" {
        return nil, fmt.Errorf("INFRAI_API_KEY is required")
    }
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequest(method, base+path, bytes.NewReader(body))
        if err != nil {
            return nil, err
        }
        req.Header.Set("Authorization", "Bearer "+key)
        if method == http.MethodPost {
            req.Header.Set("Content-Type", "application/json")
            req.Header.Set("Idempotency-Key", task)
        }
        resp, err := client.Do(req)
        if err != nil {
            return nil, err
        }
        data, readErr := io.ReadAll(resp.Body)
        resp.Body.Close()
        if readErr != nil {
            return nil, readErr
        }
        if resp.StatusCode >= 200 && resp.StatusCode < 300 {
            return data, nil
        }
        if resp.StatusCode != http.StatusTooManyRequests || attempt == 3 {
            return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, data)
        }
        pause := time.Second * time.Duration(1<<attempt)
        retry := resp.Header.Get("Retry-After")
        if seconds, err := strconv.Atoi(retry); err == nil && seconds >= 0 {
            if delay := time.Duration(seconds) * time.Second; delay > pause {
                pause = delay
            }
        } else if when, err := http.ParseTime(retry); err == nil {
            if delay := time.Until(when); delay > pause {
                pause = delay
            }
        }
        time.Sleep(pause)
    }
    return nil, fmt.Errorf("retry budget exhausted")
}

func selectValue(value any, pointer string) (any, error) {
    if pointer == "" {
        return value, nil
    }
    if !strings.HasPrefix(pointer, "/") {
        return nil, fmt.Errorf("source pointer must start with /")
    }
    for _, token := range strings.Split(pointer[1:], "/") {
        token = strings.ReplaceAll(strings.ReplaceAll(token, "~1", "/"), "~0", "~")
        switch node := value.(type) {
        case map[string]any:
            var exists bool
            value, exists = node[token]
            if !exists {
                return nil, fmt.Errorf("source pointer has no matching member")
            }
        case []any:
            index, err := strconv.Atoi(token)
            if err != nil || index < 0 || index >= len(node) {
                return nil, fmt.Errorf("source pointer has an invalid index")
            }
            value = node[index]
        default:
            return nil, fmt.Errorf("source pointer traverses a scalar")
        }
    }
    return value, nil
}

func inject(value, source any) (any, int) {
    count := 0
    switch node := value.(type) {
    case string:
        if node == "$SOURCE" {
            return source, 1
        }
    case map[string]any:
        for key, child := range node {
            replaced, n := inject(child, source)
            node[key], count = replaced, count+n
        }
    case []any:
        for index, child := range node {
            replaced, n := inject(child, source)
            node[index], count = replaced, count+n
        }
    }
    return value, count
}

func run() error {
    if len(os.Args) != 6 {
        return fmt.Errorf("usage: handoff BUCKET OBJECT_KEY TASK_ID SOURCE_POINTER PARAMS_FILE")
    }
    bucket, object, task := os.Args[1], os.Args[2], os.Args[3]
    if bucket == "" || object == "" || task == "" {
        return fmt.Errorf("bucket, object key, and task ID must be nonempty")
    }
    template, err := os.ReadFile(os.Args[5])
    if err != nil {
        return err
    }
    var params any
    if err := json.Unmarshal(template, &params); err != nil {
        return err
    }
    path := "/storage/object/get/" + url.PathEscape(bucket) + "/" + url.PathEscape(object)
    stored, err := request(http.MethodGet, path, nil, "")
    if err != nil {
        return err
    }
    var envelope any
    if err := json.Unmarshal(stored, &envelope); err != nil {
        return err
    }
    source, err := selectValue(envelope, os.Args[4])
    if err != nil {
        return err
    }
    params, replacements := inject(params, source)
    if replacements == 0 {
        return fmt.Errorf("processing template must contain a $SOURCE value")
    }
    payload, err := json.Marshal(params)
    if err != nil {
        return err
    }
    digest := sha256.Sum256([]byte(task))
    result, err := request(http.MethodPost, "/image/background_remove",
        payload, hex.EncodeToString(digest[:]))
    if err != nil {
        return err
    }
    fmt.Println(string(result))
    return nil
}

func main() {
    if err := run(); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
}
```

Both calls use the same key and base URL. The storage result supplies the processing input, with no guessed response member name. The example checks HTTP status, preserves error bodies, and backs off on HTTP 429 while honoring a longer Retry-After value. It does not automatically retry an ambiguous transport failure. Let the worker retry with the same durable task identity after recording the attempt.

There is a subtle boundary here: a renewed presigned URL can change even when the underlying photo has not. Deriving the task identity from that temporary URL would defeat deduplication. Derive it from the immutable object revision and transformation configuration instead, and retain a durable completion record in the consumer. The platform's default deduplication window is 24 hours; it does not replace your job ledger.

For scheduling, let cron trigger a queue worker for longer work. Keep a cron execution timeout at or below 900 seconds, queue delay at or below 604800 seconds, and retention at or below 30 days. Treat standard queue deliveries as at-least-once. A duplicate delivery must not create a second publication or attach an old moderation decision to a new derivative. These limits belong in local validation, where an invalid schedule can be rejected before it becomes an operational mystery.

## Set the page threshold against the cost of a false positive

Close the loop by separating a blocked artifact from a page-worthy service condition. A single missing decision should hold that artifact and expose its reason. Page on a sustained inability to make progress within a defined publication objective, with the blocked population and oldest age attached. Choose those thresholds from the campaign deadline and review capacity; the example's retry count is not an alert threshold.

An overly sensitive page policy turns every expected review delay into an interruption. An overly permissive content threshold can send acceptable photos into manual review, delaying a campaign even while the queue is healthy. Those are different false positives, and they need different owners. Measure both before tightening the policy.

Do not make the queue look healthy by lowering the publication gate. Restore the missing decision or correct the capability commitment, then release only the artifacts whose evidence is complete.

References: the sources below support format handling and the alternative stack's component boundaries. They are starting points for candidate validation, not evidence of a measured moderation comparison.

## Further reading

- [MDN, Image file type and format guide](https://developer.mozilla.org/en-US/docs/Web/Media/Formats/Image_types)
- [Amazon S3 documentation](https://docs.aws.amazon.com/AmazonS3/latest/userguide/Welcome.html)
- [sharp documentation](https://sharp.pixelplumbing.com/)
- [BullMQ documentation](https://docs.bullmq.io/)
- [Cloudinary documentation](https://cloudinary.com/documentation)
- [imgix documentation](https://docs.imgix.com/)
- [ImageKit documentation](https://imagekit.io/docs)
- [remove.bg API documentation](https://www.remove.bg/api)
