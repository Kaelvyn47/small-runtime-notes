# Scanned Contract Pages: Batch Scheduling to Fix Sideways Inputs Before OCR

Batch throughput favors concurrent page correction, but signing needs a stable document revision. TL;DR: fix sideways scanned contract pages before OCR, publish one immutable corrected revision, and let the signing stage consume only that revision. Use a page-level orientation plan and bounded workers. Keep the original upload and connect every derived artifact to it in the audit record.

For a marketplace production exercise, I would trace one contract from a seller's upload through a scheduled batch, an OCR retry, and server-side signing. Suppose the upload contains 12 scanned pages, with pages 3 and 8 sideways. These are illustrative inputs, not incident measurements. The incident to prevent is a replay that applies another relative turn after the first correction succeeded, leaving extraction and signing attached to different visual states. A successful worker response would hide the real problem: nobody could identify which revision the signer actually received.

Freeze the revision.

The invariant is that a signing attempt refers to exactly one published document artifact, with a recorded orientation decision and OCR lineage. This note uses that invariant to choose where batch work can fan out and where it must stop.

## How should an API fix sideways scanned pages before OCR?

A PDF page's display orientation and the orientation of the scanned image on that page need separate attention. ISO 32000-2 defines the page rotation entry, Rotate, as clockwise rotation in multiples of 90 degrees when the page is displayed or printed. A correction plan should account for effective page rotation, including inheritance, rather than assume that every page starts at zero. Merely seeing an upright page in a viewer is an insufficient acceptance test for the bytes actually supplied to recognition.

For an API approach called from Node.js, keep the application boundary explicit: accept an upload revision, obtain an orientation decision for each affected page, produce a corrected artifact, and pass that artifact to OCR. The orchestration language doesn't settle what the recognition input looks like. Inspect the rendered input that the OCR path will consume. The example below expresses the scheduling boundary in Go; it deliberately leaves PDF parsing and rendering behind an interface.

Distinguish a quarter-turn correction from deskewing. A sideways page needs an orientation decision; a slightly tilted line of text needs a different correction policy. Don't route both through an unqualified rotate operation. For the 12-page example, a plan might specify clockwise display targets of 0 degrees for pages 3 and 8 after accounting for their existing page state. Those targets are illustrative, not a universal prescription for sideways scans: the correct target depends on the source.

Keep the decision observable. Record the source revision, page index convention, existing effective rotation, chosen target, and policy revision. If orientation cannot be decided confidently, hold the contract for review before signing. An ambiguous page is a business decision waiting to happen, not spare queue capacity.

## Schedule around the publication barrier

The useful scheduling unit is the work needed to produce one corrected contract revision. Page analysis may run concurrently, but publish the revision only after its required pages and checks are complete. OCR should consume the published artifact. Signing follows the accepted recognition and document checks, with its own authorization and audit event. Treat these as distinct transitions; a corrected image is not authorization to sign a contract.

There are three practical alternatives. A serial document worker gives a straightforward audit path and makes replay easier to reason about, but a long contract can occupy a worker while smaller ones wait. Unrestricted page fan-out can expose more parallel work, at the expense of more queued intermediate artifacts and a harder assembly boundary. Bounded page work inside a document-level admission limit offers a middle ground. Choose its limits by measuring completed, validated contracts per batch window, rather than celebrating the number of pages dispatched. These are design trade-offs, not measured performance claims.

Bound both layers.

For an illustrative deployment configuration, admit 4 contracts and allow at most 2 active page tasks per contract. That creates a ceiling of 8 concurrent page tasks within this admission group; it says nothing about achieved throughput. A separate render-memory limit may require a lower ceiling. Measure queue age, rendering time, OCR time, and publication delay independently so an operator can see which stage is consuming the batch window. Include contracts held for review in the accounting. Otherwise a batch can appear fast simply because difficult documents never reach completion.

Fairness matters here. A seller submitting a large packet should not indefinitely delay every small contract behind it. Consider separate admission classes by estimated work, while preserving a common publication rule. The trade-off is operational complexity: more classes mean more limits to explain, tune, and test during a rollout.

## Make replay converge on the same artifact

Use an operation identity derived from the tenant scope, source revision, and correction-plan revision. The plan revision must identify the complete immutable page plan, including any transformation settings that affect output. Don't use the scheduler's delivery identifier: another delivery of the same work should converge on the same artifact.

The preventative path below makes the storage contract visible. It is an orchestration example, not a PDF implementation. Store methods must scope every lookup to the supplied operation key. PublishOnce must atomically return the existing winner or publish the candidate; EnsureCorrected must be safe under concurrent calls and must always start from the immutable source. A database uniqueness constraint and immutable artifact storage are possible implementation choices. Neither an in-memory map nor the function name alone provides those guarantees.

```go
package correction

import (
    "context"
    "crypto/sha256"
    "encoding/json"
    "errors"
    "fmt"
)

type Job struct {
    Tenant         string
    SourceRevision string
    PlanRevision   string
}

type Artifact struct {
    Revision string
    Digest   string
}

type Store interface {
    Published(context.Context, string) (Artifact, bool, error)
    EnsureCorrected(context.Context, string, Job) (Artifact, error)
    Validate(context.Context, string, Artifact) error
    PublishOnce(context.Context, string, Artifact) (Artifact, error)
}

func Prepare(ctx context.Context, store Store, job Job) (Artifact, error) {
    if job.Tenant == "" || job.SourceRevision == "" || job.PlanRevision == "" {
        return Artifact{}, errors.New("missing correction identity")
    }
    identity, err := json.Marshal(job)
    if err != nil {
        return Artifact{}, err
    }
    key := fmt.Sprintf("contract-orientation:%x", sha256.Sum256(identity))

    current, found, err := store.Published(ctx, key)
    if err != nil {
        return Artifact{}, err
    }
    if found {
        return current, nil
    }

    candidate, err := store.EnsureCorrected(ctx, key, job)
    if err != nil {
        return Artifact{}, err
    }
    if candidate.Revision == "" || candidate.Digest == "" {
        return Artifact{}, errors.New("incomplete corrected artifact")
    }
    if err := store.Validate(ctx, key, candidate); err != nil {
        return Artifact{}, err
    }
    return store.PublishOnce(ctx, key, candidate)
}
```

The return value is the published winner. Downstream scheduling must use that value, because a concurrent attempt may have published first. Returning the local candidate instead would reopen the ambiguity that this boundary is meant to close. Record the published revision and digest with the completion event, then use a recoverable dispatch mechanism to enqueue OCR against that revision. Publication and downstream dispatch need reconciliation if they aren't committed together.

Acknowledgment comes after durable completion. On cancellation or a transient dependency failure, preserve the same operation identity for replay. On an invalid or undecidable document, move the job to a review state with its reason. Don't spend the entire batch window retrying a permanent input problem. Keep candidate cleanup separate from publication so a late cleanup task cannot remove the winning artifact.

## Rehearse the interruption, then release the batch

The acceptance test should interrupt the path after corrected output is durable but before the scheduler observes completion. Replay the job and verify that the published revision stays the same. Repeat with two workers racing on the same identity. Also interrupt after publication but before OCR dispatch; reconciliation should recover the missing downstream work without selecting another document revision. These tests exercise the failure boundaries that happy-path rotation checks miss.

Use a small orientation fixture set: upright, clockwise sideways, counterclockwise sideways, upside down, mixed orientation, and an ambiguous page. Include a file whose effective page rotation comes from an inherited entry. Check the actual OCR input, page count and order, and preservation of content needed for signing. For audit acceptance, follow one source revision through the correction decision, corrected digest, recognition result, signing authorization, and signed output record. A digest identifies bytes; the record must still explain who authorized the signing operation.

Release a new correction policy under a new plan revision and limit its initial admission. Compare validated contract completions and review counts against the existing policy before expanding. A change that dispatches pages faster but increases manual review can reduce useful batch throughput. Track storage and rendering work per completed contract as capacity signals; a unit price is not the scheduling argument.

If a batch stalls, stop new admission, inspect the oldest unpublished contracts, and distinguish waiting page work from failed validation. Preserve evidence before replay. Restore admission only after the blocked stage has capacity or the affected inputs have a review disposition.

## Where this boundary should stop

This workflow assumes unsigned inputs that may be transformed before server-side signing. Already signed documents need a separate preservation and signature-validation policy; do not treat the correction pipeline as permission to rewrite them. If another system owns the signing artifact, establish which exact revision crosses that boundary before enabling automatic correction.

An entirely upright workload may justify only validation and publication, with no transformation. A workflow requiring human interpretation of ambiguous scans may put review ahead of OCR. Neither case benefits from manufacturing page tasks just to fill workers.

For marketplace batches, the decision rule is completed contracts with traceable revisions: correct orientation before recognition, bound concurrency at admission, and make retries converge before signing begins. Raise worker counts only after the publication and recovery paths can keep up.

## References

The PDF standard below supports the discussion of page dictionaries, inherited page attributes, and page rotation semantics. Scheduling limits, example inputs, and recovery procedures are proposed engineering choices rather than benchmark results.

## Sources

- ISO 32000-2, Portable Document Format: https://www.iso.org/standard/75839.html
