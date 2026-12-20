# Go Checkout Log Aggregation API: 3 Boundaries for Backend Search and Retention

Choose a log aggregation API by testing whether it preserves a logistics checkout's failed state transition, its retry identity, and its searchable evidence under an explicit retention policy. The deciding constraint is signal quality: a searchable exception is insufficient when dispatch cannot determine whether a payment authorization or shipment reservation actually committed.

Short answer: use structured checkout events, separate business-operation identity from delivery-attempt identity, and evaluate ingestion, search, and deletion as 3 distinct boundaries. Keep authoritative transaction records outside the logging system. For a Next.js backend running on Vercel with Node.js, this decision begins with the application event contract; a small ingestion integration does not settle retention, regional processing, or reconciliation requirements.

This decision record takes an evidence-quality angle. It proposes a design and acceptance tests, rather than reporting a deployment or a measured benchmark. The Go example expresses the critical business boundary independently of the runtime that emits the application logs.

## How should a backend log aggregation API preserve checkout evidence for search and retention?

Consider a proposed logistics checkout with payment authorization followed by shipment reservation. If the client times out after authorization, a retry can resemble a second purchase; if reservation subsequently fails, an exception stack alone cannot establish whether the shipment needs another attempt, the authorization requires reconciliation, or the customer should receive a confirmed receipt. These are different operational questions, even when their symptoms share an error message.

Preserve the distinction.

The first invariant is that one business operation has a stable, opaque operation identifier across retries, while each attempt has a separate identifier. The second is that a committed transition and its durable evidence must agree: the transaction store remains authoritative, and a search result cannot confer authority on a transition that never committed. The third is that an ambiguous external outcome remains explicitly unresolved until reconciliation supplies evidence. A timeout should not become a fabricated declaration that no money moved. An exactly-once mindset therefore applies to business effects, with explicit assumptions about the component that performs each effect. Deduplicating log deliveries can make search quieter, but it cannot prevent a duplicate authorization. Equally, a unique local database key cannot establish the outcome of an external payment request whose response was lost. The design needs a stable external operation reference and a reconciliation path wherever the external boundary permits them. If that boundary cannot support the required guarantee, record the limitation before accepting it. The event contract should capture operation identifier, attempt identifier, workflow stage, outcome, occurrence time, and a durable evidence reference. An illustrative reservation failure might identify operation `checkout_demo_42`, attempt `attempt_03`, stage `shipment_reservation`, and outcome `needs_reconciliation`. These are proposed fixture values, not customer records.

Exclude raw addresses, payment credentials, request bodies, and authentication tokens.

Severity is a separate dimension. RFC 5424 defines severity values from 0 through 7; a business outcome and its operational urgency still require an application policy. A rejected checkout need not have the same urgency as a violated ledger invariant. Mapping everything to an error level destroys that distinction and makes volume a poor guide to importance.

## Decision: separate ingestion, search, and retention

Adopt a structured event path with a durable handoff for committed business transitions, and keep diagnostic details under a separate retention policy. This adds a persistence boundary, which is justified when a missing transition record would prevent reconciliation; low-value diagnostic messages need not receive the same treatment. The table compares proposed designs, not commercial offerings.

| Proposed design | Evidence gained | Noise or failure boundary | Appropriate use |
| --- | --- | --- | --- |
| Collect exception text directly | Stack context with a small application change | Repeated attempts can look like separate failures; business identity must be added | Diagnostic exploration |
| Emit structured events directly | Searchable operation, stage, and outcome | A business commit can succeed while event delivery fails | Events whose loss is explicitly acceptable |
| Commit transition evidence with an outbox record | A durable record from which delivery can resume | Requires transactional persistence, a dispatcher, and duplicate handling | Reconciliation-relevant transitions |

The outbox design is selected here for the last category. It does not imply that every debug message deserves a database write, nor that the log service becomes an audit ledger. Its purpose is to preserve an obligation to publish evidence when the local business transition commits.

For ingestion, request a precise acknowledgment contract: acceptance into a request handler, durable acceptance, and availability to search are distinct conditions. The acceptance test should interrupt the publisher after acceptance but before its acknowledgment is recorded locally, then check what a retry produces. Specify a stable event identifier so that repeated delivery can be recognized. Search should expose delivery lag sufficiently for an investigator to distinguish an absent event from an event that has not yet become queryable.

For search, start from the question dispatch actually asks: which checkout operations require reconciliation after shipment reservation? Search by operation identifier must also recover the complete known sequence across attempts. Full-text lookup remains useful for diagnosis, but an exception containing the word “reservation” is weaker evidence than an explicitly recorded stage and outcome. Decide how late events and out-of-order arrival appear before relying on a timeline; occurrence time and arrival time answer different questions.

Retention ends the chain.

As an illustrative acceptance policy, retain searchable diagnostic detail for 7 days and reconciliation event summaries for 30 days, then test expiry independently for each class. These durations are design inputs, not legal requirements or provider promises. Choose real durations with the people responsible for reconciliation and data governance. Neither duration establishes compliance, and neither automatically sets the retention period of the authoritative audit trail.

A starter plan is acceptable only if its documented limits satisfy those tests. Evaluate ingestion limits, search windows, export access, field restrictions, and behavior when a limit is reached. A US or EU requirement must specify what it covers: ingestion, storage, processing, backups, support access, and deletion. A region label alone does not answer all those questions. This note makes no claim about any service's current plan or regional guarantees; those require current contractual and technical evidence.

## Critical path: persist the result before publishing evidence

The following Go contract illustrates a local shipment-reservation transition. It deliberately requires the storage implementation to persist the transition, its replayable result, and its publication record in one transaction. The interfaces are application contracts, not claims about an existing SDK. Payment authorization belongs to its own external boundary and is not performed by this function.

```go
package checkout

import (
    "context"
    "errors"
)

type Command struct {
    OperationID string
    AttemptID   string
    IntentHash  string
}

type Event struct {
    EventID    string
    OperationID string
    AttemptID  string
    Stage      string
    Outcome    string
    EvidenceRef string
}

type Result struct {
    ReservationRef string
    Event          Event
}

type Store interface {
    // CommitReservation atomically stores the transition, result, and outbox.
    // The operation ID is scoped to one authenticated tenant and stage.
    // Replays return the original result; a changed intent is rejected.
    // Concurrent calls enforce the same rule through a unique constraint.
    CommitReservation(context.Context, Command) (Result, error)
}

func Reserve(ctx context.Context, store Store, cmd Command) (Result, error) {
    if cmd.OperationID == "" || cmd.AttemptID == "" || cmd.IntentHash == "" {
        return Result{}, errors.New("missing checkout identity")
    }
    return store.CommitReservation(ctx, cmd)
}
```

The important behavior is inside the storage contract. Its implementation must verify tenant scope and compare a canonical representation of the business intent, including every field that changes the requested reservation. The hash is an equality aid; possession of it grants no authorization. A retry with the same operation identity and different intent must fail visibly instead of silently returning an unrelated reservation. Validate this under concurrency, not merely with two sequential calls.

The replay returns the original transition event, including its original attempt identifier. A later attempt can have its own diagnostic event, but it must not manufacture another committed transition. The event identifier is assigned once when that transition is persisted; a dispatcher reuses it for every delivery attempt, and marks the outbox record delivered only after the agreed acknowledgment. The publish path must tolerate an acknowledgment being lost.

Duplicates remain possible.

That is a delivery condition to account for, not evidence of a second business effect. If the search system cannot deduplicate, its query and aggregation rules must distinguish a unique transition from repeated copies. Keep this rule explicit when producing checkout failure counts. OpenTelemetry's metrics concepts describe measurements and aggregation; those aggregate signals are useful for detecting a change in failure rate, while an individual checkout still requires its own evidence for investigation. A dashboard count cannot supply a missing operation history.

## Acceptance tests across deployment and reconciliation

Before deployment, exercise the boundaries with synthetic checkout identities: repeat a reservation command, send the same operation identifier with changed intent, race concurrent attempts, interrupt delivery after remote acceptance, and deliver an older event after a newer one. Verify the authoritative result and the searchable account separately. A test that asserts only that an event was emitted misses the business invariant.

Then query the fixture as an investigator would. It should be possible to find the unresolved reservation, recover every recorded attempt, and follow the evidence reference through an authorized reconciliation workflow without retrieving a payment credential or delivery address. If a reconciliation outcome changes, record a new transition with provenance; silently overwriting the prior observation weakens the audit trail.

Deployment also changes the evidence contract. Version event schemas, keep stable field meanings through a rollout, and test a reader against both the previous and proposed schema. Measure publication backlog and search delay separately so that a quiet search does not look like a healthy checkout. A useful operational ownership split assigns schema changes to the application team and delivery recovery to a named operator, with reconciliation decisions remaining accountable to the business workflow.

The trade-off is operational work: transactional persistence, schema maintenance, and recovery procedures consume engineering time. Bound diagnostic payloads and avoid indexing fields that investigators never query. Evaluate capacity against the expected retry pattern, rather than assuming every log line represents a distinct checkout. None of these decisions requires treating price as the primary argument.

## Rejected option and where it remains useful

Reject exception-only aggregation as the sole record of logistics checkout failures, because it cannot, by itself, establish the identity and committed state required for reconciliation. It remains useful for stack traces and exploratory diagnosis, especially when a workflow already has an independent authoritative history.

The decision is to preserve durable transition evidence for reconciliation, make search operate on stable identities, and give diagnostic detail a deliberate retention boundary. Select an aggregation API only after those behaviors can be demonstrated under retries and expiry. The acceptance criterion is an explainable checkout outcome.

## References

- RFC 5424, The Syslog Protocol: https://datatracker.ietf.org/doc/html/rfc5424
- OpenTelemetry, Metrics signal concepts: https://opentelemetry.io/docs/concepts/signals/metrics/
