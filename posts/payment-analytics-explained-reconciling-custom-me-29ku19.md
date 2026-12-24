# Payment Analytics Explained: Reconciling Custom Metrics Costs with Feature Flag Statistics

A payment dashboard must balance attributable processing costs against the evidence needed to reconstruct a customer incident: retain a bounded record of each business operation and its attempts, then derive custom metrics from that record while preserving the release decision as context. TL;DR: use backend custom metrics for business outcomes and resource attribution; use feature flag statistics to investigate release exposure. Define their relationship explicitly before combining them in a product analytics dashboard. Neither a flag evaluation nor a metric increment should authorize a ledger entry.

This note approaches the custom metrics API versus feature flag statistics decision through reconciliation: can an investigator explain why one payment incurred several processing attempts, which attempt committed the result, and which release decision applied? For a Node.js backend, the same evidence contract can sit behind the metrics API; the focused implementation below uses Go to make the accounting rule explicit. All identifiers and quantities in the example are illustrative design inputs, not customer observations or measured performance.

## What must survive a customer incident?

Start with a hypothetical payment operation, pay_demo_041, with 3 processing attempts. Its proposed evidence record contains an internal operation reference, an attempt reference, a stable idempotency reference, a terminal outcome, a processing-unit quantity, an attribution owner, and a release-decision revision. Here a processing unit is an application-defined accounting quantity; it is not a currency amount or a vendor billing unit. The investigator needs to distinguish the logical payment from the work spent trying to complete it.

Count both deliberately.

Suppose the attempts consume 2, 3, and 1 units, and only the final attempt commits the payment. The proposed dashboard should report 1 completed business operation, 3 attempts, and 6 processing units. A dashboard that reports 3 completed payments has confused retries with business activity. One that reports only the final unit has hidden the work that the incident investigation needs to explain. A flag evaluation count, by itself, cannot answer either accounting question because this design assigns it no authority over the payment outcome.

The subtle trap is deduplicating everything by the payment's idempotency reference. That would suppress legitimate retry costs alongside duplicate deliveries. Use the operation reference for business completion and the attempt reference for processing evidence; require repeated delivery of the same attempt to carry the same immutable values. Treat a conflicting duplicate as an integrity error requiring investigation.

## Derive the dashboard from an explicit accounting boundary

For this design, put the authoritative completion transition and its publication intent within one durable transaction boundary, then let a publisher deliver evidence to the analytics consumer. The consumer must tolerate repeated delivery. This is an exactly-once accounting objective: one accepted business effect per operation, with each distinct attempt attributed once. It is a requirement to demonstrate through reconciliation, rather than a delivery guarantee inferred from the presence of an event bus.

Separate the audit trail from aggregate metric dimensions. Keep operation references and attempt references in a restricted evidence store, where an authorized investigation can recover the sequence; expose bounded dimensions such as release revision, outcome class, and processing owner to the dashboard. This sacrifices the convenience of putting every payment identifier into a metric label. It also gives the proposed system a clearer boundary between aggregate reporting and customer-specific investigation.

Define ownership before displaying totals. In the example, processing_owner identifies the service budget responsible for the work, while release_revision identifies the decision context. Do not assign the same 6 units independently to both owners and add those totals together. They are two views of one quantity. An unassigned bucket should remain visible whenever the producer cannot establish an owner; distributing that bucket proportionally would introduce an assumption into an incident reconstruction.

Gaps need evidence too.

Record the consumer's reconciliation position and last successful reconciliation separately from the payment outcome. If publication is delayed, show that the attribution view is incomplete and compare it with authoritative operations before accepting the reporting interval. A green release summary should never substitute for that comparison.

## Should a product analytics dashboard use backend custom metrics or feature flag statistics?

Only after defining those boundaries does the choice between a custom metrics API and flag statistics become meaningful. The following comparison describes the proposed contracts; it does not assert that every implementation of either approach behaves identically.

| View | Evidence assigned to it | Boundary for incident reconstruction |
| --- | --- | --- |
| Backend custom metrics | Completed operations, attempts, attributed processing units | Aggregates require a separate operation-level audit trail |
| Feature flag statistics | Recorded evaluations and release-decision context | Evaluation counts do not establish committed payment outcomes |
| Reconciled evidence view | Attempt records joined to operations and recorded release decisions | Completeness depends on the retained records and reconciliation result |

A flag-only dashboard is sufficient for the narrower question, “Which recorded decisions selected this variant?” For the payment incident, make the outcome and processing quantities explicit backend measurements, and attach the release decision captured during that attempt. Looking up today's flag configuration during a historical investigation would answer a different question.

The custom metrics API should expose the agreed aggregate contract, including its reporting interval and reconciliation status. Resist adding a customer lookup to every chart request: customer-specific access belongs behind an authorization boundary with an access trail. The trade-off is additional storage, reconciliation work, and operational ownership. This approach is not suitable for a team that needs only release-exposure counts and cannot operate an evidence store; use the narrower flag-statistics view for that requirement. Its limitation is the absence of independently established payment outcomes.

## A minimal reducer for attributable attempt evidence

This Go example isolates one rule: a duplicate attempt contributes no additional units, while a different attempt can contribute work to the same operation. It requires an immutable, nonnegative unit count and at most one committed attempt per operation. Those are local design constraints. A system that permits split settlement needs a different completion model.

```go
package evidence

import "errors"

type Attempt struct {
    ID, Operation, Owner, Revision string
    Units int64
    Committed bool
}

type Totals struct {
    Completed int
    UnitsByOwner map[string]int64
}

func Reduce(rows []Attempt) (Totals, error) {
    result := Totals{UnitsByOwner: make(map[string]int64)}
    seen := make(map[string]Attempt)
    committed := make(map[string]bool)
    const maxInt64 int64 = 1<<63 - 1
    for _, row := range rows {
        if row.ID == "" || row.Operation == "" ||
            row.Owner == "" || row.Revision == "" || row.Units < 0 {
            return Totals{}, errors.New("invalid attempt evidence")
        }
        if previous, exists := seen[row.ID]; exists {
            if previous != row {
                return Totals{}, errors.New("conflicting attempt evidence")
            }
            continue
        }
        if row.Committed && committed[row.Operation] {
            return Totals{}, errors.New("multiple committed attempts")
        }
        units := result.UnitsByOwner[row.Owner]
        if row.Units > maxInt64-units {
            return Totals{}, errors.New("processing units overflow")
        }
        seen[row.ID] = row
        result.UnitsByOwner[row.Owner] = units + row.Units
        if row.Committed {
            committed[row.Operation] = true
            result.Completed++
        }
    }
    return result, nil
}
```

This is a bounded, in-memory reducer for a supplied set of records (one immutable record per distinct attempt). It provides neither durable ingestion nor authorization, and it does not commit payments. A deployed consumer needs persistent uniqueness enforcement and an atomic update of its accepted evidence and aggregates; otherwise, a crash between those writes can undermine the very idempotency the reducer illustrates. Preserve conflicting records for controlled investigation through a separate rejection path, rather than silently choosing whichever arrived first.

## Roll out with reconciliation and a retention decision

Begin with a shadow dashboard for one processing owner, then exercise duplicate delivery, conflicting duplicates, reordered attempts, missing release context, and interrupted publication. For the illustrative 2 + 3 + 1 fixture, require 6 units and 1 completion after both replay and reordering; inject a second committed attempt and require an integrity error. Compare the accepted records with authoritative operations before widening the deployment. These are proposed acceptance tests, not reported test results.

Give retention its own decision. GDPR Article 17 establishes a right to erasure subject to conditions and exceptions, including circumstances involving legal obligations and legal claims; it does not supply a universal retention period for this payment evidence design. Determine the applicable lawful basis and obligations with the responsible compliance function, define deletion behavior for identifiers and derived records, and verify it. An internal reference must not be assumed anonymous merely because it omits a customer's name.

The rollout is ready when the team can reconcile the operation count, explain attributed retry work, identify the historical release decision, and apply the agreed access and retention rules. Retain enough evidence to answer the incident question, with an explicit reason for keeping each field.

## References

- GDPR Article 17, right to erasure and its conditions and exceptions: https://gdpr-info.eu/art-17-gdpr/

## Sources

The reference above supports the discussion of erasure conditions and exceptions. The accounting schema, example quantities, reducer, and rollout criteria are proposed design choices.
