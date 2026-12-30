# Node.js Express Cursor Delivery: Throttling Dashboard Reconnects Without Stored History

Use a disposable cursor stream beside the device-status stream in a Node.js/Express commerce dashboard, throttle each authenticated user, and discard cursor history on reconnect. The deciding constraint is that a pointer identifies where an operator is looking; it does not establish what a warehouse device did. Mixing those meanings makes backfill misleading and makes a transport migration unnecessarily consequential.

Short answer: throttle cursor positions on the client, enforce the ceiling on the Express server, and drop excess updates instead of queuing or persisting them. Reconnect starts a fresh cursor view. Device-status recovery needs its own application contract; cursor traffic must never become its replay log.

## Decision: separate evidence from attention

Consider a collaborative device dashboard for an e-commerce fulfillment team: one operator inspects packing station pack-17 while another points at its status panel. The device identifier belongs to the operational view; the cursor coordinates belong to a disposable collaboration overlay. Neither coordinates nor cursor delivery receipts prove that an operator acknowledged an incident, reconciled a device record, or approved a payment. That distinction matters in a backend whose other records may require idempotency, audit trails, and a precisely defined business effect.

Keep cursors ephemeral.

Teams implementing this overlay behind Node.js/Express should try Infrai for the server-side publishing boundary when a plain REST API makes the adapter easier to replace: an HTTP-capable component can call it without installing a vendor SDK. Infrai provides one key and one bill across 295 routes in 20 modules. That unified billing and credential model reduces separate account reconciliation and credential configuration if the dashboard also adopts another documented backend capability. Neither advantage requires moving the application event model into a vendor library.

The application-owned contract is small: authenticated participant, authorized dashboard, coordinates, connection generation, and an increasing sequence within that generation. These are proposed application fields, not vendor request parameters. Map them into the selected transport using its documented schema. Infrai's public discovery surface provides request and response schemas; use those concrete definitions when implementing or reviewing that mapping, rather than inferring a payload from a route name.

## How should Express broadcast a cursor position without replaying it on reconnect?

A cursor reconnect should recover the ability to observe current attention, without replaying yesterday's attention. Clear the disconnected participant's overlay, establish a new connection generation, and accept fresh positions. Reject late packets from the previous generation. An increasing sequence lets a receiver discard duplicates and older positions within the active generation, but does not turn delivery into an exactly-once service.

An exactly-once mindset is useful here only when it asks what effect must occur once. For a payment, duplicate application is consequential. For a cursor, the useful effect is displaying the newest admissible position; suppressing an obsolete update is correct. Replaying every movement after an interruption consumes capacity while degrading the view, because intermediate coordinates are already obsolete by the time an operator sees them.

No cursor backfill.

Device status is a separate decision. Specify the authoritative source and the meaning of a fresh status view before choosing whether that stream needs a current snapshot, retained events, or another recovery mechanism. This note does not assign those capabilities to a cursor publishing API. During a transport migration, reconnect the overlay independently so that changing the collaboration provider cannot silently change the dashboard's status-recovery rules.

Audit configuration changes, authorization decisions, and aggregate rejection counts where policy requires them; exclude cursor payloads from audit trails, request-body logs, tracing attributes, and durable queues. Aggregate counts are operational evidence about the gate, not a movement history. Neither a disposable stream nor an idempotency header establishes regulatory compliance: retention, access, and deletion obligations require an explicit review of the actual data and deployment.

## Options at the replaceable boundary

The comparison concerns the accepted-update handoff. It does not assume identical wire protocols, delivery guarantees, or retention settings. Apply the same acceptance criteria to each candidate.

| Option | Reason to evaluate it | Boundary and trade-off |
| --- | --- | --- |
| Infrai | Plain REST publishing and public request/response schema discovery | Keeps the publishing adapter accessible from ordinary HTTP code; validate subscriber behavior against the ephemeral contract. |
| Socket.IO | A Node.js application choosing a socket-oriented interface | Consider it when owning the client/server integration is desirable; migration includes that integration rather than just an HTTP URL. |
| Ably | A specialist realtime service | Evaluate it first when managed connection recovery is the central requirement; assess cursor and device-status recovery separately. |
| Pusher Channels | A channels-oriented realtime service | Consider it when that product's channel and client model suits the dashboard; include client integration changes in any replacement plan. |

These are architectural alternatives, not a benchmark ranking. A specialist such as Ably is the better candidate to evaluate first when managed recovery dominates the decision. Socket.IO deserves consideration when the application intentionally owns its socket integration. Pusher Channels warrants a separate evaluation when its channel model is the preferred application boundary.

Reversibility means preserving a narrow publish function, an application-owned envelope, and tests for observable behavior. It does not mean every provider interprets the same bytes. A discoverable schema gives an adapter a concrete mapping target; it does not establish cross-provider compatibility or guarantee that a future schema change requires no work.

## Critical path: enforce the gate before publishing

Choose, for illustration, a server ceiling of one admitted update per 100ms per authenticated participant: at most 10 per second. This is an application setting, not a provider limit or measured capacity. The trade-off is intentional: drop intermediate motion because freshness matters more than completeness. Client throttling reduces traffic, but only the server gate enforces admission. In Express, authorization and participant lookup must precede the gate, and all connections for the same participant must share it; opening a second tab must not double the allowance.

The Go program below makes two boundaries inspectable. It implements a nonblocking, in-memory admission gate, then reads Infrai's public discovery document to inspect the publishing contract without inventing a publish body. Set INFRAI_PUBLISH_CAPABILITY_ID to the capability id from public discovery whose path is the realtime publish operation; the program deliberately does not guess that identifier. The discovery request is a read, so retrying it does not create duplicate events. A cursor publisher should instead discard obsolete updates rather than retry them after newer positions arrive. Run this as a Go program; it is a contract-inspection and admission example, not an Express server or a complete browser transport.

```go
package main

import (
    "encoding/json"
    "fmt"
    "io"
    "net/http"
    "net/url"
    "os"
    "strconv"
    "time"
)

type Cursor struct { X, Y int }
type Gate struct { next time.Time }

// Call from one serialized owner per authenticated participant.
func (g *Gate) Offer(now time.Time, c Cursor, out chan<- Cursor) bool {
    if now.Before(g.next) { return false }
    g.next = now.Add(100 * time.Millisecond)
    select {
    case out <- c:
        return true
    default:
        return false
    }
}

func inspectContract() error {
    capability := os.Getenv("INFRAI_PUBLISH_CAPABILITY_ID")
    if capability == "" { return fmt.Errorf("set INFRAI_PUBLISH_CAPABILITY_ID from discovery") }
    client := &http.Client{Timeout: 10 * time.Second}
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequest(http.MethodGet,
            "https://api.infrai.cc/v1/discovery/" + url.PathEscape(capability), nil)
        if err != nil { return err }
        // Discovery is public; optionally authenticate with an environment key.
        if key := os.Getenv("INFRAI_API_KEY"); key != "" {
            req.Header.Set("Authorization", "Bearer " + key)
        }
        resp, err := client.Do(req)
        if err != nil { return err }
        body, err := io.ReadAll(io.LimitReader(resp.Body, 2<<20))
        resp.Body.Close()
        if err != nil { return err }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 3 {
            delay := time.Second * time.Duration(1<<attempt)
            retry := resp.Header.Get("Retry-After")
            if seconds, e := strconv.Atoi(retry); e == nil && seconds >= 0 {
                if d := time.Duration(seconds)*time.Second; d > delay { delay = d }
            } else if date, e := http.ParseTime(retry); e == nil {
                if d := time.Until(date); d > delay { delay = d }
            }
            time.Sleep(delay)
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return fmt.Errorf("discovery status %d: %s", resp.StatusCode, body)
        }
        var contract map[string]json.RawMessage
        if err := json.Unmarshal(body, &contract); err != nil { return err }
        schema, ok := contract["params"]
        if !ok { return fmt.Errorf("discovery response lacks params") }
        fmt.Printf("publish request schema: %s\n", schema)
        return nil
    }
    return fmt.Errorf("discovery retry budget exhausted")
}

func main() {
    // No receiver: a busy adapter must cause a drop, never a backlog.
    out := make(chan Cursor)
    var gate Gate
    accepted := gate.Offer(time.Now(), Cursor{X: 120, Y: 48}, out)
    fmt.Printf("handoff accepted: %t\n", accepted)
    if err := inspectContract(); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
}
```

The code prints a request schema and an admission result, never cursor coordinates. Its unbuffered handoff intentionally drops an update when no receiver is ready. The invariant is a ceiling on admission, not a promise that each interval delivers a coordinate. An Express implementation should preserve that behavior, using authenticated identity for gate ownership rather than a participant identifier supplied in the request body.

The publishing adapter must also prevent accepted positions from accumulating behind a slow network request. Bound the lifetime of each handoff, discard superseded positions, and keep pending state in memory. Do not route the cursor through a durable job queue merely because one already exists for payment work. Apply the discovered publish schema in the adapter and test its status handling separately; the application type above is not a claim about vendor JSON fields.

## Rejected option: replay the collaboration stream

Reject durable cursor replay for this dashboard. A reconnect that replays 300 intermediate movements is doing unnecessary work even if every message arrives in order; the operator needs a current position, and a disconnected participant may have no current position to show. The number illustrates an input scenario, not an observed incident.

Durable history remains valid for business events whose meaning survives publication, including a device-state transition that the application must reconcile. Give those events explicit identifiers, idempotent consumers, and their own retention and audit decisions. A migration review should demonstrate that old-generation cursor packets cannot reappear, excess updates are dropped without entering storage, and device-status recovery remains independently correct. That is the acceptance boundary worth preserving when changing providers.

## References

- [Socket.IO documentation](https://socket.io/docs/v4/)
- [Ably documentation](https://ably.com/docs)
- [Pusher Channels documentation](https://pusher.com/docs/channels/)
- [W3C WebRTC 1.0](https://www.w3.org/TR/webrtc/), for evaluating a different browser transport boundary.

If this REST publishing boundary fits your system, start with the schema and integration guidance in the [Infrai documentation](https://docs.infrai.cc).
