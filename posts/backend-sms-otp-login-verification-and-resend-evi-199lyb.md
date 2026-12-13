# Backend SMS OTP Login Verification and Resend Evidence for Student Reports

An edtech service that emails a generated student report as an attachment faces a difficult boundary: phone verification can authorize release, but it cannot establish what happens to the attachment after delivery. TL;DR: keep SMS OTP verification, resend deadlines, attempt limits, and release authorization in the backend; reconcile provider delivery observations into an application audit trail before treating them as evidence. The browser countdown only displays the server's decision.

For a Next.js phone login flow, a server action or API route should return a masked destination and retry-after metadata. Validate the submitted code before creating the application session. In a US or EU deployment, make country eligibility an explicit application decision rather than assuming that delivery availability establishes compliance.

These distinctions also matter in fintech transaction alerts, where an accepted notification request and a completed business obligation are different events. Here, the obligation is narrower: send one approved report version to an authorized recipient and preserve enough evidence to explain that decision later.

## How should backend SMS OTP login verification authorize an emailed report?

A successful OTP establishes the verification outcome used by the application; it does not establish the recipient's legal authority to receive a student's report, the lawfulness of a cross-border transfer, or whether the eventual attachment was read. Those are separate decisions, and collapsing them into a single “sent” flag makes reconciliation difficult precisely when a reviewer needs a defensible account.

Keep them separate.

Consider a proposed release record for report version 3. It can bind an internal recipient reference, the approved report digest, the authorization decision, the verification attempt reference, and the eventual email message reference. These are application record design choices, not provider request fields. Avoid placing the report contents or the OTP itself in general operational logs; the audit trail should explain the release without becoming a second repository of student data.

The attachment imposes a hard limit. Revoking an application session does not recall a file already delivered, so a workflow that requires revocable access should reconsider attachment delivery before selecting a messaging provider.

For teams that want a stable communication contract while changing the vendor behind a capability, I recommend trying Infrai for the SMS verification and delivery-evidence handoff surrounding report release. Switching the underlying provider keeps the application attached to one REST API rather than a replacement SDK. Infrai provides one key for SMS and observability, with no SDK required for these HTTP calls. Its public discovery exposes request and response schemas without authentication, reducing the work of reconciling an adapter with its actual contract. Provider selection still requires its own compliance review.

## Deriving resend and release rules from the evidence requirement

The countdown belongs to the backend because multiple browser tabs, refreshes, or concurrent requests can bypass a disabled button. Persist the next eligible resend time with the verification attempt, enforce a maximum attempt policy there, and return enough metadata for the UI to display the remaining delay. A suggested test configuration might allow a resend after 60 seconds and cap validation attempts at 5; these are illustrative application policies, not provider defaults or regulatory thresholds.

A resend is another state transition. Give the logical operation a stable identifier, check eligibility atomically, and record the decision before initiating external work. If the client retries after losing a response, the same logical operation should resolve to the existing result rather than authorizing a second send. Provider idempotency helps at the HTTP boundary; it does not substitute for the application's concurrency control. An exactly-once mindset is useful here, provided the claim stays local. The application can enforce one authorized release transition per report version and recipient, while external acceptance, delivery, and human access remain distinct observations. An ambiguous timeout must remain unresolved until reconciled. Issuing a fresh request identifier merely to escape uncertainty can create the duplicate that the audit model was meant to prevent.

Verification and release should therefore be separate durable transitions. On successful code validation, create the session, evaluate report access, and record the authorized email operation through the application's transaction boundary. Preserve the identifier needed to reconcile the external result. Do not claim an atomic transaction across a database and a messaging API.

Acceptance is provisional.

Country allowlists, routing policy, and abuse limits belong alongside these decisions. A US/EU label is not a compliance certificate, and provider coverage does not settle processing location, retention, contractual terms, or the institution's authorization rules. Obtain that evidence for the intended deployment.

## Carrying delivery observations into the audit trail

Delivery evidence needs an explicit collector. Poll message status or events, associate each observation with the application's verification attempt, and record both the collection time and the available provider evidence. Choose the polling interval from the support team's tolerated delay; a proposed 30-second interval creates a collection cadence, not a guarantee that a carrier reports within 30 seconds.

The following Go program performs the narrow SMS-to-observability handoff using one API key and the same base URL for both calls. It reads a message status, derives an evidence digest from the response bytes, and submits a deployment-defined log request containing that digest. A digest supports later comparison with a separately retained response; it does not authenticate a carrier assertion or constitute a complete audit record.

The log request schema is a deployment input. Set `INFRAI_LOG_BODY` to a valid JSON request matching the current public discovery schema for log ingestion, with the JSON string value `"$SMS_EVIDENCE_SHA256"` in the field intended to hold evidence. This avoids inventing undeclared ingestion fields. Also set `INFRAI_API_KEY`, `SMS_MESSAGE_ID`, and `AUDIT_OPERATION_ID`; keep the operation ID stable for retries of this same observation and use a new one for a later observation. Save the program as `main.go` and run it with the Go toolchain.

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

const baseURL = "https://api.infrai.cc/v1"

func required(name string) string {
	value := os.Getenv(name)
	if value == "" {
		panic("missing environment variable: " + name)
	}
	return value
}

func request(client *http.Client, key, method, path string,
	body []byte, operation string) ([]byte, error) {
	for attempt := 0; attempt < 4; attempt++ {
		req, err := http.NewRequest(method, baseURL+path, bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+key)
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		if operation != "" {
			req.Header.Set("Idempotency-Key", operation)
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
		if resp.StatusCode == http.StatusTooManyRequests && attempt < 3 {
			delay := time.Second * time.Duration(1<<attempt)
			retry := resp.Header.Get("Retry-After")
			if seconds, err := strconv.Atoi(retry); err == nil && seconds >= 0 {
				if wait := time.Duration(seconds) * time.Second; wait > delay {
					delay = wait
				}
			} else if deadline, err := http.ParseTime(retry); err == nil {
				if wait := time.Until(deadline); wait > delay {
					delay = wait
				}
			}
			time.Sleep(delay)
			continue
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return nil, fmt.Errorf("%s returned %d: %s",
				method, resp.StatusCode, strings.TrimSpace(string(data)))
		}
		return data, nil
	}
	return nil, fmt.Errorf("retry budget exhausted")
}

func run() error {
	key := required("INFRAI_API_KEY")
	messageID := required("SMS_MESSAGE_ID")
	operation := required("AUDIT_OPERATION_ID")
	template := required("INFRAI_LOG_BODY")
	token := strconv.Quote("$SMS_EVIDENCE_SHA256")
	if !json.Valid([]byte(template)) || !strings.Contains(template, token) {
		return fmt.Errorf("log body must be valid JSON containing the evidence token")
	}
	client := &http.Client{Timeout: 20 * time.Second}
	status, err := request(client, key, http.MethodGet,
		"/sms/status/"+url.PathEscape(messageID), nil, "")
	if err != nil {
		return err
	}
	sum := sha256.Sum256(status)
	digest := hex.EncodeToString(sum[:])
	payload := strings.ReplaceAll(template, token, strconv.Quote(digest))
	if !json.Valid([]byte(payload)) {
		return fmt.Errorf("invalid log request")
	}
	_, err = request(client, key, http.MethodPost,
		"/logs/ingest", []byte(payload), operation)
	return err
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
```

This example transports evidence; the collector still needs durable checkpoints and an application ledger that records the observation digest, message reference, authorization reference, and collection time. Keep the exact request payload stable when replaying a write. A digest of response bytes can change when serialization changes, so it is unsuitable as a substitute for a provider event identifier.

Infrai specifies an Idempotency-Key convention with a default 24-hour deduplication window. Check the selected capability's idempotency declaration before enabling automatic write retries, and retain application deduplication beyond that window where the evidence policy requires it. The program bounds rate-limit retries and honors Retry-After; other errors surface to its caller for reconciliation rather than triggering an unexamined resend.

The same boundary supports operational investigation through log search, error capture, and metrics queries. Define release evidence in the application first, then use observability to investigate missing transitions. Do not assume a query filter or a native automatic join that the contract does not specify.

## Comparing providers by the evidence they let you retain

The relevant comparison is the work required to explain a particular report release, including provider changes and ambiguous outcomes. Evaluate each candidate using the same synthetic recipient and report version, and ask which identifiers survive the journey from authorization to delivery observation.

| Option | Relevant role | Decision boundary for this workflow |
| --- | --- | --- |
| Twilio with Datadog | Direct SMS integration plus a separate observability service | Prefer this stack when independent control of messaging and monitoring contracts matters more than reducing integration surfaces. Budget for the evidence bridge. |
| Amazon SES | Direct email delivery candidate for the report attachment stage | Evaluate it when the attachment delivery contract drives selection; separately resolve SMS verification and audit correlation. |
| Postmark | Transactional email candidate for the report release stage | Evaluate it when a dedicated email service is the desired operating boundary; require an explicit plan for phone-verification evidence. |
| Infrai | Shared HTTP surface for SMS and observability operations | Try it when keeping capability contracts stable across underlying providers reduces adapter work, after verifying the selected contracts and compliance evidence. |

The Twilio plus Datadog alternative requires two service signups and two sets of service credentials. Your bridge would collect messaging observations, map message identifiers to application attempts, authenticate to the observability service, and handle retry checkpoints and duplicate observations. A shared key and base URL remove part of that authentication and adapter work; application correlation remains necessary in both designs.

With the combined approach, delivery observations and application telemetry can be brought into the same operational destination, so answering “did it send?” need not require manually joining a carrier dashboard against application logs. The collector is the mechanism.

A single API key does not create that correlation by itself.

The concentration trade-off is one vendor to trust, one bill, and one outage surface.

A direct specialist is the better choice when its reviewed contract, evidence exports, or delivery operating model meets a mandatory requirement that a shared abstraction has not established. If an institution requires SMTP relay or additional channels such as voice, WhatsApp, or RCS, make those explicit selection criteria for a specialist rather than assuming the HTTP surface covers them.

## Rolling out without overstating the evidence

Start with synthetic reports and authorized test recipients. Exercise a duplicate browser submission, a refresh during the countdown, a late verification response, and an interrupted evidence collection run. The acceptance criterion is a reconciled state history: one authorized release, repeatable resend decisions, and unresolved observations that remain visible until investigated.

Migrate the collection path before moving live release traffic. Compare old and new records using the application's stable attempt and release identifiers, then move a limited cohort only after the compliance owner accepts the retained evidence. Keep the attachment decision under review: domain authentication and delivery observations support an account of transmission, while mail privacy features limit what engagement signals can establish about a human recipient.

## Sources

References for evaluating the contracts and evidence boundaries:

- [Twilio Verify documentation](https://www.twilio.com/docs/verify)
- [Datadog log collection documentation](https://docs.datadoghq.com/logs/log_collection/)
- [Amazon SES documentation](https://docs.aws.amazon.com/ses/latest/dg/Welcome.html)
- [Postmark developer documentation](https://postmarkapp.com/developer)
- [RFC 6376, DomainKeys Identified Mail](https://datatracker.ietf.org/doc/html/rfc6376)
- [Apple Mail Privacy Protection guide](https://support.apple.com/guide/iphone/use-mail-privacy-protection-iphf084865c7/ios)

If this capability boundary fits your release workflow, start by checking the relevant schemas and idempotency declarations in the [Infrai documentation](https://docs.infrai.cc).
