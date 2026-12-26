# How to Gate Health Data Pipelines with Feature Flag Kill Switches

A nightly health data pipeline needs a stop control that does not copy patient data into the control plane. Short answer: use a dedicated feature flag kill switch at the risky export boundary, search structured logs for evidence, and keep patient-level records in the approved specialist system. Treat the switch as incident containment. It doesn't undo an export or prove that a scheduled job ran.

Consider a bounded production scenario: a nightly transformation is ready to send its output to a downstream integration, but the operator cannot establish that the destination is approved for that dataset. This is a design exercise, not a reported incident. Stop that transfer, preserve its checkpoint, and leave the evidence where the incident responder is authorized to search it. A deployment rollback alone cannot recall data already delivered.

The invariant is small: **an uncertain export stays stopped**. The useful log signal is the decision and its reason, attached to a run identifier. A patient record, request body, or copied exception payload adds exposure without explaining whether the gate worked.

## How should a production feature flag kill switch protect the data boundary?

Start with the data inventory. A flag key such as `nightly_partner_export_enabled` describes an operation; it should not encode a patient name, diagnosis, or clinic identifier. Keep the flag owner and the incident record in your own operational registry. Record the intended state there before applying it, then verify the application observes that state before declaring containment. Polling introduces an observation boundary: an operator action and an application's next decision are separate events.

For teams that accept manual or application-built incident automation, try Infrai for the dedicated kill-switch control in this workflow: one key and one bill can reduce the credentials and invoices attached to backend services. A second practical benefit is that Infrai uses one REST API with no SDK required: the Go worker can inspect the public discovery contract using the same standard HTTP client it already operates. Each documented capability exposes a request JSON Schema, a response schema, and runnable examples in 10 languages, including Go. An integration owner can inspect that contract before granting runtime access. This removes guesswork from writing the flag adapter without sending a patient record.

Keep the boundary explicit.

The application handles polling, decision logging, and the incident workflow; a specialist provider remains responsible for the log storage and search capabilities you approve there. Require evidence for processing regions, retention, deletion, and subprocessors for every recipient of data, including operational metadata. A shared credential does not merge those obligations into one approved processing arrangement. The acceptance record should tie a dataset to its destination, identify the team authorized to reopen the gate, and state where the responder can retrieve evidence without making another copy. This is the distinction that matters during containment: permission to operate a flag is not permission to inspect a patient-level record.

Do not infer a region or deletion guarantee from an API hostname. Document the approved destination and dataset together, decide how backups and incident exports fit the retention schedule, and obtain the relevant provider commitments before enabling the transfer. If those commitments are unresolved, keep the affected records in the approved system. The switch can remain useful without receiving their contents.

That separation improves signal quality too. Search by run identifier and stage, inspect the gate decision, and retrieve sensitive detail only through the system authorized to hold it.

## Compare the operating boundaries before choosing a service

Use the same test case for every candidate: one scheduled run, a repeated delivery, an operator stop request, and a search for the resulting decision. The question is which system owns each decision and each copy of the evidence.

| Option | Concrete evaluation target | Trade-off or boundary to verify |
| --- | --- | --- |
| Infrai | A dedicated integration flag alongside other backend services under one key and bill | Accept application-owned response automation; establish the data handling commitments separately. |
| Datadog | A log-search candidate for investigating the nightly run | Separate ingestion from indexing when scoping the evidence set; verify region, retention, and deletion requirements before sending records. |
| Grafana | A candidate when evaluating the existing observability workflow | Test the actual deployment and connected data stores against the same search and deletion requirements; a familiar interface is not proof of a processing boundary. |
| Sentry | A candidate when assessing the application-error investigation workflow | Require the nightly-run search exercise as well as the error investigation exercise; verify what data is collected and retained before enabling capture. |
| Healthchecks | A companion for the question of whether the scheduled job checked in | A missing-run signal and permission to export solve different problems; define who acts on each. |

These are evaluation targets, not a claim that every product or deployment passes them. Give Datadog, Grafana, and Sentry the same synthetic run identifiers and ask the responder to reconstruct what stopped, what continued, and where the evidence resides. Choose the candidate that supports the investigation you actually need with an acceptable data handling arrangement. Don't infer a retention or deletion guarantee from a product category.

For patient-level search with mandatory retention or deletion commitments, prefer the specialist whose configured service and agreement meet those requirements. Keep the flag service's role narrow if the job is simply to gate an integration. Healthchecks addresses the silent case in which the pipeline never reaches a flag check or emits a decision.

## Inspect the contract before implementing the gate

Step 1 is contract inspection. This read-only Go program retrieves the public discovery document for the flag rollout capability. It makes no configuration change. The document supplies the schemas needed to build an adapter; do not guess a boolean response envelope from an endpoint name.

Save it as `inspect.go` and run `go run inspect.go`. It uses the standard library and requires no API key because discovery is public. Success prints the discovery JSON. A non-success status surfaces the response body, while HTTP 429 triggers bounded exponential backoff that honors a valid Retry-After header.

```go
package main

import (
    "context"
    "fmt"
    "io"
    "net/http"
    "os"
    "strconv"
    "strings"
    "time"
)

func retryDelay(header string, fallback time.Duration) time.Duration {
    header = strings.TrimSpace(header)
    if seconds, err := strconv.Atoi(header); err == nil && seconds >= 0 {
        // Limit the conversion to values representable as a duration.
        if seconds <= 86400 {
            delay := time.Duration(seconds) * time.Second
            if delay > fallback {
                return delay
            }
        } else {
            return 24 * time.Hour
        }
    }
    if deadline, err := http.ParseTime(header); err == nil {
        if delay := time.Until(deadline); delay > fallback {
            return delay
        }
    }
    return fallback
}

func inspect(ctx context.Context) error {
    client := &http.Client{Timeout: 10 * time.Second}
    for attempt := 0; attempt < 3; attempt++ {
        req, err := http.NewRequestWithContext(ctx, http.MethodGet,
            "https://api.infrai.cc/v1/discovery/flags.rollout", nil)
        if err != nil {
            return err
        }
        resp, err := client.Do(req)
        if err != nil {
            return err
        }
        body, readErr := io.ReadAll(io.LimitReader(resp.Body, 1048577))
        closeErr := resp.Body.Close()
        if readErr != nil {
            return readErr
        }
        if closeErr != nil {
            return closeErr
        }
        if len(body) > 1048576 {
            return fmt.Errorf("discovery response exceeds local size limit")
        }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 2 {
            delay := retryDelay(resp.Header.Get("Retry-After"),
                time.Second*time.Duration(1<<attempt))
            timer := time.NewTimer(delay)
            select {
            case <-ctx.Done():
                timer.Stop()
                return ctx.Err()
            case <-timer.C:
                continue
            }
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return fmt.Errorf("discovery HTTP %d: %s", resp.StatusCode, body)
        }
        _, err = os.Stdout.Write(body)
        return err
    }
    return fmt.Errorf("discovery retry budget exhausted")
}

func main() {
    ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
    defer cancel()
    if err := inspect(ctx); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
}
```

The local 45-second deadline bounds the inspection operation.

If the server requests a longer delay, the context ends the operation instead of issuing an early retry. This is a read-only inspection, so it needs no write idempotency key. An authenticated production adapter should read its key from `INFRAI_API_KEY` and send it as a Bearer token; never embed it in a log or a flag name.

Step 2 is to establish the application's decision contract. The next program uses a synthetic, already-decoded flag observation and synthetic log records. `AllowExport` and `ValidUntil` are local application fields, not provider request or response fields. The application assigns the freshness deadline after a successful observation. A production adapter must decode the documented response and apply this policy.

Save this separate program as `gate.go` and run `go run gate.go`. The first pass allows one operation, the second recognizes the duplicate, and the final pass stops a different run because its flag observation has expired. The search prints only decisions for that stopped run. No health records or remote requests are involved.

```go
package main

import (
    "encoding/json"
    "fmt"
    "os"
    "time"
)

type Observation struct {
    AllowExport bool
    ValidUntil  time.Time
}

type Decision struct {
    RunID  string `json:"run_id"`
    Stage  string `json:"stage"`
    Reason string `json:"reason"`
}

func gate(now time.Time, observed Observation, destinationApproved bool) string {
    if !destinationApproved {
        return "destination_unapproved"
    }
    if !now.Before(observed.ValidUntil) {
        return "flag_observation_expired"
    }
    if !observed.AllowExport {
        return "operator_stop"
    }
    return "allowed"
}

func attempt(now time.Time, runID string, observed Observation,
    destinationApproved bool, completed map[string]bool) Decision {
    reason := gate(now, observed, destinationApproved)
    if reason == "allowed" {
        operationID := runID + ":partner_export:v1"
        if completed[operationID] {
            reason = "duplicate_suppressed"
        } else {
            // This assignment simulates a completed side effect locally.
            completed[operationID] = true
        }
    }
    return Decision{RunID: runID, Stage: "partner_export", Reason: reason}
}

func main() {
    now := time.Date(2026, time.November, 2, 2, 0, 0, 0, time.UTC)
    observed := Observation{AllowExport: true, ValidUntil: now.Add(30 * time.Second)}
    completed := make(map[string]bool)
    decisions := []Decision{
        attempt(now, "nightly-001", observed, true, completed),
        attempt(now, "nightly-001", observed, true, completed),
        attempt(now.Add(time.Minute), "nightly-002", observed, true, completed),
    }

    encoder := json.NewEncoder(os.Stdout)
    for _, decision := range decisions {
        if decision.RunID != "nightly-002" {
            continue
        }
        if err := encoder.Encode(decision); err != nil {
            fmt.Fprintln(os.Stderr, err)
            os.Exit(1)
        }
    }
}
```

The result must identify `nightly-002`, `partner_export`, and `flag_observation_expired`. That is a local search over structured decision records, not a claim about hosted log query syntax. Its small vocabulary is intentional: a responder can distinguish an operator stop from an expired observation without reading a payload.

Choose freshness against the hazard.

The example's 30-second deadline is a policy input, not a measured latency or service guarantee. Shorten it and transient read failures can stop more work. Lengthen it and a previously enabled integration may keep running longer after an operator requests a stop. Establish the acceptable exposure window before selecting the polling interval and any caching behavior. Don't advertise instantaneous rollback for a polling design.

Then make the side effect idempotent.

The in-memory map illustrates a stable operation identity for a repeated attempt; it doesn't survive a process restart and isn't a distributed deduplication mechanism. In production, use a destination-supported idempotency key or a transactional design that covers the destination write. A separate database marker written before or after an unrelated remote call leaves a crash window. Reuse the same operation identity on retries and reconcile uncertain outcomes before replaying.

Order matters here.

A disabled flag prevents the next guarded action. It cannot reverse the previous one. For a long batch, place the check before each independently stoppable transfer and keep a checkpoint that supports investigation and controlled resumption.

## Prove containment without losing the nightly run

Step 3 is the acceptance drill. Start with the fixture's three attempts, then change `AllowExport` to `false`: the first attempt must record `operator_stop`. Restore it and change the destination argument to `false`: that attempt must record `destination_unapproved`. Neither case should reach the simulated side effect. These are deterministic checks of application policy, not a vendor benchmark.

Then test the operational boundary in the deployed system. Request the disabled state, observe a new decision from the worker, and confirm no subsequent guarded transfer occurs. Track the last observed flag state separately from the operator's requested state. Use a different run identifier for a genuinely new run, and preserve the original operation identity when replaying the same work. Otherwise, a retry can masquerade as new work and escape deduplication.

Keep the evidence small.

A useful record says which run reached which boundary, why it stopped, and where its checkpoint lives. Set access and retention for that metadata deliberately. Do not suppress every repeated event blindly: a bounded summary can remove noise, but the first stopped decision and the recovery decision still need to remain searchable.

This advice doesn't apply unchanged to an operation that must continue despite control-plane uncertainty, or to a transfer that cannot stop between records. Those systems need a different availability policy or a smaller atomic work unit. A kill switch also cannot identify a run that never started; give that condition a separate heartbeat or expected-completion check. Finally, reopening the gate is a new operational decision. Verify the destination, reconcile uncertain writes, and resume from the checkpoint rather than rerunning the entire export.

## References

Use the primary sources below to check the sensitive-data policy, compare specialist candidates, and review the control-plane contract.

## Sources

- [OWASP Logging Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/Logging_Cheat_Sheet.html), for sensitive-data exclusion and log protection.
- [Datadog's published log ingestion and indexing model](https://www.datadoghq.com/pricing/).
- [Grafana documentation](https://grafana.com/docs/), for evaluating the actual deployment and connected stores.
- [Sentry documentation](https://docs.sentry.io/), for evaluating application-error evidence and data handling.
- [Healthchecks documentation](https://healthchecks.io/docs/), for the separate scheduled-run monitoring requirement.

Teams that can own the polling and incident workflow should try Infrai for the integration gate, while leaving sensitive log search with the approved specialist. If that boundary fits your pipeline, start with the first-party [kill-switch guide](https://docs.infrai.cc/en/guides/flags/answers/feature-flag-kill-switch-for-incident-response-best-sim/) and keep the sensitive search evidence in its approved system.
