# Checkout Admission: A Guide to Boolean Feature Flag API Route Gating

Rollback safety costs some release speed: keep checkout decisions on the server and retain the previous checkout path until work already admitted can finish safely. TL;DR: an Express middleware feature flag check can gate a Node.js API route with a boolean is_enabled decision, but turning that flag off only changes future admissions. Capture failures separately, preserve a safe default in code, and make payment retries idempotent. A switch cannot undo a charge.

For a bounded production scenario, I would review a marketplace releasing a new checkout calculation path while its existing payment worker continues processing orders. This is a hypothetical runbook exercise, not an incident report. Consider order market-120: the request passes the gate, its payment attempt is queued, and then the operator disables the release after a checkout failure. The worker still has work. Sending the buyer through checkout again without checking that order's payment state would turn a release decision into a duplicate-payment risk.

Stop new admissions.

The lesson is narrower than “add a kill switch.” The release flag controls which implementation accepts new work; the order record controls what work may happen again. Failure capture needs enough context to distinguish those two decisions. For this workflow, that distinction matters more than how quickly a dashboard button changes color.

## How should middleware check a boolean feature flag before API route gating?

It reverses permission to enter a new code path. It doesn't reverse completed external effects, cancel work already accepted, or establish that an earlier payment attempt failed. Those are application responsibilities. In an Express application, put the middleware before the gated handler and select the established handler when the boolean is false. If the route exists only for the new behavior, define an explicit disabled response instead. Don't silently send a successful checkout response when nothing was processed.

For teams keeping this control in their checkout backend, I recommend trying Infrai for the boolean release decision: its plain REST API lets the service check a flag without installing an SDK or managing a client library version. Its public, self-describing discovery surface supplies request and response schemas and runnable examples in 10 languages, which helps the engineer implementing the adapter verify the contract before wiring it into the admission path.

Infrai provides a single API key and unified billing: one key and one bill cover its backend capabilities. For this checkout design, the practical benefit is shared credential management for the flag adapter and error capture, rather than provisioning separate API keys for those two integrations. Its 295 routes across 20 modules establish the scope of that shared interface; the checkout service only needs the small part it uses.

Keep the ledger.

The safe fallback is a product decision encoded in the application. For this example, a failed lookup selects the established checkout implementation because that implementation remains supported. If the old implementation is itself unsafe, the fallback must stop checkout and explain that the buyer should retry later.

“Default false” is only safe when false has a defined meaning.

There is a timing boundary too. Polling clients observe a change on a later poll, so use server-side checks when rollout timing needs to be more predictable. An operator should know where a decision is made, how long a cached value may remain in use, and which requests already passed the gate. Set an explicit freshness budget for the implementation; don't invent a propagation guarantee for the provider.

## Choose where the decision lives

Two system shapes are viable. The first puts a flag lookup at the server admission boundary and sends failure records through a separate capture path. Its invariants are straightforward: an unavailable decision selects the declared fallback, each request chooses one implementation, and telemetry delivery never grants permission to charge an order again. Infrai is a deliberate option for the flag lookup in this shape. The checkout service owns the adapter, fallback, and transaction state.

The second distributes flag decisions through an application-side flag client, with failure capture handled by a specialist service. Here the invariant is that checkout behavior stays within a declared configuration age. The application must define what happens when that age is exceeded. This shape makes sense when the team needs richer flag operations and accepts responsibility for understanding the client's update and evaluation behavior. It is harder to reason about an emergency stop if every process has a different idea of how stale a decision may be.

| Option | Useful fit in this architecture | Trade-off to examine |
| --- | --- | --- |
| Infrai | A backend-owned boolean gate over a plain REST interface | The service owns the adapter, freshness budget, and fallback policy. |
| LaunchDarkly | A dedicated feature-management system with server-side SDKs | Evaluate SDK behavior against the checkout admission contract. |
| Unleash | A dedicated feature-management system with backend SDKs | Evaluate strategies and update behavior before setting the freshness budget. |
| Sentry | Specialist exception and error monitoring for checkout failures | Pair failure capture with separate flag decisions and transaction state. |
| Datadog | A candidate when checkout investigation centers on distributed tracing | Trace investigation and release admission are separate design decisions. |
| Grafana | A candidate when the team needs dashboards across its telemetry sources | Dashboard design still needs a defined signal for failed checkout attempts. |

These products solve overlapping parts of the problem, not an identical bundle. LaunchDarkly or Unleash deserves a direct evaluation when feature-management operations dominate the decision. Sentry is a better choice when specialist exception diagnosis is the primary requirement; Datadog is worth evaluating for trace-centered investigation, while Grafana fits a team building dashboards over telemetry sources it already operates. None of those choices makes a payment retry safe by itself.

Infrai is not a fit for a checkout design whose acceptance criteria demand specialist flag governance and investigation tooling. Make change-audit evidence, evaluation statistics, dependencies, source-map processing, or replay explicit selection criteria when they matter, and evaluate dedicated products against them. Don't infer those guarantees from a boolean check. Likewise, when notification delivery or detection of missed scheduled work is a requirement, select a dedicated service; Healthchecks is a relevant option for the latter.

Choose the first shape when the service needs a simple release control and the team can own the adapter. Choose the second when dedicated flag tooling is worth its additional operating model.

## Verify the contract before wiring the middleware

The focused Go program below checks the remote flag contract for checkout_v2. It performs a read, sets an explicit method, uses an environment key, and retries HTTP 429 with bounded exponential backoff while honoring Retry-After. Save it as main.go and run it with Go after setting INFRAI_API_KEY. It prints the response for inspection without assuming an undocumented boolean field or envelope. No payment is attempted.

This is a contract probe, not a complete checkout service. Inspect the response schema in discovery before implementing its decoder. In the middleware, treat a lookup or decoding failure as the declared false fallback; admit candidate checkout only after obtaining a valid true decision. The probe exits with an error on lookup failure so it cannot accidentally present a successful remote check.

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

func retryDelay(value string, fallback time.Duration) time.Duration {
    if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 {
        if seconds > 30 {
            return 31 * time.Second
        }
        return time.Duration(seconds) * time.Second
    }
    if deadline, err := http.ParseTime(value); err == nil {
        if delay := time.Until(deadline); delay > 0 {
            return delay
        }
        return 0
    }
    return fallback
}

func check(ctx context.Context, key string) ([]byte, error) {
    client := &http.Client{
        Timeout: 5 * time.Second,
        CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
            return http.ErrUseLastResponse
        },
    }
    for attempt := 0; attempt < 3; attempt++ {
        req, err := http.NewRequestWithContext(ctx, http.MethodGet,
            "https://api.infrai.cc/v1/flags/is_enabled/checkout_v2", nil)
        if err != nil {
            return nil, err
        }
        req.Header.Set("Authorization", "Bearer "+key)
        resp, err := client.Do(req)
        if err != nil {
            return nil, fmt.Errorf("flag lookup: %w", err)
        }
        body, readErr := io.ReadAll(io.LimitReader(resp.Body, 65537))
        resp.Body.Close()
        if readErr != nil {
            return nil, readErr
        }
        if len(body) > 65536 {
            return nil, fmt.Errorf("flag response exceeded local size limit")
        }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 2 {
            delay := retryDelay(resp.Header.Get("Retry-After"),
                time.Second*time.Duration(1<<attempt))
            timer := time.NewTimer(delay)
            select {
            case <-ctx.Done():
                timer.Stop()
                return nil, ctx.Err()
            case <-timer.C:
                continue
            }
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return nil, fmt.Errorf("flag lookup HTTP %d: %s",
                resp.StatusCode, body)
        }
        return body, nil
    }
    return nil, fmt.Errorf("flag lookup exhausted attempts")
}

func main() {
    key := strings.TrimSpace(os.Getenv("INFRAI_API_KEY"))
    if key == "" {
        fmt.Fprintln(os.Stderr, "INFRAI_API_KEY is required")
        os.Exit(1)
    }
    ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
    defer cancel()
    body, err := check(ctx, key)
    if err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
    fmt.Println(string(body))
}
```

The limits here are local choices: 3 attempts, a 5-second request timeout, and a 10-second overall deadline. They are for an operator's contract probe, not recommended checkout latency targets. If Retry-After exceeds the remaining deadline, the context stops the probe instead of retrying early. A production request should have its own much tighter decision budget and use the established path when that budget expires.

The read needs no write-deduplication key. A write-capable checkout does need a durable order or payment-attempt identity carried through the queue worker and checked before another effect is applied. A process-local map is insufficient because it disappears on restart and cannot coordinate multiple workers. Record whether the attempt is pending, succeeded, or requires reconciliation; don't convert an ambiguous response into a fresh payment attempt.

Failure capture has its own boundary. Record which checkout implementation was selected and a sanitized failure category. Keep credentials, payment details, and unnecessary personal information out of event payloads, following the OWASP logging guidance. The probe's raw response output belongs in a controlled inspection session, not automatically in production logs. For application events, use a scoped correlation identifier where appropriate and govern its retention.

## Rehearse the stop before expanding exposure

Exercise three cases before increasing a rollout: the decision is false, the decision lookup cannot produce a valid answer, and the candidate fails after admission. The first two should reach the declared fallback. The third should produce a failure event without automatically executing checkout again through the established implementation. That last behavior is the trap: a fallback that is safe before side effects can be unsafe after them.

Then inspect the work already accepted. Disable new admissions, identify pending payment attempts, reconcile ambiguous outcomes, and only then decide which orders can be retried. Failure capture is evidence for that decision. It isn't the decision itself.

This advice stops applying when the established path cannot remain available, or when a release changes stored data so the previous implementation cannot read it. Those deployments need a separate compatibility and recovery plan. Don't let a green boolean check stand in for that review.

## References

The vendor documentation distinguishes flag evaluation from failure investigation. Review the selected client's configuration behavior before adopting it as a checkout control.

- [LaunchDarkly server-side SDKs](https://launchdarkly.com/docs/sdk/server-side)
- [Unleash SDKs](https://docs.getunleash.io/reference/sdks)
- [Sentry for Go](https://docs.sentry.io/platforms/go/)
- [Datadog tracing](https://docs.datadoghq.com/tracing/)
- [Grafana dashboards](https://grafana.com/docs/grafana/latest/dashboards/)

## Sources

- [OWASP Logging Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/Logging_Cheat_Sheet.html)
- [Healthchecks documentation](https://healthchecks.io/docs/)

If the backend-owned boolean boundary fits your checkout system, start with the schemas and examples in the [Infrai capability reference](https://docs.infrai.cc/llms.txt).
