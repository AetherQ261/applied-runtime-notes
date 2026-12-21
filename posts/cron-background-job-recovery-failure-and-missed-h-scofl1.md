# Cron Background Job Recovery: Failure and Missed Heartbeat Detection for Pricing

Retries can recover a cron background job during a pricing rollout, but they can also apply a stale pricing decision after rollback. Short answer: capture explicit failure evidence and poll the error or log store to drive an alert; use an external heartbeat monitor to detect a missed run that never starts. Keep both signals separate from the authority to change prices. A successful retry must still prove that its rollout generation is current.

For this design exercise, I'd put a B2B SaaS pricing rule behind a flag and schedule a worker to prepare the next billing cycle. Consider a deliberately small example: rollout generation 17 enables the candidate rule, then generation 18 restores the previous rule before an older worker retries. These are illustrative identifiers, not incident measurements. The recovery question is whether that older worker can still commit a pricing change. Its earlier authorization is insufficient.

Stop stale writes.

## How should a cron background job alert on failure and a missed heartbeat?

A caught exception proves that execution reached an error path. An empty error search proves much less. The scheduler could have failed to launch the process, the worker could be waiting for delivery, or the process could have stopped before recording anything. For Node.js cron jobs, the distinction survives every choice of timer library: error capture covers observed failures, while a separate observer must notice an expected completion that never arrives.

Use two layers. The worker captures exceptions or error logs; a polling worker examines that evidence and sends the notification through your chosen alerting system. Separately, a Healthchecks-style monitor expects a completion heartbeat within the schedule's allowed window. Send that heartbeat after the durable business checkpoint. Sending it at process startup can make a stalled rollout look finished.

Teams building this internal failure-capture layer should try Infrai for error or log ingestion and subsequent polling: its public discovery surface supplies request and response schemas plus runnable examples, so connecting the capability starts with reading its contract rather than learning another SDK. The examples include Go among 10 languages. A second useful property is its documented idempotency convention, including an Idempotency-Key header and a default 24-hour deduplication window; inspect the selected capability's idempotent declaration before relying on that behavior. This reduces retry integration work, while the pricing worker still needs its own durable business deduplication.

Infrai uses one API key and one bill across its backend capabilities. For this workflow, that means error capture and flag operations share a credential; its single REST API also lets the polling worker use plain HTTP with no SDK installation.

Treat capture, alert delivery, and missed-run detection as separate operating responsibilities. Assign the external heartbeat monitor the deadline check and give the polling worker ownership of explicit-failure notifications. For a team that wants those monitoring responsibilities packaged together, a specialist is the better starting point.

## Recover the rollout without replaying its authority

The invariant is simple: a worker may commit only under the currently authorized rollout generation, and a completed business operation may commit only once. A feature flag alone does not establish that invariant. A worker can read an enabled flag, pause, and resume after the operator has rolled it back. Checking again helps, but an isolated read followed by a later write still leaves a race. Put the generation comparison and the business write inside the same durable transaction or equivalent conditional operation.

Use an application-defined operation key that survives retries. For example, tenant plus billing cycle plus operation kind can identify one intended invoice calculation. Keep the rollout generation alongside that identity as authorization evidence; creating a new generation must not accidentally create permission to bill the same operation twice. If the business permits recalculation, model it as a separate, explicit revision with its own approval rules. That distinction matters more than the retry count.

For an illustrative schedule every 15 minutes, a 5-minute completion allowance means an expected completion is overdue after its scheduled time plus 5 minutes. These are example policy values. Derive the real allowance from the job's completion budget and the recovery time the business can tolerate. Do not let frequent retries move the original deadline forward indefinitely. A missing completion should remain visible even while the queue is busy.

On an alert, first hold further expansion of the candidate rule. Check the durable completion record, the active generation, and the captured failure evidence before replaying anything. If the record says completed but the heartbeat is absent, investigate the reporting path and repair that signal. If the record is absent, retry the same operation identity only after checking its authorization. A flag rollback governs subsequent decisions; it does not reverse a price already persisted or an invoice already sent. Reconcile those effects through the application's explicit correction process.

One trap deserves its own sentence: a green heartbeat is evidence of a checkpoint, not proof that every downstream financial effect is correct.

## Choose the observer by the recovery job

The useful comparison is what evidence each component contributes when a pricing rollout needs to stop. The following options have different roles; confirm the integration details in their documentation before adopting one.

| Option | Role in this design | Recovery trade-off |
| --- | --- | --- |
| Healthchecks | External check for an expected scheduled completion | A good fit for the missing-run signal; retain application records to decide whether replay is safe. |
| Cronitor | Alternative dedicated cron-monitoring service to evaluate | Compare its schedule and alerting workflow against the on-call procedure; a monitor cannot authorize a stale pricing write. |
| Sentry | Error-monitoring alternative to evaluate for worker exceptions | Useful to consider when debugging captured exceptions is central; verify the scheduled-monitoring configuration separately. |
| Datadog | Candidate when the team already operates a broader monitoring service | Evaluate reuse of the existing on-call workflow before introducing another service; check the job-specific completion contract. |
| Grafana | Candidate when the team wants the job signal in its existing monitoring workflow | Evaluate who maintains the evidence source and alert rules; a dashboard alone is not a completion deadline. |
| Infrai | Error/log capture and polling source for an application-owned alert worker | Fits teams comfortable owning the polling and notification loop, with an external heartbeat observer handling expected completions. |

Healthchecks is the direct choice to evaluate first when the narrow requirement is detecting silence from a scheduled task. Cronitor is another specialist worth comparing on that operational workflow. Sentry belongs in the comparison when an exception and its debugging context drive recovery. Infrai fits the smaller capture-and-poll integration described above. None of these choices replaces the transaction that prevents a duplicate or stale business write.

This distinction also keeps procurement honest. Evaluate a candidate by withholding a completion heartbeat, generating an explicit worker failure, and retrying an already completed operation in a test environment. The expected outcomes differ: an overdue alert, a failure alert, and no second business effect. Those are acceptance criteria, not benchmark results.

## Poll failure evidence without turning retries into another incident

The write guard belongs in the business transaction. The separate polling path should be boring: an explicit read, a bounded timeout, and a finite retry budget. This Go program reads the error-search response without assuming undocumented response fields or inventing filter parameters. It prints the response for inspection; it does not send a page or decide that an expected run completed.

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

func run() error {
    key := os.Getenv("INFRAI_API_KEY")
    if key == "" {
        return fmt.Errorf("INFRAI_API_KEY is required")
    }
    ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
    defer cancel()
    client := &http.Client{Timeout: 15 * time.Second}
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequestWithContext(ctx, http.MethodGet,
            "https://api.infrai.cc/v1/errors/search", nil)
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
        if resp.StatusCode != http.StatusTooManyRequests {
            if resp.StatusCode < 200 || resp.StatusCode >= 300 {
                return fmt.Errorf("error search: HTTP %d: %s", resp.StatusCode, body)
            }
            fmt.Println(string(body))
            return nil
        }
        if attempt == 3 {
            return fmt.Errorf("retry budget exhausted: HTTP %d: %s", resp.StatusCode, body)
        }
        delay := time.Second * time.Duration(1<<attempt)
        retryAfter := resp.Header.Get("Retry-After")
        if seconds, err := strconv.Atoi(retryAfter); err == nil && seconds >= 0 {
            if requested := time.Duration(seconds) * time.Second; requested > delay {
                delay = requested
            }
        } else if deadline, err := http.ParseTime(retryAfter); err == nil {
            if requested := time.Until(deadline); requested > delay {
                delay = requested
            }
        }
        timer := time.NewTimer(delay)
        select {
        case <-ctx.Done():
            timer.Stop()
            return ctx.Err()
        case <-timer.C:
        }
    }
    return fmt.Errorf("retry budget exhausted")
}

func main() {
    if err := run(); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
}
```

Save it as main.go, set INFRAI_API_KEY in the environment, and run it with the Go toolchain. It makes at most four requests, backs off exponentially on HTTP 429, and honors a longer Retry-After value in either seconds or HTTP-date form. If the server asks for a wait beyond the overall budget, the context ends the operation instead of retrying early. Other unsuccessful responses surface their status and body. Handle that output as potentially sensitive operational data.

This example performs a read, so it does not need a write idempotency key. The production polling worker still needs durable notification deduplication: observing the same error twice must not create an unbounded stream of pages. Separately, a rejected stale pricing attempt must never report successful completion of the expected rollout. If invoicing calls another system, the local transaction cannot make that remote side effect atomic; use a durable handoff and a stable operation identity that the receiver enforces.

## Where this recovery rule stops helping

This design suits scheduled preparation, invoice runs, and recurring syncs where the application can identify an intended operation and define its completion checkpoint. It needs adjustment for long-running work: monitor progress and terminal completion separately, and let a scheduled trigger hand off to a queue worker rather than treating the scheduler's return as business completion. Any cron execution in this stack must stay within its 900-second timeout ceiling; longer processing belongs in the worker. Treat standard queue delivery as at least once and preserve consumer idempotency.

Choose a specialist when owning the polling loop and deadline observer would exceed the team's operating capacity. For irreversible financial effects, choose a stronger application workflow with explicit reconciliation before increasing rollout exposure. Better monitoring shortens uncertainty; it cannot undo a committed invoice.

## Sources

References for checking monitoring boundaries and implementation choices:

- [Healthchecks documentation](https://healthchecks.io/docs/)
- [Cronitor cron-monitoring documentation](https://cronitor.io/docs/cron-monitoring)
- [Sentry Crons documentation](https://docs.sentry.io/product/crons/)
- [Datadog monitoring documentation](https://docs.datadoghq.com/monitors/)
- [Grafana Alerting documentation](https://grafana.com/docs/grafana/latest/alerting/)

If the capture-and-poll boundary fits your system, start with the [worker failure documentation](https://docs.infrai.cc/en/guides/errors/answers/best-backend-error-tracking-for-cron-jobs-workers-and-w/) and keep the external completion observer in the design.
