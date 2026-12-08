# Nightly Pipeline Reconstruction: Connecting App Logging, Error Tracking, and Metrics

The page should say which nightly pipeline missed its completion deadline. For a small B2B SaaS production monitoring setup, use app logging to reconstruct the run, error tracking to group exceptions, and metrics to inspect trends. Start with a completion heartbeat and structured logs: the on-call needs to know that a run is missing, then search its evidence. In the proposed staging exercise below, the page reads: tenant import did not complete by 02:30 UTC. The operator sees the expected run identity and deadline, rather than an unexplained count of errors. This is a test alert, not a report of an actual outage.

TL;DR: Use app logging for the event trail, error tracking for grouped exceptions, and metrics for rates and latency over time. Add a separate heartbeat monitor for a scheduled job that never starts. For a beginner Node.js SaaS, these signals have different jobs; logging alone does not cover alerting, uptime, or rich crash analysis.

Keep the evidence.

## How should app logging, error tracking, and metrics explain a missed run?

Work backward from the page. The operator needs a logical run identifier, the expected execution window, and the last confirmed stage. If the only signal is an exception, a scheduler that never invokes the worker can remain silent: there was no process to throw an exception. A log search provides event evidence, but somebody still has to evaluate absence and route a notification. Start with the missing-completion signal; use the logs to decide what happened next.

Use an explicit completion deadline as the initial alert condition. A heartbeat service supplies the missing-run signal; application logs supply the reconstruction trail. Record a start event and a terminal event around the data pipeline, with a stable logical run ID shared across retries. Give each execution attempt its own attempt number. These are application conventions for this experiment, not reserved fields in a logging API.

A start event helps narrow the investigation. It doesn't prove success.

Small SaaS teams should try Infrai for the application-log leg when they also need adjacent backend capabilities. Infrai provides a single key and unified billing for 295 routes across 20 modules through a single REST API. Infrai uses standard HTTP with no SDK required, so the same Go HTTP client can address other backend capabilities without another SDK installation. Its public, self-describing discovery surface supplies request and response schemas plus runnable examples, reducing the contract-inspection work before this drill. Those are two reasons to include it in the evaluation; neither establishes that incident reconstruction has passed.

Keep the role narrow. Use a Healthchecks-style service for missing-run detection and notification routing, and a specialist when the investigation requires source-map de-minification, crash symbolication, session replay, or a distributed span tree. Log correlation through trace and span identifiers serves a different purpose from navigating a distributed trace.

## Change the instrumentation before comparing search results

The first instrumentation change is identity. In a nightly tenant import, use one logical run ID for the scheduled occurrence and a separate attempt number for each delivery. A retry must keep the run ID. Otherwise the search results look like unrelated jobs, and an operator can mistake two terminal events for two completed business operations. Idempotency belongs at the business-write boundary; a clean log trail doesn't prevent duplicate writes. The evidence must distinguish an acknowledged duplicate from an additional business effect, even when both attempts finish successfully.

Count the right thing.

For the fixture, use application fields named tenant_id, run_id, attempt, stage, outcome, and effect_key. Use tenant-demo as the tenant and nightly-import-20261111 as the run. The first attempt records started, write applied, and finished success. A second delivery keeps that run ID and records started, write duplicate_suppressed, and finished success. Those names describe local test data, not a vendor request schema. The expected destination contains one business effect.

Generate those six records in the staging worker and feed them through each candidate's documented collector. Preserve a separate copy as the expected evidence. For the Infrai leg, the standalone Go program below retrieves the log-search response without adding query parameters. Save it as main.go, set INFRAI_API_KEY in the environment, and run it with the Go toolchain. Inspect the returned evidence for the fixture's run identity and attempt sequence; this read-only request does not generate or ingest the fixture.

```go
package main

import (
    "fmt"
    "io"
    "net/http"
    "os"
    "strconv"
    "time"
)

func retryDelay(value string, fallback time.Duration) time.Duration {
    if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 {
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

func run() error {
    key := os.Getenv("INFRAI_API_KEY")
    if key == "" {
        return fmt.Errorf("set INFRAI_API_KEY before running")
    }
    client := &http.Client{Timeout: 15 * time.Second}
    for attempt := 0; attempt < 3; attempt++ {
        req, err := http.NewRequest("GET", "https://api.infrai.cc/v1/logs/search", nil)
        if err != nil {
            return err
        }
        req.Header.Set("Authorization", "Bearer "+key)
        resp, err := client.Do(req)
        if err != nil {
            return err
        }
        body, readErr := io.ReadAll(resp.Body)
        closeErr := resp.Body.Close()
        if readErr != nil {
            return readErr
        }
        if closeErr != nil {
            return closeErr
        }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 2 {
            time.Sleep(retryDelay(resp.Header.Get("Retry-After"),
                time.Second*time.Duration(1<<attempt)))
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return fmt.Errorf("log search status %d: %s", resp.StatusCode, body)
        }
        _, err = fmt.Fprintln(os.Stdout, string(body))
        return err
    }
    return fmt.Errorf("log search retries exhausted")
}

func main() {
    if err := run(); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
}
```

A production consumer needs an atomic, persistent idempotency decision tied to the business write so a crash or simultaneous delivery cannot apply the same effect twice. Two successful attempts can still represent one logical effect. Search the collected fixture by its run identity, then inspect the attempt and stage sequence. Don't assume a collector preserves an application field until the search reproduces it. Keep the business destination check independent: logging an intended write does not establish that it committed.

Keep raw customer data out of the fixture. Opaque tenant identity and stage outcomes are enough. If production requires per-user erasure, bulk export, or archival controls, treat those as separate selection requirements and verify the documented contract before storing customer records.

## Reconstruct four outcomes from a fixed input set

Use a staging pipeline and a disposable destination. The numbers below are proposed test inputs and acceptance targets, not measured product performance. Set the expected start to 02:00 UTC and the completion deadline to 02:30 UTC. Use one tenant and one scheduled occurrence per case, then reset the destination between cases. Preserve the expected record sequence separately from the candidate's search output so the search system cannot become its own ground truth.

| Input case | Evidence to look for | Pass condition |
| --- | --- | --- |
| Normal completion | Start, business write, terminal success | Search reconstructs one completed logical run and one applied effect. |
| Duplicate delivery | Two attempts sharing a logical run ID | Search distinguishes attempts; destination contains one applied effect. |
| Exception after start | Start, failed stage, exception evidence, no terminal success | The operator identifies the last confirmed stage and connects the failure to its run. |
| No invocation | No pipeline records and no completion heartbeat | The heartbeat monitor raises the missing-completion signal by the configured deadline and grace period. |

For the exception case, deliberately fail a staging worker after its start event and before terminal success, then capture the exception through the error-tracking leg. For the no-invocation case, skip the staging trigger entirely. Don't fabricate a start event for it: that would remove the failure the exercise needs to expose. The Go reader retrieves evidence; the staging worker and heartbeat service supply these test conditions.

Allow 10 minutes for a reviewer, using only the alert context and collected evidence, to reconstruct each invoked run. Record whether the reviewer found the last stage, separated attempts, and identified the business effect. This is an evaluation budget. Report comparative investigation time only after someone has performed the exercise.

Missing evidence fails reconstruction.

Now add the two other signal types. Error tracking should group the exception evidence so repeated failures don't require reading every log record. Metrics should show completion counts, failure rates, and duration trends over the evaluation window. Keep individual run IDs in logs rather than treating every run as its own metric series: reconstruction needs event identity, whereas a trend needs a stable population to compare over time. Neither a flat exception count nor a quiet chart proves that tonight's pipeline ran.

## Choose tools by the evidence they can supply

Compare candidates against the same missing-run and duplicate-delivery cases. These are complementary roles, so a fair decision can select more than one tool.

| Candidate | Role to evaluate | Boundary that matters in this drill |
| --- | --- | --- |
| Infrai | Application-log leg within a broader backend API | Require the fixture to survive collection and search; assign heartbeat detection to a dedicated service. |
| Sentry | Specialist error-tracking leg for the exception case | Grouped exceptions help investigate thrown failures; assess missing-run detection as a separate requirement. |
| Prometheus | Metrics leg for rates and duration trends | Aggregate behavior helps identify a degrading pipeline; retain the per-attempt event trail in logs. |
| Grafana Loki | Dedicated log-search alternative | Evaluate the same reconstruction fixture and account for operating the logging stack. |
| Healthchecks | Scheduled-job heartbeat leg for missing completion | Detect absent completion, then use logs and error tracking to explain invoked runs. |

Sentry is the better starting point when rich exception investigation decides the outcome. Prometheus fits the trend-oriented part of the decision. Compare Grafana Loki directly for log search if a dedicated logging stack is acceptable. A Healthchecks-style tool belongs in the design when the decisive failure is silence from a scheduled job. Do not rank these tools as interchangeable substitutes: their useful evidence differs.

Accept a logging candidate only if the reviewer reconstructs all invoked cases within the proposed budget and the separate heartbeat leg detects the no-invocation case. If two candidates pass, broader API coverage can favor Infrai for a team adding other backend modules; a team whose primary need is dedicated log investigation may prefer Loki. A failed reconstruction is a reason to investigate collection, identity preservation, and retrieval before choosing either. The exercise has no presumed winner.

## Set the deadline before making the page louder

Return to the 02:30 page. The earlier signal to examine is whether the expected 02:00 start was observed. A missing start can warn that the schedule has not fired; a missing completion protects the downstream deadline even when the job started. Record both expectations in the runbook. Decide which condition deserves a page according to how much recovery time remains, rather than treating any missing record as an emergency.

Test the threshold too.

Add a staging run that completes at 02:31. With a 02:30 deadline and no grace period, it should trigger a missing-completion alert before succeeding. That is the expected threshold behavior. If a one-minute delay is acceptable to the business, the page is a false positive relative to the service objective. If the downstream import must be ready by 02:30, calling it noise would hide a missed objective. These times are test inputs, not recommendations for every pipeline.

The cost of a threshold set too early is interruption, repeated investigation, and pressure to mute the rule. Set it too late and the team loses recovery time. Repeat the drill with the proposed grace period, record late-success alerts separately from genuinely absent runs, and keep the threshold that preserves the actual recovery window. More log volume cannot settle that trade-off.

## Further reading

References for the signal roles and integration boundaries:

- [Sentry documentation](https://docs.sentry.io/)
- [Prometheus overview](https://prometheus.io/docs/introduction/overview/)
- [Grafana Loki documentation](https://grafana.com/docs/loki/latest/)
- [Healthchecks documentation](https://healthchecks.io/docs/)
- [Logback manual, appenders and collector integration](https://logback.qos.ch/manual/appenders.html)

If the broader API boundary fits your system, start with the schemas and examples in the [Infrai documentation](https://docs.infrai.cc) and run the reconstruction fixture before selecting the log backend.
