# Cron Jobs Healthchecks and App Metrics for Reversible Scheduled Logistics Pricing Rollouts

Cron healthchecks make a missing scheduled run actionable; app metrics make the consequences of a completed run visible. For a logistics pricing rule behind a flag, choose a completion deadline check for each expected rollout occurrence, then use application metrics to decide whether the resulting pricing state is safe. TL;DR: page on missing completion, gate promotion on pricing validation, and make rollback revoke the authority of queued work. A healthy application process alone should never authorize a pricing rollout.

## How should healthchecks and app metrics detect missed cron jobs during pricing rollouts?

Consider this production rehearsal, not an incident report: I would schedule a pricing rule for one logistics cohort, hold its worker until after the completion deadline, switch the flag off, and then release the queued delivery. The acceptance question is precise: can that old delivery still activate the rule? If it can, detecting the missed run has not established rollback safety. This is the failure path the monitoring design should expose before deployment.

Revoke first. Observe second.

The invariant is that a scheduled occurrence may activate only the pricing revision and rollout generation it was authorized to activate, and only while that authorization remains current. Turning the flag off should invalidate that generation. A retry may report an earlier committed outcome, but it must not restore the revoked authorization or create another activation. This is a proposed application contract; it needs enforcement in the state transition, not just a reassuring dashboard.

For a concrete test fixture, use occurrence `pricing-eu-0042`, region `EU`, revision `rule-17`, and generation `42`. Define its scheduled time as 02:00 UTC and its completion deadline as 02:10 UTC. Those ten minutes are an illustrative operational allowance, not a measured runtime or a universal recommendation. Give the corresponding US rollout its own occurrence and deadline. Success in one region must not satisfy the other region's expectation.

A deadline check answers whether that occurrence reached a defined terminal outcome in time. Application metrics answer different questions: whether validation rejected the candidate, whether workers are waiting, or whether a rollout has produced an unacceptable pricing result. In a Node.js SaaS, keep those meanings explicit even if the application and scheduler share infrastructure. The focused Go example below describes the control contract rather than a particular monitoring integration.

## Choose the signal by the decision it can support

A completion healthcheck is appropriate when the operator's first question is whether expected work happened. Configure the expectation independently of the worker that is supposed to report completion. Otherwise, a worker that never starts also never establishes the missing expectation. Require the occurrence identifier and region in the completion record; an undifferentiated heartbeat cannot prove which pricing rollout finished.

Application metrics become useful when the decision needs context across attempts and outcomes. Define separate observations for dispatch, validation rejection, committed activation, revoked work, and completion-report delivery. They should not all increment the same success counter. A process that served requests during the entire window could still have no committed activation for the expected occurrence. Conversely, a deliberately revoked occurrence may have correctly performed no activation. Decide how that terminal state closes the schedule expectation before enabling the alert.

The choice is therefore about operational authority:

| Signal | Decision it supports | Boundary to preserve |
| --- | --- | --- |
| Expected occurrence with completion deadline | Investigate missing or late scheduled work | Receipt must identify the occurrence and region |
| Application outcome metrics | Hold promotion and inspect pricing behavior | Counts alone do not identify a missing occurrence |
| Durable rollout state | Determine whether activation committed or authority was revoked | Monitoring delivery does not authorize a state change |

For this rollout, use the deadline check as the missing-task trigger and the outcome metrics as diagnostic and promotion inputs. The trade-off is operational overhead: this adds an expectation registry and reconciliation work. That overhead is justified only if the team needs to distinguish an absent task from an explicitly canceled one and to prove what state rollback left behind. A limitation of completion-only healthchecks is that they cannot establish whether an activated pricing rule is acceptable; use application validation and outcome metrics for that decision.

Keep the alert small.

The initial page should identify the expected occurrence, deadline, region, and owning runbook. Leave shipment addresses, customer details, and pricing payloads out of it. The OWASP logging guidance covers excluding sensitive data, sanitizing event data, and testing logging failures; apply those constraints to the operational records used here as well.

## Put the rollback check inside the commit boundary

Checking the flag before queueing is insufficient for this design: the acceptance test deliberately changes authorization while delivery is delayed. The worker needs an authoritative check at the point where it commits activation. Make idempotency part of that same boundary. Otherwise a successful check followed by a separately applied mutation leaves an interval in which rollback can invalidate the decision.

The following Go contract makes that requirement visible. It is not a storage implementation. A conforming implementation must atomically compare the current generation, verify that the rollout is enabled, deduplicate the occurrence, and commit the activation and receipt. Rollback must serialize against that operation and advance the generation; merely changing a cached Boolean does not meet this contract.

```go
package rollout

import (
    "context"
    "errors"
)

var ErrRevoked = errors.New("rollout authorization revoked")

type Occurrence struct {
    ID         string
    Region     string
    Revision   string
    Generation uint64
}

type Receipt struct {
    OccurrenceID string
    Region       string
    Outcome      string
}

type Store interface {
    // CommitIfCurrent atomically checks authorization, deduplicates,
    // and commits activation with a durable receipt. Replays return
    // the original receipt without another activation. Revoked work
    // returns ErrRevoked and cannot mutate pricing state.
    CommitIfCurrent(context.Context, Occurrence) (Receipt, error)
}

type Reporter interface {
    // Record is idempotent for the occurrence ID and region.
    Record(context.Context, Receipt) error
}

func Run(ctx context.Context, store Store, reporter Reporter,
    occurrence Occurrence) error {
    receipt, err := store.CommitIfCurrent(ctx, occurrence)
    if err != nil {
        return err
    }
    return reporter.Record(ctx, receipt)
}
```

There is a deliberate gap between commit and reporting. If reporting fails after activation commits, `Run` returns an error even though pricing state changed. Retrying must return the original receipt and retry reporting, without another activation. The error is not permission to undo pricing blindly. Record reporting failures separately, and reconcile durable receipts against outstanding expectations so an unavailable reporting path does not erase evidence of completion.

Revoked work needs its own handler and terminal record. It must not be converted into a successful activation receipt merely to silence a deadline alarm. The store implementation also has to define how a replay of an already committed occurrence behaves after rollback: returning its historical receipt is safe only because replay does not reapply activation. A rollback operation must establish the intended current pricing state independently of that historical result.

This is where review effort belongs. A function named `CommitIfCurrent` provides no protection unless the underlying transaction actually enforces the contract.

## Rehearse the recovery decision before promotion

Test four paths against durable state: no delivery before the deadline, duplicate delivery after a successful commit, delivery after authorization is revoked, and reporting failure after a successful commit. In each test, inspect both the current pricing revision and the terminal occurrence record. An alert assertion alone misses the business mutation this exercise is supposed to control.

During an alert, establish whether the occurrence was expected, then inspect its durable outcome before attempting a replay. If rollback is required, revoke the generation and verify the intended pricing state. Only then release or cancel outstanding deliveries according to the runbook. The choice trades faster replay for a state check; for a pricing rollout, that delay is preferable to treating an ambiguous notification failure as proof that nothing happened.

For US and EU operation, decide which identifiers and diagnostic records may cross the regional boundary. Region-scoped occurrence identifiers and sanitized outcome records are a proposed minimization approach, not a claim of legal compliance. Define retention, access, and incident ownership explicitly. OWASP's guidance is relevant to those logging decisions; a logging appender's delivery behavior does not establish the business transaction's outcome.

This advice has a boundary. The full activation-generation mechanism is not a good fit for a read-only scheduled report; a deadline check may be enough there. It doesn't reverse pricing effects on completed transactions either. A pricing change that has already affected those transactions needs a separate policy for those effects; disabling a flag cannot by itself define that policy. Start with the state that rollback must establish, then choose the evidence that proves it.

## Sources

References for logging security and the distinction between event delivery and application state:

- OWASP Logging Cheat Sheet — sensitive data exclusions, event sanitization, access controls, and testing logging failures: https://cheatsheetseries.owasp.org/cheatsheets/Logging_Cheat_Sheet.html
- Logback manual, Appenders — background on logging output components and custom appenders; not a specification for scheduled-task completion: https://logback.qos.ch/manual/appenders.html
