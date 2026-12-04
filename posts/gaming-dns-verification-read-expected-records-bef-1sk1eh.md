# Gaming DNS Verification — Read Expected Records Before Retrying a Wrong Record

Read the expected record set before scheduling another verification attempt for a gaming customer's custom domain. The deciding constraint is who controls the zone: a customer can correct their own records, while a platform can reconcile records only inside a zone it manages. A retry needs evidence that waiting could change the result.

TL;DR: Compare the exact expected owner name, record type, and value with authoritative answers first, then compare the recursive resolver used by verification. A matching authoritative answer alongside an older recursive answer supports a caching diagnosis. A wrong authoritative answer calls for a configuration correction or an investigation of inconsistent authoritative servers. Keep those outcomes distinct in the queue.

## What evidence separates propagation delay from a wrong record?

Start with a versioned expectation. For an illustrative tournament portal, the customer wants `play.guild.example` connected to the gaming platform. Suppose the onboarding contract requires a CNAME at that name pointing to `edge.game.example`. These are example names, not live service endpoints. Store the full names and the required record type, rather than reconstructing them from a screen label whenever a worker runs.

Now inspect the evidence. DNS is a distributed namespace with authoritative servers and caching resolvers; RFC 1034 describes both roles. A resolver answer tells you what that resolver currently sees. It does not, by itself, tell you what the authoritative zone currently publishes. Calling every mismatch “propagation” hides the distinction that determines the next operational action.

Read expectations first.

For this example, compare the CNAME record itself. Resolving its eventual address is a different test: an address lookup can follow aliases and return a usable address without proving that the required CNAME was published. Normalize case and trailing dots for DNS names, but preserve record semantics. Do not apply the same normalization to arbitrary TXT verification tokens.

| Evidence for the expected name and type | Operational interpretation | Next action |
| --- | --- | --- |
| Authoritative servers agree on the expected value; verification resolver returns an older value | Cached visibility difference is plausible | Record the evidence and schedule a bounded retry |
| Authoritative servers agree on a different value | Current publication does not meet the contract | Ask the zone owner to correct the record |
| Authoritative servers disagree | Publication or delegation needs investigation | Inspect each authority before declaring readiness |
| Lookup times out or returns a server failure | No usable answer was obtained | Retry as a lookup failure; do not label it a wrong record |

A single authoritative response is still a sample. Check the servers for the delegated zone, and keep the responding server with each observation. If delegation itself is in doubt, establish which zone is authoritative before comparing records. Repeatedly asking the same recursive resolver cannot establish that.

## Route the correction to whoever controls the zone

For customer-owned zones, return an actionable mismatch: the expected name, type, and value, followed by the observed authoritative value and observation time. Keep the customer in control of the change. A verification worker should not assume that permission to connect a hostname includes permission to rewrite the customer's zone.

Platform-owned zones permit a different recovery path. The controller can reconcile the intended record through its authorized DNS integration, then verify publication. This reduces the handoff between the person reading the error and the person able to fix it, but it gives the platform responsibility for change review, credentials, and rollback. Ownership changes the correction path; it does not remove resolver caches.

The ownership boundary can also fall below the customer's main zone through delegation. Record the actual managed zone and authorized scope. Avoid treating an entire domain as platform-owned merely because one delegated portion is managed by the service.

Do not overwrite unrelated records.

The relevant trade-off is operational control. Customer ownership preserves the customer's change process but makes correction a coordinated action. Platform ownership makes automated reconciliation practical but increases the controller's responsibility. Neither model justifies retrying a known wrong value indefinitely.

## Implement a decision that duplicate jobs can safely repeat

Use a small classification step between DNS observation and queue scheduling. The following Go example classifies one illustrative CNAME contract after a collector has obtained direct authoritative observations and a separate recursive observation. It is not a DNS client. The collector must query the required owner and type without accepting a followed alias's address as evidence for the CNAME.

```go
package verification

import "strings"

type Observation struct {
    LookupOK bool
    Targets  []string
}

func dnsName(s string) string {
    return strings.ToLower(strings.TrimSuffix(s, "."))
}

func matches(o Observation, expected string) bool {
    return o.LookupOK && len(o.Targets) == 1 &&
        dnsName(o.Targets[0]) == dnsName(expected)
}

func Decide(expected string, authorities []Observation, recursive Observation) string {
    if len(authorities) == 0 {
        return "collect_authoritative_evidence"
    }
    for _, a := range authorities {
        if !a.LookupOK {
            return "retry_lookup"
        }
    }
    for _, a := range authorities {
        if len(a.Targets) > 1 {
            return "investigate_authorities"
        }
        if len(a.Targets) != len(authorities[0].Targets) {
            return "investigate_authorities"
        }
        if len(a.Targets) == 1 && dnsName(a.Targets[0]) != dnsName(authorities[0].Targets[0]) {
            return "investigate_authorities"
        }
    }
    if !matches(authorities[0], expected) {
        return "correct_record"
    }
    if !recursive.LookupOK {
        return "retry_lookup"
    }
    if !matches(recursive, expected) {
        return "retry_visibility"
    }
    return "dns_ready"
}
```

For this narrow example, an empty target slice with `LookupOK` set means a completed lookup found no CNAME at the requested owner. A timeout must have `LookupOK` unset. Production evidence should retain the distinction between NXDOMAIN, an answer with no requested data, and transport or server errors, together with the response code and cache metadata. The classifier's deliberately conservative handling of multiple CNAME targets sends malformed observations to investigation.

The return value is a decision, not a side effect. Persist it against the domain's expectation generation with a conditional update. If a customer changes the expected target while an older job is running, discard that job's result instead of allowing it to mark the new configuration ready. Use a scheduling key that includes the domain, generation, and intended attempt so duplicate deliveries cannot create duplicate follow-up work. DNS reads can repeat; readiness transitions and notifications need idempotency.

Keep lookup failures separate from visibility retries in metrics. Otherwise an unavailable resolver and an unchanged customer record become the same queue backlog, and the on-call engineer loses the signal needed to act.

## Verify cache behavior before promoting the domain

Test the decision layer with at least these fixtures: all observations match; authorities match while the recursive result is old; authorities agree on a wrong value; authorities disagree; and an observation fails. Also test a worker finishing after its expectation generation has been replaced. That last test exercises the write boundary where duplicate or delayed jobs can corrupt readiness.

Then exercise DNS behavior in a controlled zone. Publish one target, observe it through the verification resolver, change the authoritative target, and compare both views. Log the returned TTL with the observation time. RFC 1035 defines TTL in seconds and its role in caching; RFC 2308 addresses negative caching, which matters when verification previously queried a name that did not exist. A fresh record can therefore coexist with a cached negative response. Treat the TTL as evidence for scheduling, not a promise that every client worldwide will switch at the same instant.

For an illustrative retry policy, cap a worker at 6 attempts and escalate after that budget. This is an operational policy choice, not a DNS requirement. Choose actual delays from observed cache information and the onboarding service's response budget, adding jitter to spread queued work. Persist the next attempt time so a worker restart does not reset the budget. Include the expectation generation, observed values, responding server, response status, and attempt number in the evidence available to the operator.

Stop on a known mismatch.

The customer-facing state should explain whose action is needed. “Record differs from expected target” points to a correction. “Authoritative record matches; verification resolver still sees the previous answer” explains why another timed check is reasonable. A generic waiting spinner erases that distinction and encourages unnecessary edits during a legitimate cache interval.

DNS readiness is only one gate. Verify hostname routing and certificate readiness separately before sending players to the custom domain. Keep a working platform hostname available during onboarding so a DNS check does not become the only path into the tournament portal.

## Roll back the intent as well as the record

Before a managed change, retain the previous intended record set and its ownership scope. For customer-owned zones, make the restoration instructions explicit and coordinate the change with the customer. For platform-owned zones, restore only the records the controller is authorized to manage. In both cases, create a new expectation generation so jobs from the abandoned cutover cannot restore a ready state afterward.

Rollback has cache behavior too. Restoring the old authoritative answer does not invalidate every cached newer answer. Continue observing both views, and keep the alternate portal hostname available until the operational acceptance checks pass. Do not delete unrelated customer records to accelerate recovery.

Close the runbook when evidence supports the next action: correct a published mismatch, investigate conflicting authorities, or wait within a bounded cache-aware retry policy. Assign that action to the zone owner, and make every delayed job prove it still belongs to the current configuration before it changes state.

## References

- RFC 1034 — Domain names: concepts and facilities. https://datatracker.ietf.org/doc/html/rfc1034
- RFC 1035 — Domain names: implementation and specification. https://datatracker.ietf.org/doc/html/rfc1035
- RFC 2308 — Negative caching of DNS queries. https://datatracker.ietf.org/doc/html/rfc2308
