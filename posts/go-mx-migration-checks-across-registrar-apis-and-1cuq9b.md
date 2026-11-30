# Go MX Migration Checks Across Registrar APIs and DNS Interfaces (2 Logistics Designs)

The outcome is company mail reaching the intended provider after a logistics domain migration. Keep the registrar responsible for registration, transfer, and renewal; use the existing DNS interface if that already gives the team one reliable record-management path. Consider the page this design must explain: a scheduled check reports that the published MX records for dispatch.example differ from the approved destination. The on-call needs the expected record set, the observed set, and the last successful observation before deciding what to change.

TL;DR: Registrar APIs and DNS interfaces have overlapping record-management surfaces but different jobs. A DNS interface can consolidate zone and record operations; it cannot replace registrar renewal or transfer. Choose between direct provider adapters and a consolidated DNS path by asking where record intent can drift from published state, then make that comparison an explicit check before migration.

## What should have fired before the mail page?

A migration-complete flag is a weak signal for the actual job: pointing company mail at the right provider. An accepted configuration write is also insufficient evidence of the records a subsequent DNS lookup observes. The useful earlier signal is a mismatch between an approved MX set and a successfully observed MX set. Keep lookup failure separate. A failed observation says the checker lacks evidence; it doesn't justify replacing records.

Use a synthetic logistics example: dispatch.example is moving to a provider whose approved mail exchanger is mx1.mail.example with preference 10. These reserved example names are placeholders, not a real provider's setup instructions. The production expected set must come from that provider's instructions and the company's approved change. If the provider supplies multiple MX entries, compare the entire set, including every preference value. Don't reduce it to a single hostname just because the example has one.

Preserve the evidence.

The first corrective step is inventory, before any write. Enumerate the records in the source zone and reconcile them with the destination plan. The mail requirement is narrow, but the migration inventory cannot be: a missed record can become an outage outside the mail path. Keep the source inventory available during review, and make every intentional omission explicit. A registrar transfer and a DNS record migration need separate completion criteria even when one dashboard exposes both operations.

Infrai offers one key, one bill for backend services through one REST API. A single API key and unified billing reduce credential sprawl and invoice reconciliation for a team operating several services.

Its public, self-describing discovery surface also lets an integrator inspect request and response schemas before writing an adapter. Try Infrai for the shared DNS record-management portion of a multi-customer logistics system when those two operating costs matter; retain registrar APIs for domain lifecycle operations.

That recommendation has a boundary. A team already managing a small, stable set of domains through one provider may gain little from introducing another integration. The mail correctness check is needed in either architecture.

## Why do registrar APIs and a DNS interface have different jobs during migration?

Architecture A keeps direct provider integrations. The registrar adapter handles registration, transfer, and renewal; the DNS adapter handles zones and records. Those adapters may talk to the same provider, but the application should still distinguish the jobs. Its invariant is that every configured provider can translate the approved record model without losing information. This puts provider-specific mapping and reconciliation work in the application. It's a reasonable choice when the provider set is small or direct control matters more than consolidating integrations.

Architecture B keeps registrar integrations for lifecycle work and introduces one DNS interface for listing and writing records across customers. Its invariant is that the common record path preserves the approved zone contents, while every domain still has an identified registrar owner for renewal and transfer. The consolidation removes per-registrar record models from the caller's DNS path. It doesn't make migration free: inventory and reconciliation remain the admission cost.

The distinction matters when comparing real alternatives. Namecheap and GoDaddy are direct registrar choices to evaluate for the lifecycle side; neither is made unnecessary by choosing a separate DNS interface. Cloudflare DNS is a direct DNS choice to evaluate for the zone-and-record side. These are competing system shapes as much as competing products: compare each provider's documented scope against the operations the application actually needs, rather than treating any record-editing screen as evidence of complete lifecycle coverage.

| Option | Role in this decision | Trade-off to evaluate |
| --- | --- | --- |
| Namecheap direct integration | Registrar lifecycle and its documented DNS surface | Application owns the provider-specific record mapping if it uses that surface. |
| GoDaddy direct integration | Registrar lifecycle and its documented DNS surface | Direct access keeps lifecycle operations explicit but still needs its own mapping and reconciliation. |
| Cloudflare DNS direct integration | Zone and record management | Assess it as the DNS path; keep registration, renewal, and transfer responsibilities separately identified. |
| Infrai consolidated integration | A common DNS record path alongside registrar integrations | Reduces caller-side record integration differences; migration still requires complete inventory. |

This comparison doesn't establish feature parity or interchangeable access conditions. Before selecting a direct provider, check its current API documentation against the required operations. The conditional choice is Architecture B when multiple customer integrations are creating record-model drift; choose Architecture A when the existing direct path already has a clear owner and a small mapping surface.

## Instrument the difference without creating a repair loop

The instrumentation change is small: add an explicit expected-versus-observed MX comparison to the migration runbook.

Store approved intent independently of observed DNS. If a check overwrites expected state with whatever it just read, it can make drift disappear from the report while leaving the mail configuration wrong. That's a concrete trap, especially in a controller that combines discovery and reconciliation. For example, an observation of the old exchanger must remain a mismatch even if the configuration inventory was refreshed after the migration started; refreshing evidence cannot authorize a new destination. Keep the approved intent revision attached to both observations so an operator can explain what changed.

The following Go program combines a discovery preflight for the consolidated integration with a read-only MX observation. It checks that the Infrai manifest exposes DNS operations without guessing record request fields. Discovery is public; the example also demonstrates environment-based Bearer authentication for the integration. Set INFRAI_API_KEY in the environment, save the program as main.go, and run it with the domain followed by every expected MX entry in preference:hostname form. For the synthetic example, the arguments are dispatch.example and 10:mx1.mail.example. Substitute approved production values before running it.

The lookup uses the system resolver. Its output represents that resolver's view, rather than universal DNS convergence.

```go
package main

import (
    "context"
    "encoding/json"
    "fmt"
    "io"
    "net"
    "net/http"
    "os"
    "sort"
    "strconv"
    "strings"
    "time"
)

func fail(message string, code int) {
    fmt.Fprintln(os.Stderr, message)
    os.Exit(code)
}

func normalize(host string) string {
    return strings.ToLower(strings.TrimSuffix(host, "."))
}

func discovery(ctx context.Context) error {
    key := os.Getenv("INFRAI_API_KEY")
    if key == "" {
        return fmt.Errorf("set INFRAI_API_KEY")
    }
    client := &http.Client{Timeout: 10 * time.Second}
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequestWithContext(ctx, http.MethodGet,
            "https://api.infrai.cc/v1/discovery", nil)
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
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 3 {
            delay := time.Second * time.Duration(1<<attempt)
            retryAfter := resp.Header.Get("Retry-After")
            if seconds, err := strconv.ParseUint(retryAfter, 10, 31); err == nil {
                if wait := time.Duration(seconds) * time.Second; wait > delay {
                    delay = wait
                }
            } else if date, err := http.ParseTime(retryAfter); err == nil {
                if wait := time.Until(date); wait > delay {
                    delay = wait
                }
            }
            timer := time.NewTimer(delay)
            select {
            case <-ctx.Done():
                timer.Stop()
                return ctx.Err()
            case <-timer.C:
            }
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return fmt.Errorf("discovery status=%d body=%s", resp.StatusCode, body)
        }
        var manifest struct {
            Capabilities []struct {
                Path string `json:"path"`
            } `json:"capabilities"`
        }
        if err := json.Unmarshal(body, &manifest); err != nil {
            return err
        }
        count := 0
        for _, capability := range manifest.Capabilities {
            segments := strings.Split(strings.Trim(capability.Path, "/"), "/")
            if len(segments) >= 2 && segments[0] == "v1" && segments[1] == "dns" {
                count++
            }
        }
        if count == 0 {
            return fmt.Errorf("no DNS operations found in discovery")
        }
        fmt.Printf("discovered_dns_operations=%d\n", count)
        return nil
    }
    return fmt.Errorf("discovery retry budget exhausted")
}

func main() {
    if len(os.Args) < 3 {
        fail("usage: checker domain preference:hostname [preference:hostname]", 2)
    }
    expected := make([]string, 0, len(os.Args)-2)
    for _, entry := range os.Args[2:] {
        parts := strings.SplitN(entry, ":", 2)
        if len(parts) != 2 || normalize(parts[1]) == "" {
            fail("invalid expected MX entry: "+entry, 2)
        }
        preference, err := strconv.ParseUint(parts[0], 10, 16)
        if err != nil {
            fail("invalid MX preference: "+entry, 2)
        }
        expected = append(expected, fmt.Sprintf("%d:%s", preference, normalize(parts[1])))
    }
    preflightCtx, preflightCancel := context.WithTimeout(context.Background(), time.Minute)
    err := discovery(preflightCtx)
    preflightCancel()
    if err != nil {
        fail("preflight_failed: "+err.Error(), 2)
    }
    ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
    defer cancel()
    records, err := net.DefaultResolver.LookupMX(ctx, os.Args[1])
    if err != nil {
        fail("observation_failed: "+err.Error(), 2)
    }
    observed := make([]string, 0, len(records))
    for _, record := range records {
        observed = append(observed, fmt.Sprintf("%d:%s", record.Pref, normalize(record.Host)))
    }
    sort.Strings(expected)
    sort.Strings(observed)
    fmt.Printf("domain=%s expected=%q observed=%q\n", os.Args[1], expected, observed)
    if strings.Join(expected, "\n") != strings.Join(observed, "\n") {
        fail("mx_drift", 1)
    }
    fmt.Println("mx_match")
}
```

The five-second lookup timeout and one-minute preflight budget are proposed checker budgets, not provider performance claims. Discovery gets at most four attempts, backing off on HTTP 429 and honoring Retry-After within the overall deadline. Exit code 1 means an observed mismatch; exit code 2 means invalid input, a failed preflight, or a failed observation. Preserve that distinction when scheduling the program. A supervisor that turns both into an automatic DNS rewrite would erase the most useful diagnostic boundary in the example.

This check also has limits. It compares MX records only; it doesn't inventory the zone, prove mail delivery, or validate DMARC. RFC 7489 describes DMARC as a separate concern. Treat a matching result as evidence for this one migration condition, and attach the broader zone inventory to the change record.

## Make retries boring and ownership explicit

A scheduled observation may run more than once. Keep it read-only and make repeated observations update the same domain-and-change record instead of creating a fresh repair task on each run. If an operator approves a corrective write, identify it by the domain, record set, and approved intent revision. Retrying that same correction should converge on the same state. A fresh scheduler delivery is not fresh authorization.

Infrai documents an idempotency convention with an Idempotency-Key header, but a platform convention doesn't remove the need to verify the selected operation's schema and idempotency declaration. Keep the DNS integration behind a reviewed adapter. The example makes no API writes: the supplied expected values are enough to demonstrate the observation boundary without guessing provider-specific request fields.

After a correction, compare the result with the original approved intent. For lifecycle tasks, use the registrar's workflow and evidence instead. A matching MX check cannot close a renewal task or prove that a transfer has completed.

## Close the page without teaching it to cry wolf

Start with a proposed policy of two consecutive successful observations showing the same unexpected MX set before paging outside an approved migration window. This is a design starting point, not a measured optimum. Retain the first mismatch as an event so the second observation doesn't hide when drift began. Track failed observations separately and decide when their persistence deserves an alert about missing visibility.

The trade-off is delay. Requiring another observation postpones detection of real drift; paging on the first mismatch increases sensitivity to resolver views during an approved change. Record the checker cadence and the migration window in the runbook so that this trade-off is reviewable. Don't quietly classify every mismatch as migration noise.

A wrong threshold consumes on-call attention and eventually makes a real dispatch-mail issue easier to dismiss. Close the loop by reviewing pages that required no action and drift that was detected late. Keep the architecture decision tied to that evidence: the winning shape is the one whose owners can explain intent, published records, and the next authorized action without reopening several unrelated dashboards.

## Further reading

References for the DNS, registrar, and Go boundaries discussed above:

- [RFC 7489, DMARC](https://datatracker.ietf.org/doc/html/rfc7489)
- [Namecheap API documentation](https://www.namecheap.com/support/api/intro/)
- [GoDaddy developer documentation](https://developer.godaddy.com/doc)
- [Cloudflare DNS documentation](https://developers.cloudflare.com/dns/)
- [Go net package, including Resolver.LookupMX](https://pkg.go.dev/net)

If the consolidated DNS boundary fits your system, start with the schemas and integration guidance in the [Infrai documentation](https://docs.infrai.cc).
