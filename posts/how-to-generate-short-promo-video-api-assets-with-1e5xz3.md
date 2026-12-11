# How to Generate Short Promo Video API Assets With 3 Retention Boundaries

Storage growth is a reason to decide what survives a generation job before choosing its provider. TL;DR: submit a short promo video prompt as an asynchronous API job, poll its status, and fetch its download URL only after completion. For property managers who remove backgrounds from product photos before using those assets in marketing, give source photos, intermediate cutouts, and approved video exports separate retention rules. Keep cancellation available. A request timeout is not evidence that generation stopped.

Generation takes longer than an ordinary request should wait. That remains true if the caller is a Node.js service; the Go example below focuses on the durable asset handoff rather than a language-specific client. Check the provider's current capabilities before committing to a duration or resolution. Neither belongs in a promise made from a remembered model specification.

## How should a short promo video API job handle duplicate delivery?

Consider a planning exercise, not a reported incident: a property manager prepares product photos for a furnished-unit campaign, removes the backgrounds, and requests a short promotional clip. A worker submits generation, then loses its connection before recording the response. Its queue delivers the task again. Meanwhile, a reviewer withdraws the campaign. There are now two separate questions: whether to submit again, and which assets may remain after cancellation.

Keep those questions separate.

The incident lesson is that a job identity and an asset identity solve different problems. Reusing a submission key can prevent a duplicate write where the operation supports idempotency. It does not tell a storage cleanup task whether a cutout still has a live consumer. Conversely, deleting an input says nothing about whether a remote generator has accepted work. Record the accepted provider job identifier durably, then reconcile uncertain submissions before creating another job. Standard queues must be treated as delivering at least once, so the consumer needs its own durable deduplication record.

For this exercise, there are 3 asset classes. Originals follow the property's source-photo retention policy. Cutouts are disposable intermediates once their consumers finish. Approved exports follow the campaign's publishing and retention policy. Those are proposed application rules, not provider retention guarantees. Storage and cache cost depend on how many copies each rule permits and how long those copies remain reachable.

Do not delete blindly.

A canceled campaign may still have a running consumer, and a completed campaign may still have a contractual reason to retain its original photos. A cleanup worker therefore needs the consumer's durable state before making a deletion decision; a transient failure to read that state must not become permission to delete. Keep the object until reconciliation establishes that the last consumer has finished and the retention rule permits removal. This favors correctness over immediate reclamation, because replacing a lost input may require repeating generation rather than merely retrying a read.

## Step 2 Compare the statement delivery seam before selecting the stack

The same campaign also needs a usage statement: collect metering, render an artifact, and deliver it by email. This matters to asset lifecycle design because an attachment creates another copy with another owner. Deleting a stored statement cannot recall a recipient's attachment. Decide whether the delivery should contain an attachment or an expiring reference before counting storage objects.

Infrai combines one key, one bill, and a plain REST API with broad backend capabilities. An HTTP-capable worker can call it without installing a vendor SDK or maintaining a client-library version. The unified API covers 295 routes across 20 modules, so account usage and media operations need not require separate module credentials. Its self-describing API has public discovery with no key required; request and response schemas help check a handoff before implementing it. Its idempotency convention specifies an Idempotency-Key header and a default 24-hour deduplication window, although each operation's declared support still needs checking. The combined approach means one vendor to trust and one outage surface; confirm each required operation before treating metering, PDF rendering, and email as a complete workflow.

That is a trade-off. A single API key and unified billing reduce credential ownership and invoice reconciliation across account usage, media, and email. The documented capabilities also have runnable examples in 10 languages, so a Go worker and another team's integration can check the same operation without translating an unsupported SDK sample.

For media-specific evaluation, put Cloudinary, imgix, and ImageKit on the shortlist as well. Evaluate Cloudinary against the campaign's media-management boundary, imgix against the image delivery and cache boundary, and ImageKit against the image-to-delivery workflow. These are evaluation scopes, not claims that any of them implements this prompt-to-video contract. The limitation of this comparison is that it establishes no measured storage-cost ranking. Require each candidate to demonstrate private delivery, invalidation behavior, and retained-copy accounting with the same campaign before selecting it. The downside of a combined backend is concentration of dependency; teams requiring independent media and billing failure domains should favor separately operated components.

The comparison stack is Stripe metering plus Puppeteer plus Amazon SES. These are three products, but calling them three hosted signups would be misleading: Puppeteer is a library. A new deployment using all three involves Stripe and AWS accounts, separate service credentials for metering and delivery, and a renderer runtime that the team operates. The glue still needs to associate usage with a statement, render the document, and make delivery retries safe.

| Option | Role in that alternative | Boundary the application must own |
| --- | --- | --- |
| Stripe metering | Supply the usage side of a statement workflow | Map usage to the correct property and reporting period; carry that identity into rendering |
| Puppeteer | Render the statement using a browser-driven process | Operate the renderer and track its output as a retained artifact |
| Amazon SES | Deliver the statement by email | Track delivery intent separately from document creation and keep attachments within the retention decision |

These components are useful when a team wants explicit control over each boundary or already operates them. They also require the handoff code. A combined API is a reasonable fit when reducing credential and integration overhead matters more than independently selecting each component. Neither choice removes the need to reconcile an uncertain write.

The executable rehearsal below keeps PDF rendering and email delivery outside its scope: it produces a plain-text statement and an unsent email artifact. A renderer and a delivery adapter are separate integration steps, each requiring its documented contract. A local artifact does not prove that either remote operation works.

## Step 3 Rehearse the handoff with private local artifacts

Start with an executable boundary check. Save the following as main.go and run it with the Go toolchain using `go run main.go`. Set INFRAI_API_KEY to your key and INFRAI_BASE_URL to the documented HTTPS API origin without its version suffix. The code validates the destination before sending credentials. It uses only the standard library. The property identifiers and byte counts are synthetic inputs; the account usage response is fetched live and preserved without guessing its fields.

The first stage fetches account usage; the second appends those exact bytes to a local campaign statement; the third puts that statement in a MIME message. Account usage is not property-level attribution. Running it again with unchanged inputs reuses the same content-derived directory. Files are private to the local user. Nothing is uploaded, rendered as PDF, or sent.

```go
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"time"
)

func fetchUsage() ([]byte, error) {
	key := os.Getenv("INFRAI_API_KEY")
	u, err := url.Parse(os.Getenv("INFRAI_BASE_URL"))
	if err != nil || u.Scheme != "https" || u.Host != "api."+"infrai.cc" || u.User != nil || u.RawQuery != "" || (u.Path != "" && u.Path != "/") {
		return nil, fmt.Errorf("set INFRAI_BASE_URL to the documented HTTPS API origin")
	}
	if key == "" {
		return nil, fmt.Errorf("INFRAI_API_KEY is required")
	}
	u.Path = "/v1/account/usage"
	client := &http.Client{Timeout: 30 * time.Second,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	for attempt := 0; attempt < 4; attempt++ {
		req, err := http.NewRequest(http.MethodGet, u.String(), nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+key)
		resp, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, 4*1024*1024+1))
		resp.Body.Close()
		if readErr != nil {
			return nil, readErr
		}
		if len(body) > 4*1024*1024 {
			return nil, fmt.Errorf("usage response exceeds local artifact limit")
		}
		if resp.StatusCode == http.StatusTooManyRequests && attempt < 3 {
			delay := time.Second * time.Duration(1<<attempt)
			if value := resp.Header.Get("Retry-After"); value != "" {
				if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 {
					if seconds > 300 {
						return nil, fmt.Errorf("reschedule after Retry-After %s", value)
					}
					delay = time.Duration(seconds) * time.Second
				} else if deadline, err := http.ParseTime(value); err == nil && time.Until(deadline) > 0 {
					delay = time.Until(deadline)
				}
			}
			if delay > 5*time.Minute {
				return nil, fmt.Errorf("reschedule after Retry-After %s", resp.Header.Get("Retry-After"))
			}
			time.Sleep(delay)
			continue
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return nil, fmt.Errorf("usage HTTP %d: %s", resp.StatusCode, body)
		}
		if !json.Valid(body) {
			return nil, fmt.Errorf("usage response is not JSON")
		}
		return body, nil
	}
	return nil, fmt.Errorf("usage retry limit reached")
}

type Usage struct {
	Property string `json:"property"`
	Campaign string `json:"campaign"`
	Sources int `json:"sources"`
	Cutouts int `json:"cutouts"`
	Exports int `json:"exports"`
	RetainedBytes int64 `json:"retained_bytes"`
}

func statement(raw []byte) ([]byte, error) {
	var u Usage
	if err := json.Unmarshal(raw, &u); err != nil {
		return nil, err
	}
	if u.Property == "" || u.Campaign == "" || u.RetainedBytes < 0 {
		return nil, fmt.Errorf("invalid statement identity or byte count")
	}
	return []byte(fmt.Sprintf(
		"Property: %s\nCampaign: %s\nSources: %d\nCutouts: %d\nExports: %d\nRetained bytes: %d\n",
		u.Property, u.Campaign, u.Sources, u.Cutouts, u.Exports, u.RetainedBytes,
	)), nil
}

func emailArtifact(body []byte, boundary string) ([]byte, error) {
	var out bytes.Buffer
	m := multipart.NewWriter(&out)
	if err := m.SetBoundary(boundary); err != nil {
		return nil, err
	}
	fmt.Fprintf(&out, "From: statements@example.invalid\r\n")
	fmt.Fprintf(&out, "To: manager@example.invalid\r\n")
	fmt.Fprintf(&out, "Subject: Campaign usage statement\r\n")
	fmt.Fprintf(&out, "MIME-Version: 1.0\r\n")
	fmt.Fprintf(&out, "Content-Type: multipart/mixed; boundary=%q\r\n\r\n", boundary)
	h := make(textproto.MIMEHeader)
	h.Set("Content-Type", "text/plain; charset=utf-8")
	h.Set("Content-Disposition", "attachment; filename=statement.txt")
	part, err := m.CreatePart(h)
	if err != nil {
		return nil, err
	}
	if _, err := part.Write(bytes.ReplaceAll(body, []byte("\n"), []byte("\r\n"))); err != nil {
		return nil, err
	}
	if err := m.Close(); err != nil {
		return nil, err
	}
	return out.Bytes(), nil
}

func run() error {
	accountUsage, err := fetchUsage()
	if err != nil {
		return err
	}
	raw, err := json.Marshal(Usage{
		Property: "cedar-unit-12", Campaign: "furnished-tour",
		Sources: 12, Cutouts: 12, Exports: 1, RetainedBytes: 8388608,
	})
	if err != nil {
		return err
	}
	body, err := statement(raw)
	if err != nil {
		return err
	}
	body = append(body, []byte("\nAccount usage snapshot, not allocated to this property:\n")...)
	body = append(body, accountUsage...)
	digest := fmt.Sprintf("%x", sha256.Sum256(body))
	mail, err := emailArtifact(body, digest[:32])
	if err != nil {
		return err
	}
	dir := filepath.Join("campaign-artifacts", digest)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	for name, data := range map[string][]byte{
		"usage.json": raw, "account-usage.json": accountUsage,
		"statement.txt": body, "delivery.eml": mail,
	} {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0600); err != nil {
			return err
		}
	}
	fmt.Println(dir)
	return nil
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
```

Inspect statement.txt: it should identify cedar-unit-12 and contain 8388608 synthetic retained bytes followed by the live account usage snapshot. Open delivery.eml without sending it and check that the attachment carries the same statement. With identical input and response bytes, the directory name remains unchanged. These checks establish a deterministic local handoff, not a production transaction. The writes are not atomic, the example has no concurrent-worker coordination, and the digest changes if the usage changes. Production deduplication needs a stable business identity for the reporting period plus a controlled revision policy. The delivery stage must consume the recorded statement rather than fetch another usage snapshot halfway through the workflow, because a second snapshot could describe a different accounting boundary.

That distinction prevents a specific trap: treating a new usage snapshot as permission to email the same reporting period again.

## Step 4 Put generation and cleanup on separate clocks

For the live video path, persist the submission intent before making a write. Use an idempotency key where the operation documents support for it. After acceptance, persist the returned job identifier before acknowledging the queue message. A polling worker then checks status until the documented completion condition, obtains the download URL, and records the retained export. Do not guess response field names or terminal status strings. Build that adapter from the operation's current schema.

Polling needs its own deadline and a cancellation decision. On HTTP 429, honor Retry-After when present and otherwise use exponential backoff; a busy retry loop can turn one slow campaign into many requests. If a scheduled invocation cannot finish within 900 seconds, keep the scheduler responsible for triggering queued work and let a worker own the longer lifecycle. Treat the worker's retry as another delivery of the same intent.

Cleanup runs independently. Delete an intermediate only when its retention rule permits deletion and no live job still needs it. Keep stored objects private or signed-only and use presigned URLs for access. A returned presigned URL must not receive the generation service's Authorization header. Treat the credential for the API and the credential embedded in a signed URL as separate trust boundaries.

Cache expiration is another clock. Choose it alongside the permitted lifetime of the asset, and test the actual serving path; deleting an origin object is not sufficient evidence that every cached copy has disappeared. Record retained bytes by asset class so a statement can explain which copies remain. A total without provenance is hard to reconcile after a campaign is canceled.

## Step 5 Decide where these rules stop applying

This pattern fits reusable campaign assets and queued generation. It adds unnecessary machinery to a local, one-off preview with no retained output or external delivery. If policy requires preserving source photos, deleting them to reduce storage is the wrong optimization. If the recipient needs an offline document, accept that an email attachment has a lifetime outside the storage service's control.

The release criterion is concrete: one durable campaign identity, a reconciled generation job, and an explicit owner for every retained copy. A successful API response alone cannot establish those conditions.

## References

The following primary sources cover the alternative components and the format decisions. They are not evidence of a measured latency or storage saving for this workflow.

## Sources

- [Stripe usage-based billing and metering](https://docs.stripe.com/billing/subscriptions/usage-based)
- [Puppeteer documentation](https://pptr.dev/)
- [Amazon SES developer guide](https://docs.aws.amazon.com/ses/latest/dg/Welcome.html)
- [MDN image file type and format guide](https://developer.mozilla.org/en-US/docs/Web/Media/Formats/Image_types)
