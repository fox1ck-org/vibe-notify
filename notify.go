// Package notify emits notification envelopes to vibe-platform's
// webhook-listener, which queues them for the user-notification-worker to fan
// out per each recipient's preferences.
//
// It is a separate module rather than a package in vibe-common on purpose.
// Consumers of vibe-common currently span v1.2.0 to v1.23.0, and two of the
// services that need to emit (vibe-cards, vibe-tasks) do not depend on it at
// all — so putting an emitter there would force a fleet-wide version bump,
// dragging 21 minor versions of unrelated auth/keycloak/repository churn into
// vibe-fb for the sake of a 200-line HTTP client. The build graph is stdlib
// plus uuid, so taking this module costs a service nothing. (The outbox
// subpackage's integration tests import lib/pq, but Go's module graph pruning
// means a consumer never builds or resolves a test-only dependency.)
//
// The envelope shape is the single canonical contract across every source app.
// Keep it in step with vibe-platform/packages/notifications/src/types/event.ts.
package notify

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
)

// Priority mirrors the canonical ladder. There are deliberately four rungs and
// no "success": a green checkmark is a Tone, and adding a fifth priority would
// break the ordinal comparison the router uses to apply a user's minimum.
type Priority string

const (
	PriorityInfo    Priority = "info"
	PriorityWarning Priority = "warning"
	PriorityError   Priority = "error"
	PriorityUrgent  Priority = "urgent"
)

// Tone is presentation only — it never affects whether something is delivered.
type Tone string

const (
	ToneNeutral Tone = "neutral"
	ToneSuccess Tone = "success"
	ToneFailure Tone = "failure"
)

// SoundClass is a request, not a decision: the hub gates it on the recipient's
// sound_enabled preference and current mode before any client hears it.
type SoundClass string

const (
	SoundNone   SoundClass = "none"
	SoundSoft   SoundClass = "soft"
	SoundAlert  SoundClass = "alert"
	SoundUrgent SoundClass = "urgent"
)

// Channel names must match the hub's enum.
type Channel string

const (
	ChannelInApp      Channel = "in_app"
	ChannelWebPush    Channel = "web_push"
	ChannelEmail      Channel = "email"
	ChannelMattermost Channel = "mattermost"
	ChannelTelegram   Channel = "telegram"
	ChannelWebhook    Channel = "webhook"
)

// Hold asks the hub when a chat may say the event (vibe-platform
// catalog/README «Packets»). Empty = the catalog's rule for the type (`merge` /
// `digest`), which is what an emitter normally wants; set it only to differ
// for one event. The feed always has the event at once, and an urgent event
// is never held — whatever is asked.
type Hold string

const (
	// HoldNone says it now, even for a type the catalog merges or digests.
	HoldNone Hold = "none"
	// HoldWindow merges it with the person's other held events of the type's
	// group (the hub's 10-minute window when the type has none) into one message.
	HoldWindow Hold = "window"
	// HoldMorning puts it into the person's morning digest (10:00 on their clock).
	HoldMorning Hold = "morning"
)

// Visibility gates shared delivery. A personal event reaches only its
// recipients' own channels; only an org event may reach an org's shared
// destinations (a team Telegram chat, a Mattermost channel, a webhook).
type Visibility string

const (
	VisibilityPersonal Visibility = "personal"
	VisibilityOrg      Visibility = "org"
)

// Envelope is the wire contract. Field names are snake_case to match the Zod
// schema on the receiving side; a mismatch here is a 400 the source will only
// notice in a log, so the struct tags are load-bearing.
type Envelope struct {
	ID         string         `json:"id"`
	Source     string         `json:"source"`
	EventType  string         `json:"event_type"`
	OccurredAt string         `json:"occurred_at"`
	ActorSub   string         `json:"actor_sub,omitempty"`
	Recipients []string       `json:"recipients"`
	Priority   Priority       `json:"priority"`
	Category   string         `json:"category"`
	Title      string         `json:"title"`
	Body       string         `json:"body"`
	Deeplink   string         `json:"deeplink"`
	Payload    map[string]any `json:"payload,omitempty"`

	// ThreadKey groups every step of one story — an order and the onboarding
	// run answering it share a key — so the history renders a thread rather
	// than a dozen loose pings. Rendered by the source, because only the source
	// knows the request id.
	ThreadKey string `json:"thread_key,omitempty"`
	// CollapseKey makes a newer event supersede older unread ones sharing it,
	// which is what stops a twelve-step order badging as twelve. It also
	// becomes the Web Push tag, so the OS replaces rather than stacks.
	CollapseKey string `json:"collapse_key,omitempty"`
	// Hold overrides the catalog's packet rule for this one event — see Hold.
	Hold       Hold       `json:"hold,omitempty"`
	Tone       Tone       `json:"tone,omitempty"`
	SoundClass SoundClass `json:"sound_class,omitempty"`
	// Icon is one emoji that stands before the title where a channel draws a
	// marker (Telegram, Mattermost), in place of the priority's 🚨/⚠️. With a
	// fact that has an icon the hub lays the event out as lines, as a
	// messenger bot does: «💳 Карта: …», the copy fact alone as code.
	Icon string `json:"icon,omitempty"`

	// OrgID is the tenant (console org id). Required when Visibility is org.
	OrgID string `json:"org_id,omitempty"`
	// Visibility defaults to personal on the hub when empty.
	Visibility Visibility `json:"visibility,omitempty"`
	// Resource is what the event is about; channels render it and filters
	// match on it. Build it with Res.
	Resource *Resource `json:"resource,omitempty"`
	// Facts are key/value lines every channel renders, at most MaxFacts.
	// Build them with F.
	Facts []Fact `json:"facts,omitempty"`
	// Actions become buttons, at most MaxActions. Build them with Link
	// (opens a URL) or Callback (the hub calls the product back).
	Actions []Action `json:"actions,omitempty"`
	// DestinationIDs are destinations of OrgID the source itself picked (a
	// rule's "send to ~channel"), delivered besides the org's own rules, at
	// most MaxDestinations. Org events only; unknown ids are skipped by the hub.
	DestinationIDs []string `json:"destination_ids,omitempty"`
	// TeamID is the team of OrgID that owns the resource (console «Команды»,
	// capability teams.v1). The hub delivers the event to each person of the
	// team by their own settings and to the team's chat room (its people and
	// AI colleagues); org rules may select by it. Empty = as before.
	TeamID string `json:"team_id,omitempty"`
	// EmailTo are people addressed by email, besides (or instead of)
	// Recipients, at most MaxEmailTo: each gets one letter, the hub's Почта
	// template notify.<event_type> (the event needs the email channel in the
	// catalog). Use it for a person's own address the source knows — a payee,
	// a newcomer before the first login.
	EmailTo []EmailRecipient `json:"email_to,omitempty"`
}

// EmailRecipient is one address of Envelope.EmailTo; Name is shown in To.
type EmailRecipient struct {
	Address string `json:"address"`
	Name    string `json:"name,omitempty"`
}

// MarshalJSON sends a shared-only event's empty recipients as [] rather than
// null — the hub's schema takes an array, and a nil slice would be a 400.
func (e Envelope) MarshalJSON() ([]byte, error) {
	type wire Envelope
	w := wire(e)
	if w.Recipients == nil {
		w.Recipients = []string{}
	}
	return json.Marshal(w)
}

// Validate mirrors the receiving Zod schema so a malformed envelope fails here,
// with a useful message, instead of as an anonymous 400 in a log nobody reads.
func (e Envelope) Validate() error {
	switch {
	case e.ID == "":
		return fmt.Errorf("notify: id is required")
	case e.Source == "":
		return fmt.Errorf("notify: source is required")
	case e.EventType == "":
		return fmt.Errorf("notify: event_type is required")
	case len(e.Recipients) == 0 && len(e.EmailTo) == 0 && (e.OrgID == "" || (e.Visibility != VisibilityOrg && e.TeamID == "")):
		return fmt.Errorf("notify: at least one recipient is required (empty only with email_to, or org_id and visibility org or a team_id)")
	case e.Title == "":
		return fmt.Errorf("notify: title is required — it is what a human reads")
	case utf8.RuneCountInString(e.Title) > 200:
		return fmt.Errorf("notify: title exceeds 200 characters")
	case utf8.RuneCountInString(e.Body) > 2000:
		return fmt.Errorf("notify: body exceeds 2000 characters")
	case e.Deeplink == "":
		return fmt.Errorf("notify: deeplink is required")
	}
	switch e.Priority {
	case PriorityInfo, PriorityWarning, PriorityError, PriorityUrgent:
	default:
		return fmt.Errorf("notify: invalid priority %q", e.Priority)
	}
	switch e.Hold {
	case "", HoldNone, HoldWindow, HoldMorning:
	default:
		return fmt.Errorf("notify: invalid hold %q (none, window or morning)", e.Hold)
	}
	return e.validateOrgFields()
}

type Option func(*Client)

// WithHMAC signs the body as sha256(secret + body), which is what the listener
// verifies. Leave it unset when the listener has no secret configured —
// sending a signature it cannot check is harmless, but enabling the secret on
// the listener before every caller signs will 401 them all.
func WithHMAC(secret string) Option { return func(c *Client) { c.secret = secret } }

func WithTimeout(d time.Duration) Option { return func(c *Client) { c.http.Timeout = d } }

func WithHTTPClient(h *http.Client) Option { return func(c *Client) { c.http = h } }

type Client struct {
	baseURL string
	source  string
	secret  string
	http    *http.Client
	logger  *slog.Logger
}

// NewClient returns nil when baseURL is empty, and every method is nil-safe.
// This is the reason a developer can run the service locally, or a test can
// construct it, without a hub reachable: calls become no-ops rather than
// errors. Keep it.
func NewClient(baseURL, source string, logger *slog.Logger, opts ...Option) *Client {
	if baseURL == "" {
		return nil
	}
	if logger == nil {
		logger = slog.Default()
	}
	c := &Client{
		baseURL: baseURL,
		source:  source,
		http:    &http.Client{Timeout: 5 * time.Second},
		logger:  logger.With("component", "notify"),
	}
	for _, o := range opts {
		o(c)
	}
	return c
}

// NewEnvelope stamps the fields every envelope needs and that no caller should
// have to remember: a fresh id, the source, and the time.
func (c *Client) NewEnvelope(eventType string, recipients []string) Envelope {
	src := ""
	if c != nil {
		src = c.source
	}
	return Envelope{
		ID:         uuid.NewString(),
		Source:     src,
		EventType:  eventType,
		OccurredAt: time.Now().UTC().Format(time.RFC3339),
		Recipients: recipients,
		Priority:   PriorityInfo,
	}
}

// Emit delivers the envelope and returns the error. Use it where the caller can
// do something useful with a failure — inside a Temporal activity that will be
// retried, or an outbox drainer that will try again.
func (c *Client) Emit(ctx context.Context, env Envelope) error {
	if c == nil {
		return nil
	}
	if err := env.Validate(); err != nil {
		return err
	}
	body, err := json.Marshal(env)
	if err != nil {
		return fmt.Errorf("notify: marshal: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/webhook/notifications", bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("notify: build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if c.secret != "" {
		// The listener computes a plain sha256(secret + body) digest, not a
		// keyed HMAC. Match it exactly; "close enough" here is a silent 401.
		h := sha256.New()
		h.Write([]byte(c.secret))
		h.Write(body)
		req.Header.Set("x-webhook-signature", "sha256="+hex.EncodeToString(h.Sum(nil)))
	}

	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("notify: send: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 400 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		return &HTTPError{EventType: env.EventType, StatusCode: resp.StatusCode, Body: string(b)}
	}
	return nil
}

// HTTPError is a refusal the hub gave, with the status still readable.
//
// It exists so a caller can tell "the hub is down, try later" from "the hub
// will say this again forever". On 2026-09-16 it could not: webhooks.igrudsky.dev
// had no backend at all, every Emit answered `404 page not found`, and the
// vibe-fb relay — which retries the whole Kafka batch on any error — sat at
// attempt 65 on the same 500 records. Three services emit to that host; all
// three had the same hole.
type HTTPError struct {
	EventType  string
	StatusCode int
	Body       string
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("notify: %s returned %d: %s", e.EventType, e.StatusCode, e.Body)
}

// Permanent reports whether sending the SAME envelope again can ever succeed.
//
// A 4xx is the hub (or whatever answers on its address) saying the request is
// wrong or nobody is home: the bytes will not become acceptable by being sent
// again. 408 and 429 are the exceptions — both are explicitly "later", not
// "never". A 5xx or a transport failure is an outage and stays retryable.
func (e *HTTPError) Permanent() bool {
	if e == nil {
		return false
	}
	switch e.StatusCode {
	case http.StatusRequestTimeout, http.StatusTooManyRequests:
		return false
	}
	return e.StatusCode >= 400 && e.StatusCode < 500
}

// IsPermanent is the check a caller writes: true when retrying this exact
// envelope is pointless, so it should be recorded as undeliverable and the
// work behind it allowed to move on.
func IsPermanent(err error) bool {
	var he *HTTPError
	if errors.As(err, &he) {
		return he.Permanent()
	}
	return false
}

// EmitAsync is fire-and-forget: it logs a failure and never blocks or breaks
// the business operation that triggered it. Correct only where losing the
// notification costs nothing because the state is visible elsewhere — never
// for something a person is waiting on. For that, use an outbox.
func (c *Client) EmitAsync(ctx context.Context, env Envelope) {
	if c == nil {
		return
	}
	if err := c.Emit(ctx, env); err != nil {
		c.logger.Warn("emit failed",
			"event_type", env.EventType,
			"recipients", len(env.Recipients),
			"error", err)
	}
}
