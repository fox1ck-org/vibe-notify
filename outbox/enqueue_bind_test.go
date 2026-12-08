package outbox

import (
	"context"
	"database/sql"
	"encoding/json"
	"strings"
	"testing"

	notify "github.com/fox1ck-org/vibe-notify"
)

type recordingTx struct {
	query string
	args  []any
}

func (r *recordingTx) ExecContext(_ context.Context, q string, args ...any) (sql.Result, error) {
	r.query, r.args = q, args
	return nil, nil
}

// A pgx pool in exec/simple-protocol mode (PgBouncer transaction pooling)
// sends a []byte argument as a bytea literal, which jsonb rejects. The envelope
// must therefore travel as text with an explicit cast — this holds the binding
// shape without needing a database, so it runs in every CI job.
func TestEnqueueBindsEnvelopeAsJSONText(t *testing.T) {
	env := envelope()
	var tx recordingTx
	if err := Enqueue(context.Background(), &tx, "notification_outbox", env); err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	if !strings.Contains(tx.query, "$1::jsonb") {
		t.Fatalf("query must cast the envelope to jsonb: %s", tx.query)
	}
	if len(tx.args) != 1 {
		t.Fatalf("want 1 arg, got %d", len(tx.args))
	}
	s, ok := tx.args[0].(string)
	if !ok {
		t.Fatalf("envelope bound as %T, want string", tx.args[0])
	}
	var back notify.Envelope
	if err := json.Unmarshal([]byte(s), &back); err != nil {
		t.Fatalf("bound envelope is not JSON: %v", err)
	}
	if back.ID != env.ID {
		t.Fatalf("round trip id = %q, want %q", back.ID, env.ID)
	}
}
