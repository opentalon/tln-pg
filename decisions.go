package tlnpg

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/opentalon/tln-language/pkg/tln"
)

// Decision is one row of the decision log: a verdict or an action a run
// produced. The FactStore never sees these, so the host records a run's
// result with [Store.LogResult].
type Decision struct {
	RunID    string
	Tenant   string
	LoggedAt time.Time
	Seq      int    // position within the run: verdicts first, then actions
	Kind     string // "verdict" or "action"
	Rule     string
	Entity   int
	Verb     string // verdict kind (block/allow/requires) or action verb
	Target   string
	Role     string
	Reason   string
	Priority string
	Strict   bool
	Args     []any // action arguments
}

// Verdict converts a verdict row back to the tln value it came from.
func (d Decision) Verdict() tln.Verdict {
	return tln.Verdict{EntityID: d.Entity, Rule: d.Rule, Kind: d.Verb, Target: d.Target, Role: d.Role, Reason: d.Reason, Priority: d.Priority, Strict: d.Strict}
}

// Action converts an action row back to the tln value it came from.
func (d Decision) Action() tln.Action {
	return tln.Action{EntityID: d.Entity, Rule: d.Rule, Verb: d.Verb, Args: d.Args}
}

// LogResult appends a run's verdicts and actions to the decision log in one
// transaction, under this store's tenant (or, for a store with
// `tenant_from`, the tenant ctx names — an error when it names none). The log is append-only; only
// PurgeTenant deletes from it.
func (s *Store) LogResult(ctx context.Context, runID string, res *tln.Result) error {
	s, err := s.scoped(ctx)
	if err != nil {
		return err
	}
	if res == nil {
		return nil
	}
	ts := s.now()
	ins := fmt.Sprintf(`INSERT INTO %s (run_id, tenant, logged_at, seq, kind, rule, entity, verb, target, role, args, reason, priority, strict) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11::jsonb, $12, $13, $14)`, s.sh.decisionsTable())
	batch := &pgx.Batch{}
	seq := 0
	for _, v := range res.Verdicts {
		batch.Queue(ins, runID, s.tenant, ts, seq, "verdict", v.Rule, v.EntityID, v.Kind, v.Target, v.Role, nil, v.Reason, v.Priority, v.Strict)
		seq++
	}
	for _, a := range res.Actions {
		var args *string
		if a.Args != nil {
			b, err := encodeList(a.Args)
			if err != nil {
				return fmt.Errorf("tln-pg: log action args: %w", err)
			}
			str := string(b)
			args = &str
		}
		batch.Queue(ins, runID, s.tenant, ts, seq, "action", a.Rule, a.EntityID, a.Verb, nil, nil, args, nil, nil, nil)
		seq++
	}
	if batch.Len() == 0 {
		return nil
	}
	tx, err := s.sh.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if err := tx.SendBatch(ctx, batch).Close(); err != nil {
		return fmt.Errorf("tln-pg: log result: %w", err)
	}
	return tx.Commit(ctx)
}

// Decisions reads back one run's decision-log rows (this tenant — for a store
// with `tenant_from`, the one ctx names), in order.
func (s *Store) Decisions(ctx context.Context, runID string) ([]Decision, error) {
	s, err := s.scoped(ctx)
	if err != nil {
		return nil, err
	}
	rows, err := s.sh.pool.Query(ctx, fmt.Sprintf(`SELECT run_id, tenant, logged_at, seq, kind, rule, entity, verb, target, role, args::text, reason, priority, strict FROM %s WHERE tenant = $1 AND run_id = $2 ORDER BY seq`, s.sh.decisionsTable()), s.tenant, runID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Decision
	for rows.Next() {
		var (
			d                              Decision
			target, role, args, reason, pr *string
			strict                         *bool
		)
		if err := rows.Scan(&d.RunID, &d.Tenant, &d.LoggedAt, &d.Seq, &d.Kind, &d.Rule, &d.Entity, &d.Verb, &target, &role, &args, &reason, &pr, &strict); err != nil {
			return nil, err
		}
		d.Target, d.Role, d.Reason, d.Priority = deref(target), deref(role), deref(reason), deref(pr)
		if strict != nil {
			d.Strict = *strict
		}
		if args != nil {
			v, err := decodeValue(kindList, []byte(*args))
			if err != nil {
				return nil, err
			}
			d.Args = v.([]any)
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
