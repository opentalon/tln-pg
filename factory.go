package tlnpg

import (
	"context"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/opentalon/tln-language/pkg/tln"
)

// Factory builds the store from a project's config/store.tln (ADR 0013):
//
//	# mod.tln
//	plugin "pg" "v0.1.0" store
//	# config/store.tln
//	store pg {
//	  dsn         env "TLN_PG_DSN"
//	  tenant_from "athlete_id"
//	  migrate     "true"
//	  view.day    "public.tln_days"
//	}
//
// Keys: dsn (required), tenant (a fixed tenant) or tenant_from (the run
// context key each operation takes its tenant from — never both),
// schema (default "tln"), table (default
// "facts"), decisions (default "decisions"), migrate ("true" runs Migrate),
// and per source view view.<type> "<relation>" with optional
// view.<type>.prefix, view.<type>.offset and view.<type>.shared.
func Factory(spec tln.ConnectorSpec) (tln.FactStore, error) {
	opts, dsn, err := optionsFromConfig(spec.Name, spec.Config)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	return New(ctx, dsn, opts...)
}

func optionsFromConfig(name string, cfg map[string]string) ([]Option, string, error) {
	dsn := cfg["dsn"]
	if dsn == "" {
		return nil, "", fmt.Errorf("tln-pg: store %q requires a `dsn` (e.g. dsn env \"TLN_PG_DSN\")", name)
	}
	opts := []Option{WithTable(cfg["schema"], cfg["table"]), WithDecisionsTable(cfg["decisions"])}
	tenant, hasTenant := cfg["tenant"]
	from, hasFrom := cfg["tenant_from"]
	switch {
	case hasTenant && hasFrom:
		return nil, "", fmt.Errorf("tln-pg: store %q: set either `tenant` (one fixed tenant) or `tenant_from` (the tenant each run names in its context), not both", name)
	case hasFrom:
		if strings.TrimSpace(from) == "" {
			return nil, "", fmt.Errorf("tln-pg: store %q: tenant_from must name a context key (e.g. tenant_from \"athlete_id\")", name)
		}
		opts = append(opts, WithTenantFromContext(from))
	default:
		opts = append(opts, WithTenantID(tenant))
	}
	switch strings.ToLower(cfg["migrate"]) {
	case "", "false", "no", "0":
	case "true", "yes", "1":
		opts = append(opts, WithMigrate(true))
	default:
		return nil, "", fmt.Errorf("tln-pg: store %q: migrate must be \"true\" or \"false\" (got %q)", name, cfg["migrate"])
	}
	views := map[string]*View{}
	get := func(typ string) *View {
		if views[typ] == nil {
			views[typ] = &View{Type: typ}
		}
		return views[typ]
	}
	for k, v := range cfg {
		rest, ok := strings.CutPrefix(k, "view.")
		if !ok {
			switch k {
			case "dsn", "tenant", "tenant_from", "schema", "table", "decisions", "migrate":
				continue
			}
			return nil, "", fmt.Errorf("tln-pg: store %q: unknown config key %q", name, k)
		}
		switch {
		case strings.HasSuffix(rest, ".prefix"):
			get(strings.TrimSuffix(rest, ".prefix")).Prefix = v
		case strings.HasSuffix(rest, ".shared"):
			b, err := strconv.ParseBool(v)
			if err != nil {
				return nil, "", fmt.Errorf("tln-pg: store %q: %s must be \"true\" or \"false\" (got %q)", name, k, v)
			}
			get(strings.TrimSuffix(rest, ".shared")).Shared = b
		case strings.HasSuffix(rest, ".offset"):
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil {
				return nil, "", fmt.Errorf("tln-pg: store %q: %s must be an integer (got %q)", name, k, v)
			}
			get(strings.TrimSuffix(rest, ".offset")).IDOffset = n
		default:
			get(rest).Relation = v
		}
	}
	types := make([]string, 0, len(views))
	for t := range views {
		types = append(types, t)
	}
	sort.Strings(types)
	for _, t := range types {
		v := views[t]
		if v.Relation == "" {
			return nil, "", fmt.Errorf("tln-pg: store %q: view.%s.* is set but view.%s (the relation) is missing", name, t, t)
		}
		opts = append(opts, WithView(*v))
	}
	return opts, dsn, nil
}
