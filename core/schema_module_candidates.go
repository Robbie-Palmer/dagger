package core

import (
	"context"
	"errors"
	"fmt"

	"github.com/dagger/dagger/dagql"
	"github.com/dagger/dagger/engine"
)

// schemaModuleCandidateWalk is one module visited by
// installedSchemaModuleCandidates, with how the walk reached it, so a module
// that fails to resolve is named along with the module that holds it.
type schemaModuleCandidateWalk struct {
	mod    Mod
	name   string
	id     uint64
	parent *schemaModuleCandidateWalk
}

// describe names the module, its shared result and how the walk reached it,
// e.g. `"dep" (result 12, dependency of "app" (result 7, served))`.
func (w *schemaModuleCandidateWalk) describe() string {
	via := "served"
	if w.parent != nil {
		via = "dependency of " + w.parent.describe()
	}
	if w.id == 0 {
		return fmt.Sprintf("%q (%s)", w.name, via)
	}
	return fmt.Sprintf("%q (result %d, %s)", w.name, w.id, via)
}

func (q *Query) installedSchemaModuleCandidates(ctx context.Context, cache *dagql.Cache) ([]dagql.SchemaModuleCandidate, error) {
	served, err := q.CurrentServedDeps(ctx)
	if err != nil {
		return nil, fmt.Errorf("served modules for schema recovery: %w", err)
	}
	var queue []*schemaModuleCandidateWalk
	for _, mod := range served.Mods() {
		queue = append(queue, &schemaModuleCandidateWalk{mod: mod})
	}
	seen := map[uint64]bool{}
	var candidates []dagql.SchemaModuleCandidate
	for head := 0; head < len(queue); head++ {
		walk := queue[head]
		mod := walk.mod.ModuleResult()
		value := mod.Self()
		if value == nil || !value.Source.Valid || value.Source.Value.Self() == nil {
			continue
		}
		walk.name = value.Name()
		id, err := cache.PersistedResultID(mod)
		if err != nil {
			return nil, fmt.Errorf("installed module %s: %w", walk.describe(), err)
		}
		walk.id = id
		if seen[id] {
			continue
		}
		seen[id] = true
		scoped, err := ImplementationScopedModule(ctx, mod)
		if err != nil {
			return nil, fmt.Errorf("installed module %s: %w", walk.describe(), err)
		}
		scopedID, err := cache.PersistedResultID(scoped)
		if err != nil {
			return nil, fmt.Errorf("installed module %s: implementation-scoped module: %w", walk.describe(), err)
		}
		candidates = append(candidates, dagql.SchemaModuleCandidate{ModuleResultID: id, ScopedResultID: scopedID})
		for _, dep := range value.Deps.Mods() {
			queue = append(queue, &schemaModuleCandidateWalk{mod: dep, parent: walk})
		}
	}
	return candidates, nil
}

// ProcessModuleContext returns the module a process runs as, given the module
// context its exec or service recorded: the current client's own installed
// module when mod is an implementation-scoped copy of one, else mod itself.
//
// An exec records the implementation-scoped module so that its key doesn't
// depend on where the module was loaded, and the copy is shared by content
// across clients and sessions. It still carries the first loader's source,
// such as a local module's path on that client's host, which the process
// would read when it serves a client module from the module's own tree. The
// client starting the process has installed its own copy, loaded from its own
// host, as a schema recovered from a call's history uses.
func (q *Query) ProcessModuleContext(ctx context.Context, mod dagql.ObjectResult[*Module]) (dagql.ObjectResult[*Module], error) {
	if mod.Self() == nil {
		return mod, nil
	}
	cache, err := dagql.EngineCache(ctx)
	if err != nil {
		return mod, fmt.Errorf("process module context: %w", err)
	}
	installed, err := q.installedSchemaModuleCandidates(ctx, cache)
	if err != nil {
		return mod, fmt.Errorf("process module context: %w", err)
	}
	own, err := loadModuleForCandidates(ctx, cache, mod, installed)
	if err != nil {
		return mod, fmt.Errorf("process module context: %w", err)
	}
	return own, nil
}

// loadModuleForCandidates loads mod's recorded result as the first of
// candidates whose implementation-scoped copy is the same module, or as
// recorded when none is.
func loadModuleForCandidates(ctx context.Context, cache *dagql.Cache, mod dagql.ObjectResult[*Module], candidates []dagql.SchemaModuleCandidate) (dagql.ObjectResult[*Module], error) {
	clientMetadata, err := engine.ClientMetadataFromContext(ctx)
	if err != nil {
		return mod, err
	}
	dag, err := CurrentDagqlServer(ctx)
	if err != nil {
		return mod, err
	}
	id, err := cache.PersistedResultID(mod)
	if err != nil {
		return mod, err
	}
	res, err := cache.LoadResultByResultIDForSchema(ctx, clientMetadata.SessionID, dag, id, candidates)
	if err != nil {
		return mod, fmt.Errorf("module %q: %w", mod.Self().Name(), err)
	}
	own, ok := res.(dagql.ObjectResult[*Module])
	if !ok {
		return mod, fmt.Errorf("result %d is %T, not a module", id, res)
	}
	return own, nil
}

// HostModule returns the module whose source this engine can read for mod:
// mod itself, or, when mod's local source arrived from another engine and is
// foreign, this client's own copy of the same module, loaded from its own
// host. That is the module the client runs as, when it is the same module, else
// the copy it has installed, matched as ProcessModuleContext matches them for a
// process. A foreign module the client neither runs as nor has installed has
// no readable copy, and HostModule says so rather than returning it.
func (q *Query) HostModule(ctx context.Context, mod dagql.ObjectResult[*Module]) (dagql.ObjectResult[*Module], error) {
	if !hasForeignLocalSource(mod) {
		return mod, nil
	}
	cache, err := dagql.EngineCache(ctx)
	if err != nil {
		return mod, fmt.Errorf("host module: %w", err)
	}
	var candidates []dagql.SchemaModuleCandidate
	var currentErr error
	current, err := q.CurrentModule(ctx)
	switch {
	case errors.Is(err, ErrNoCurrentModule), errors.Is(err, ErrNoCurrentFunctionCall):
	case err != nil:
		return mod, fmt.Errorf("host module: current module: %w", err)
	case current.Self() != nil && !hasForeignLocalSource(current):
		// The running module is one candidate among several: when it
		// cannot be offered, an installed copy may still match, and the
		// reason is reported only if none does.
		candidate, err := moduleCandidate(ctx, cache, current)
		if err != nil {
			currentErr = fmt.Errorf("current module %q: %w", current.Self().Name(), err)
		} else {
			candidates = append(candidates, candidate)
		}
	}
	installed, err := q.installedSchemaModuleCandidates(ctx, cache)
	if err != nil {
		return mod, fmt.Errorf("host module: %w", err)
	}
	own, err := loadModuleForCandidates(ctx, cache, mod, append(candidates, installed...))
	if err != nil {
		return mod, fmt.Errorf("host module: %w", err)
	}
	if hasForeignLocalSource(own) {
		return mod, errors.Join(
			fmt.Errorf("%w: module %q is neither run nor installed by this client, so no copy of it reads its source here", ErrForeignModuleContext, mod.Self().Name()),
			currentErr,
		)
	}
	return own, nil
}

// moduleCandidate is mod as a schema module candidate: its own result and its
// implementation-scoped copy's.
func moduleCandidate(ctx context.Context, cache *dagql.Cache, mod dagql.ObjectResult[*Module]) (dagql.SchemaModuleCandidate, error) {
	id, err := cache.PersistedResultID(mod)
	if err != nil {
		return dagql.SchemaModuleCandidate{}, err
	}
	scoped, err := ImplementationScopedModule(ctx, mod)
	if err != nil {
		return dagql.SchemaModuleCandidate{}, err
	}
	scopedID, err := cache.PersistedResultID(scoped)
	if err != nil {
		return dagql.SchemaModuleCandidate{}, err
	}
	return dagql.SchemaModuleCandidate{ModuleResultID: id, ScopedResultID: scopedID}, nil
}

func hasForeignLocalSource(mod dagql.ObjectResult[*Module]) bool {
	if mod.Self() == nil || !mod.Self().Source.Valid {
		return false
	}
	src := mod.Self().Source.Value.Self()
	return src != nil && src.Kind == ModuleSourceKindLocal && src.Local != nil && src.Local.Foreign
}
