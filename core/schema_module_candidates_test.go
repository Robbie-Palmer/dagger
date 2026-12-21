package core

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/dagger/dagger/dagql"
	"github.com/dagger/dagger/engine/snapshots/config"
	"github.com/opencontainers/go-digest"
	"github.com/stretchr/testify/require"
)

type installedPreferenceServer struct {
	*persistedFamiliesTestQueryServer
	served     *SchemaBuilder
	current    dagql.ObjectResult[*Module]
	currentErr error
}

func (s *installedPreferenceServer) CurrentServedDeps(context.Context) (*SchemaBuilder, error) {
	return s.served, nil
}

func (s *installedPreferenceServer) CurrentModule(context.Context) (dagql.ObjectResult[*Module], error) {
	if s.currentErr != nil {
		return s.current, s.currentErr
	}
	if s.current.Self() == nil {
		return s.current, ErrNoCurrentModule
	}
	return s.current, nil
}
func installPreferenceScope(t *testing.T, srv *dagql.Server) {
	t.Helper()
	dagql.Fields[*Module]{dagql.NodeFunc("_implementationScoped", func(ctx context.Context, self dagql.ObjectResult[*Module], _ struct{}) (dagql.ObjectResult[*Module], error) {
		value, err := dagql.NewObjectResultForCurrentCall(ctx, srv, self.Self().Clone())
		if err != nil {
			return value, err
		}
		return value.WithContentDigest(ctx, digest.FromString("implementation:"+self.Self().Name()))
	})}.Install(srv)
}
func preferenceModule(t *testing.T, env *persistedFamiliesTestEnv, ctx context.Context, cache *dagql.Cache, srv *dagql.Server, field, name string, dependencies ...dagql.ObjectResult[*Module]) dagql.ObjectResult[*Module] {
	t.Helper()
	query, err := CurrentQuery(ctx)
	require.NoError(t, err)
	source := env.attach(t, ctx, cache, srv, field+"-source", &ModuleSource{Kind: ModuleSourceKindLocal, ModuleName: name, ModuleOriginalName: name, SourceRootSubpath: ".", Local: &LocalModuleSource{ContextDirectoryPath: "/" + field}}).(dagql.ObjectResult[*ModuleSource])
	mods := make([]Mod, len(dependencies))
	for i, dep := range dependencies {
		mods[i] = NewUserMod(dep)
	}
	module := &Module{NameField: name, OriginalName: name, Source: dagql.NonNull(source), Deps: NewSchemaBuilder(query, mods)}
	return env.attach(t, ctx, cache, srv, field, module).(dagql.ObjectResult[*Module])
}

func TestModDepsForCallInstalledPreference(t *testing.T) {
	for _, before := range []bool{true, false} {
		name := "import after installation"
		if before {
			name = "import before installation"
		}
		t.Run(name, func(t *testing.T) {
			a := newPersistedFamiliesTestEnv(t, "a")
			actx, ac, asrv := a.open(t)
			installPreferenceScope(t, asrv)
			amod := preferenceModule(t, a, actx, ac, asrv, "producer", "probe")
			scoped, err := ImplementationScopedModule(actx, amod)
			require.NoError(t, err)
			var bundle dagql.ValueBundle
			require.NoError(t, ac.WithExportedValues(actx, dagql.ValueSelection{Roots: []dagql.AnyResult{scoped}}, config.RefConfig{}, func(_ context.Context, v *dagql.ExportedValues) error { bundle = v.Bundle; return nil }))
			b := newPersistedFamiliesTestEnv(t, "b")
			ctx, cache, srv := b.open(t)
			installPreferenceScope(t, srv)
			query, err := CurrentQuery(ctx)
			require.NoError(t, err)
			facade := &installedPreferenceServer{persistedFamiliesTestQueryServer: query.Server.(*persistedFamiliesTestQueryServer)}
			query.Server = facade
			var mapping []dagql.ImportedValue
			if before {
				merged, err := cache.MergeValues(ctx, dagql.CloudCacheID, bundle)
				require.NoError(t, err)
				mapping = merged.Imported()
			}
			dep := preferenceModule(t, b, ctx, cache, srv, "consumer-dep", "dependency")
			installed := preferenceModule(t, b, ctx, cache, srv, "consumer", "probe", dep)
			facade.served = NewSchemaBuilder(query, []Mod{NewUserMod(installed), NewUserMod(dep)})
			if !before {
				merged, err := cache.MergeValues(ctx, dagql.CloudCacheID, bundle)
				require.NoError(t, err)
				mapping = merged.Imported()
			}
			recorded := mapping[0].ResultID
			candidates, err := query.installedSchemaModuleCandidates(ctx, cache)
			require.NoError(t, err)
			require.Len(t, candidates, 2, "direct modules and their transitive duplicates appear only once")
			installedID, err := cache.PersistedResultID(installed)
			require.NoError(t, err)
			require.Equal(t, installedID, candidates[0].ModuleResultID)
			loaded, err := cache.LoadResultByResultIDForSchema(ctx, b.session, srv, recorded, candidates)
			require.NoError(t, err)
			loadedID, err := cache.PersistedResultID(loaded)
			require.NoError(t, err)
			require.Equal(t, installedID, loadedID, "comparison must retain the operational Module")
			for _, position := range []string{"module", "receiver", "argument", "implicit", "ancestor"} {
				t.Run(position, func(t *testing.T) {
					ref := &dagql.ResultCallRef{ResultID: recorded}
					frame := &dagql.ResultCall{Kind: dagql.ResultCallKindField, Field: "report", Type: dagql.NewResultCallType(dagql.String("").Type())}
					arg := &dagql.ResultCallArg{Name: "module", Value: &dagql.ResultCallLiteral{Kind: dagql.ResultCallLiteralKindResultRef, ResultRef: ref}}
					switch position {
					case "module":
						frame.Module = &dagql.ResultCallModule{Name: "probe", ResultRef: ref}
					case "receiver":
						frame.Receiver = ref
					case "argument":
						frame.Args = []*dagql.ResultCallArg{arg}
					case "implicit":
						frame.ImplicitInputs = []*dagql.ResultCallArg{arg}
					case "ancestor":
						frame.Receiver = &dagql.ResultCallRef{Call: &dagql.ResultCall{Kind: dagql.ResultCallKindField, Field: "ancestor", Type: frame.Type, Args: []*dagql.ResultCallArg{arg}}}
					}
					recovered, err := query.ModDepsForCall(ctx, frame)
					require.NoError(t, err)
					found := false
					for _, mod := range recovered.Mods() {
						if mod.ModuleResult().Self() != nil {
							id, err := cache.PersistedResultID(mod.ModuleResult())
							require.NoError(t, err)
							if id == installedID {
								found = true
							}
						}
					}
					require.True(t, found)
					require.Equal(t, recorded, ref.ResultID, "schema recovery leaves the recorded frame exact")
				})
			}
		})
	}
}

func TestModDepsForCallInstalledPreferenceTraversal(t *testing.T) {
	env := newPersistedFamiliesTestEnv(t, "traversal")
	ctx, cache, srv := env.open(t)
	installPreferenceScope(t, srv)
	query, err := CurrentQuery(ctx)
	require.NoError(t, err)
	dependency := preferenceModule(t, env, ctx, cache, srv, "dependency", "dependency")
	first := preferenceModule(t, env, ctx, cache, srv, "first", "first", dependency)
	second := preferenceModule(t, env, ctx, cache, srv, "second", "second", dependency)
	facade := &installedPreferenceServer{persistedFamiliesTestQueryServer: query.Server.(*persistedFamiliesTestQueryServer), served: NewSchemaBuilder(query, []Mod{NewUserMod(first), NewUserMod(second), NewUserMod(first)})}
	query.Server = facade
	candidates, err := query.installedSchemaModuleCandidates(ctx, cache)
	require.NoError(t, err)
	require.Len(t, candidates, 3)
	for i, module := range []dagql.ObjectResult[*Module]{first, second, dependency} {
		id, err := cache.PersistedResultID(module)
		require.NoError(t, err)
		require.Equal(t, id, candidates[i].ModuleResultID)
		scoped, err := ImplementationScopedModule(ctx, module)
		require.NoError(t, err)
		scopedID, err := cache.PersistedResultID(scoped)
		require.NoError(t, err)
		require.Equal(t, scopedID, candidates[i].ScopedResultID)
	}
}

// A call that references no module doesn't resolve the session's installed
// modules; a call that references one does.
func TestModDepsForCallResolvesInstalledOnlyWhenNeeded(t *testing.T) {
	env := newPersistedFamiliesTestEnv(t, "only-when-needed")
	ctx, cache, srv := env.open(t)
	sentinel := errors.New("installed modules resolved")
	var resolved atomic.Int32
	dagql.Fields[*Module]{dagql.NodeFunc("_implementationScoped", func(context.Context, dagql.ObjectResult[*Module], struct{}) (dagql.ObjectResult[*Module], error) {
		resolved.Add(1)
		return dagql.ObjectResult[*Module]{}, sentinel
	})}.Install(srv)
	query, err := CurrentQuery(ctx)
	require.NoError(t, err)
	installed := preferenceModule(t, env, ctx, cache, srv, "installed", "installed")
	query.Server = &installedPreferenceServer{
		persistedFamiliesTestQueryServer: query.Server.(*persistedFamiliesTestQueryServer),
		served:                           NewSchemaBuilder(query, []Mod{NewUserMod(installed)}),
	}
	typ := dagql.NewResultCallType(dagql.String("").Type())

	_, err = query.ModDepsForCall(ctx, &dagql.ResultCall{Kind: dagql.ResultCallKindField, Field: "report", Type: typ})
	require.NoError(t, err)
	require.Zero(t, resolved.Load(), "a call without module references resolved the installed modules")

	id, err := cache.PersistedResultID(installed)
	require.NoError(t, err)
	_, err = query.ModDepsForCall(ctx, &dagql.ResultCall{
		Kind: dagql.ResultCallKindField, Field: "report", Type: typ,
		Module: &dagql.ResultCallModule{Name: "installed", ResultRef: &dagql.ResultCallRef{ResultID: id}},
	})
	require.ErrorContains(t, err, sentinel.Error())
	require.NotZero(t, resolved.Load())
}

func TestHostModuleReplacesForeignImport(t *testing.T) {
	a := newPersistedFamiliesTestEnv(t, "a")
	actx, ac, asrv := a.open(t)
	installPreferenceScope(t, asrv)
	scoped, err := ImplementationScopedModule(actx, preferenceModule(t, a, actx, ac, asrv, "producer", "probe"))
	require.NoError(t, err)
	var bundle dagql.ValueBundle
	require.NoError(t, ac.WithExportedValues(actx, dagql.ValueSelection{Roots: []dagql.AnyResult{scoped}}, config.RefConfig{}, func(_ context.Context, v *dagql.ExportedValues) error { bundle = v.Bundle; return nil }))

	b := newPersistedFamiliesTestEnv(t, "b")
	ctx, cache, srv := b.open(t)
	installPreferenceScope(t, srv)
	query, err := CurrentQuery(ctx)
	require.NoError(t, err)
	facade := &installedPreferenceServer{persistedFamiliesTestQueryServer: query.Server.(*persistedFamiliesTestQueryServer)}
	query.Server = facade
	installed := preferenceModule(t, b, ctx, cache, srv, "consumer", "probe")
	facade.served = NewSchemaBuilder(query, []Mod{NewUserMod(installed)})
	merged, err := cache.MergeValues(ctx, dagql.CloudCacheID, bundle)
	require.NoError(t, err)
	loaded, err := cache.LoadResultByResultID(ctx, b.session, srv, merged.Imported()[0].ResultID)
	require.NoError(t, err)
	imported, ok := loaded.(dagql.ObjectResult[*Module])
	require.True(t, ok)
	_, err = imported.Self().Source.Value.Self().LocalContextDirectoryPath()
	require.ErrorIs(t, err, ErrForeignModuleContext, "the producer's copy keeps a source this engine cannot read")

	same, err := query.HostModule(ctx, installed)
	require.NoError(t, err)
	installedID, err := cache.PersistedResultID(installed)
	require.NoError(t, err)
	sameID, err := cache.PersistedResultID(same)
	require.NoError(t, err)
	require.Equal(t, installedID, sameID, "a module with a readable source is its own host module")

	own, err := query.HostModule(ctx, imported)
	require.NoError(t, err)
	ownID, err := cache.PersistedResultID(own)
	require.NoError(t, err)
	require.Equal(t, installedID, ownID)
	path, err := own.Self().Source.Value.Self().LocalContextDirectoryPath()
	require.NoError(t, err)
	require.Equal(t, "/consumer", path)
}

func TestHostModuleRefusesForeignImportWithoutInstalledCopy(t *testing.T) {
	a := newPersistedFamiliesTestEnv(t, "a")
	actx, ac, asrv := a.open(t)
	installPreferenceScope(t, asrv)
	scoped, err := ImplementationScopedModule(actx, preferenceModule(t, a, actx, ac, asrv, "producer", "probe"))
	require.NoError(t, err)
	var bundle dagql.ValueBundle
	require.NoError(t, ac.WithExportedValues(actx, dagql.ValueSelection{Roots: []dagql.AnyResult{scoped}}, config.RefConfig{}, func(_ context.Context, v *dagql.ExportedValues) error { bundle = v.Bundle; return nil }))

	b := newPersistedFamiliesTestEnv(t, "b")
	ctx, cache, srv := b.open(t)
	installPreferenceScope(t, srv)
	query, err := CurrentQuery(ctx)
	require.NoError(t, err)
	facade := &installedPreferenceServer{persistedFamiliesTestQueryServer: query.Server.(*persistedFamiliesTestQueryServer)}
	query.Server = facade
	facade.served = NewSchemaBuilder(query, nil)
	merged, err := cache.MergeValues(ctx, dagql.CloudCacheID, bundle)
	require.NoError(t, err)
	loaded, err := cache.LoadResultByResultID(ctx, b.session, srv, merged.Imported()[0].ResultID)
	require.NoError(t, err)
	imported, ok := loaded.(dagql.ObjectResult[*Module])
	require.True(t, ok)

	_, err = query.HostModule(ctx, imported)
	require.ErrorIs(t, err, ErrForeignModuleContext)
	require.ErrorContains(t, err, `module "probe" is neither run nor installed by this client`)
}

func TestHostModuleUsesTheModuleTheClientRunsAs(t *testing.T) {
	a := newPersistedFamiliesTestEnv(t, "a")
	actx, ac, asrv := a.open(t)
	installPreferenceScope(t, asrv)
	scoped, err := ImplementationScopedModule(actx, preferenceModule(t, a, actx, ac, asrv, "producer", "probe"))
	require.NoError(t, err)
	var bundle dagql.ValueBundle
	require.NoError(t, ac.WithExportedValues(actx, dagql.ValueSelection{Roots: []dagql.AnyResult{scoped}}, config.RefConfig{}, func(_ context.Context, v *dagql.ExportedValues) error { bundle = v.Bundle; return nil }))

	b := newPersistedFamiliesTestEnv(t, "b")
	ctx, cache, srv := b.open(t)
	installPreferenceScope(t, srv)
	query, err := CurrentQuery(ctx)
	require.NoError(t, err)
	facade := &installedPreferenceServer{persistedFamiliesTestQueryServer: query.Server.(*persistedFamiliesTestQueryServer)}
	query.Server = facade
	facade.served = NewSchemaBuilder(query, nil)
	facade.current = preferenceModule(t, b, ctx, cache, srv, "consumer", "probe")
	merged, err := cache.MergeValues(ctx, dagql.CloudCacheID, bundle)
	require.NoError(t, err)
	loaded, err := cache.LoadResultByResultID(ctx, b.session, srv, merged.Imported()[0].ResultID)
	require.NoError(t, err)
	imported, ok := loaded.(dagql.ObjectResult[*Module])
	require.True(t, ok)

	own, err := query.HostModule(ctx, imported)
	require.NoError(t, err, "a client that runs as the module reads it without having installed it")
	currentID, err := cache.PersistedResultID(facade.current)
	require.NoError(t, err)
	ownID, err := cache.PersistedResultID(own)
	require.NoError(t, err)
	require.Equal(t, currentID, ownID)

	facade.current = preferenceModule(t, b, ctx, cache, srv, "other", "another")
	_, err = query.HostModule(ctx, imported)
	require.ErrorIs(t, err, ErrForeignModuleContext, "a different module the client runs as does not stand in")

	lookupFailed := errors.New("current module lookup failed")
	facade.currentErr = lookupFailed
	_, err = query.HostModule(ctx, imported)
	require.ErrorIs(t, err, lookupFailed, "a failing current module lookup is reported, not taken for a non-module client")
}
