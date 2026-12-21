package schema

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dagger/dagger/core"
	"github.com/dagger/dagger/dagql"
	"github.com/dagger/dagger/engine"
)

// foreignCurrentModuleAttach retains self as the result of a field call, so the
// engine can persist and export it as it does a loaded module's values.
func foreignCurrentModuleAttach(t *testing.T, e *transferTestEngine, ctx context.Context, field string, self dagql.Typed) dagql.AnyResult {
	t.Helper()
	frame := &dagql.ResultCall{Kind: dagql.ResultCallKindField, Field: field, Type: dagql.NewResultCallType(self.Type())}
	md, err := engine.ClientMetadataFromContext(ctx)
	require.NoError(t, err)
	res, err := e.cache.GetOrInitCall(ctx, md.SessionID, e.dag, &dagql.CallRequest{ResultCall: frame, IsPersistable: true}, func(context.Context) (dagql.AnyResult, error) {
		objType, ok := e.dag.ObjectType(self.Type().Name())
		if !ok {
			return nil, fmt.Errorf("no installed class for %q", self.Type().Name())
		}
		valRes, err := dagql.NewResultForCall(self, frame)
		if err != nil {
			return nil, err
		}
		return objType.New(valRes)
	})
	require.NoError(t, err)
	return res
}

// foreignCurrentModuleLoad is a module "app" whose source, app/ with policy.py
// holding policy, sits in a context with a local dependency "dep" at dep/, as a
// loader on host path contextPath would record it.
func foreignCurrentModuleLoad(t *testing.T, e *transferTestEngine, ctx context.Context, contextPath, policy string) dagql.ObjectResult[*core.Module] {
	t.Helper()
	var dir dagql.ObjectResult[*core.Directory]
	require.NoError(t, e.dag.Select(ctx, e.dag.Root(), &dir,
		dagql.Selector{Field: "directory"},
		dagql.Selector{Field: "withNewFile", Args: []dagql.NamedInput{
			{Name: "path", Value: dagql.NewString("app/policy.py")},
			{Name: "contents", Value: dagql.NewString(policy)},
		}},
		dagql.Selector{Field: "withNewFile", Args: []dagql.NamedInput{
			{Name: "path", Value: dagql.NewString("dep/main.py")},
			{Name: "contents", Value: dagql.NewString("DEP = 1\n")},
		}}))
	local := func() *core.LocalModuleSource { return &core.LocalModuleSource{ContextDirectoryPath: contextPath} }
	dep := foreignCurrentModuleAttach(t, e, ctx, contextPath+"-dep-source", &core.ModuleSource{
		Kind: core.ModuleSourceKindLocal, Local: local(), ContextDirectory: dir, EngineVersion: engine.Version,
		ModuleName: "dep", ModuleOriginalName: "dep", SourceRootSubpath: "dep",
	}).(dagql.ObjectResult[*core.ModuleSource])
	src := foreignCurrentModuleAttach(t, e, ctx, contextPath+"-app-source", &core.ModuleSource{
		Kind: core.ModuleSourceKindLocal, Local: local(), ContextDirectory: dir, EngineVersion: engine.Version,
		ModuleName: "app", ModuleOriginalName: "app", SourceRootSubpath: "app",
		Dependencies: dagql.ObjectResultArray[*core.ModuleSource]{dep},
	}).(dagql.ObjectResult[*core.ModuleSource])
	query, err := core.CurrentQuery(ctx)
	require.NoError(t, err)
	return foreignCurrentModuleAttach(t, e, ctx, contextPath+"-app", &core.Module{
		NameField: "app", OriginalName: "app", Source: dagql.NonNull(src), Deps: core.NewSchemaBuilder(query, nil),
	}).(dagql.ObjectResult[*core.Module])
}

// A current module keyed on the implementation-scoped copy that another
// engine loaded reads its source through this client's own installed copy:
// the copy's local source is foreign here, and building its dependency config
// from it would fail. An installed module of the same name whose source holds
// other content is a different module and does not stand in.
func TestCurrentModuleSourceOfForeignImport(t *testing.T) {
	for _, tc := range []struct {
		name            string
		installedPolicy string
		wantErr         error
	}{
		{name: "same module installed", installedPolicy: "POLICY = 1\n"},
		{name: "different module of the same name installed", installedPolicy: "POLICY = 2\n", wantErr: core.ErrForeignModuleContext},
	} {
		t.Run(tc.name, func(t *testing.T) {
			salt := transferTestSalt(t)
			a := newTransferTestEngine(t, salt)
			actx := a.session(t, "producer")
			scoped, err := core.ImplementationScopedModule(actx, foreignCurrentModuleLoad(t, a, actx, "/producer", "POLICY = 1\n"))
			require.NoError(t, err)
			bundle := a.export(t, actx, scoped)

			b := newTransferTestEngine(t, salt)
			bctx := b.session(t, "consumer")
			b.srv.deps = b.srv.deps.Append(core.NewUserMod(foreignCurrentModuleLoad(t, b, bctx, "/consumer", tc.installedPolicy)))
			merged, err := b.cache.MergeValues(bctx, dagql.CloudCacheID, bundle)
			require.NoError(t, err)
			md, err := engine.ClientMetadataFromContext(bctx)
			require.NoError(t, err)
			loaded, err := b.cache.LoadResultByResultID(bctx, md.SessionID, b.dag, merged.Imported()[0].ResultID)
			require.NoError(t, err)
			imported, ok := loaded.(dagql.ObjectResult[*core.Module])
			require.True(t, ok)
			_, err = imported.Self().Source.Value.Self().LocalContextDirectoryPath()
			require.ErrorIs(t, err, core.ErrForeignModuleContext)

			curMod := foreignCurrentModuleAttach(t, b, bctx, "currentModuleOfImport", &core.CurrentModule{Module: imported}).(dagql.ObjectResult[*core.CurrentModule])
			var contents string
			err = b.dag.Select(bctx, curMod, &contents,
				dagql.Selector{Field: "source"},
				dagql.Selector{Field: "file", Args: []dagql.NamedInput{{Name: "path", Value: dagql.NewString("policy.py")}}},
				dagql.Selector{Field: "contents"},
			)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, "POLICY = 1\n", contents)
		})
	}
}
