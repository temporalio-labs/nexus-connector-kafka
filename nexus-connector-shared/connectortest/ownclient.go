package connectortest

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// forbidden are the calls that make a Temporal client, a payload codec or a data converter, and
// the packages that reach Temporal's API directly: each would send payloads around the runner's
// codec. The runner makes the one client a program uses.
var forbidden = map[string][]string{
	"go.temporal.io/sdk/client":             {"Dial", "DialContext", "NewClient", "NewLazyClient", "NewClientFromExisting", "NewClientFromExistingWithContext"},
	"go.temporal.io/sdk/converter":          {"NewCodecDataConverter", "NewRemotePayloadCodec", "NewRemoteDataConverter", "NewCompositeDataConverter"},
	"go.temporal.io/api/workflowservice/v1": nil, // any use: the raw API skips the data converter
	"go.temporal.io/sdk/contrib/envconfig":  nil, // Temporal's settings are the runner's
}

// requireNoTemporalClientOfItsOwn fails the test if conn's code makes a Temporal client, codec or
// data converter, or calls Temporal's API directly: the runner encrypts only what goes through its
// own client, so anything else could reach Temporal unencrypted. Its code is conn's package and
// every package of the same module it imports, apart from the shared code, the generated clients
// and the caller package (which runs in callers' workers, with their client).
func requireNoTemporalClientOfItsOwn(t *testing.T, conn any) {
	t.Helper()
	typ := reflect.TypeOf(conn)
	if typ.Kind() == reflect.Pointer {
		typ = typ.Elem()
	}
	pkg := typ.PkgPath()
	if strings.Contains(pkg, "/nexus-connector-shared/") {
		t.Log("the connector is the shared code's own test connector, which may use the runner's client: not checked")
		return
	}
	module, err := exec.Command("go", "list", "-m").Output()
	require.NoError(t, err)
	out, err := exec.Command("go", "list", "-deps", "-f",
		`{{if and .Module (eq .Module.Path "`+strings.TrimSpace(string(module))+`")}}{{.ImportPath}}|{{.Dir}}|{{join .GoFiles ","}}{{end}}`, pkg).CombinedOutput()
	require.NoError(t, err, "go list: %s", out)
	var found []string
	for _, line := range strings.Fields(string(out)) {
		parts := strings.SplitN(line, "|", 3)
		importPath, dir := parts[0], parts[1]
		if strings.Contains(importPath, "/nexus-connector-shared/") || strings.Contains(importPath, "/clients/") || strings.HasSuffix(importPath, "caller") {
			continue
		}
		for _, file := range strings.Split(parts[2], ",") {
			if file != "" {
				found = append(found, ownClientUses(t, filepath.Join(dir, file))...)
			}
		}
	}
	require.Empty(t, found, "the connector reaches Temporal around the runner, so payloads could go unencrypted: "+
		"use only what the runner gives it (the worker.Registry, sendToNexus)")
}

// ownClientUses is each forbidden import or call in the file at path.
func ownClientUses(t *testing.T, path string) []string {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, path, nil, 0)
	require.NoError(t, err)
	names := map[string]string{} // local name -> import path, for the packages with forbidden calls
	var found []string
	for _, imp := range f.Imports {
		p, _ := strconv.Unquote(imp.Path.Value)
		calls, ok := forbidden[p]
		if !ok {
			continue
		}
		if calls == nil {
			found = append(found, fset.Position(imp.Pos()).String()+": imports "+p)
			continue
		}
		name := p[strings.LastIndex(p, "/")+1:]
		if imp.Name != nil {
			name = imp.Name.Name
		}
		names[name] = p
	}
	ast.Inspect(f, func(n ast.Node) bool {
		sel, ok := n.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		x, ok := sel.X.(*ast.Ident)
		if !ok || names[x.Name] == "" {
			return true
		}
		for _, call := range forbidden[names[x.Name]] {
			if sel.Sel.Name == call {
				found = append(found, fset.Position(sel.Pos()).String()+": "+x.Name+"."+call)
			}
		}
		return true
	})
	return found
}
