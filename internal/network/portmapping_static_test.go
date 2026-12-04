package network_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// TestM16NoStockNATManager enforces the Milestone 16 invariant that the daemon
// never installs libp2p's built-in NAT manager; the unified portmapping
// supervisor must be the only mapping authority. AST call-expression scanning
// ignores comments and string literals, so the mandatory "do not add" comment
// in relay.go is allowed.
func TestM16NoStockNATManager(t *testing.T) {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime.Caller failed")
	}
	repoRoot := filepath.Clean(filepath.Join(filepath.Dir(file), "..", ".."))
	scanDirs := []string{
		filepath.Join(repoRoot, "internal", "network"),
		filepath.Join(repoRoot, "internal", "control"),
		filepath.Join(repoRoot, "pkg", "node"),
	}
	fset := token.NewFileSet()
	checked := 0
	for _, dir := range scanDirs {
		entries, err := os.ReadDir(dir)
		if err != nil {
			t.Fatalf("read dir %s: %v", dir, err)
		}
		for _, entry := range entries {
			if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") {
				continue
			}
			path := filepath.Join(dir, entry.Name())
			parsed, err := parser.ParseFile(fset, path, nil, parser.ParseComments)
			if err != nil {
				t.Fatalf("parse %s: %v", path, err)
			}
			checked++
			ast.Inspect(parsed, func(node ast.Node) bool {
				call, ok := node.(*ast.CallExpr)
				if !ok {
					return true
				}
				sel, ok := call.Fun.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				ident, ok := sel.X.(*ast.Ident)
				if !ok || ident.Name != "libp2p" {
					return true
				}
				switch sel.Sel.Name {
				case "NATPortMap", "NATManager":
					t.Fatalf("%s:%d calls libp2p.%s; the unified portmapping supervisor must own all mappings",
						path, fset.Position(call.Pos()).Line, sel.Sel.Name)
				}
				return true
			})
		}
	}
	if checked == 0 {
		t.Fatal("no Go files scanned")
	}
}
