package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func addForTest(root, module string, names []string, opts map[string]string) error {
	files, err := planAdd(root, module, names, opts)
	if err != nil {
		return err
	}
	return create(root, files)
}

func TestRequireAccessAndNeverOverwrite(t *testing.T) {
	root := t.TempDir()
	for _, name := range []string{"GetRole", "Factory", "NewFactory", "Close", "NodeFlags", "NodeServerKey", "NodeClient", "NodeServer", "ApplicationVersion", "Register", "RegisterLocal", "ServeNodes", "Gateway"} {
		if err := addForTest(root, "test", []string{name}, nil); err == nil {
			t.Fatalf("created a conflicting service named %s", name)
		}
	}
	if err := addForTest(root, "test", []string{"Notes"}, nil); err != nil {
		t.Fatal(err)
	}
	for _, args := range []map[string]string{nil, {"roles": "user,,"}, {"roles": "user,user"}, {"roles": "bad role"}, {"roles": "user", "public": "true"}, {"guard": "Unknown"}, {"guard": "Auth", "public": "true"}, {"public": "true", "stream": "bad"}} {
		if err := addForTest(root, "test", []string{"Notes", "Echo"}, args); err == nil {
			t.Fatal(args)
		}
	}
	if err := addForTest(root, "test", []string{"Notes", "Echo"}, map[string]string{"public": "true"}); err != nil {
		t.Fatal(err)
	}
	before := read(t, root, "contracts/notes_echo.go")
	if err := addForTest(root, "test", []string{"Notes", "Echo"}, map[string]string{"public": "true"}); err == nil {
		t.Fatal("duplicate method accepted")
	}
	if read(t, root, "contracts/notes_echo.go") != before {
		t.Fatal("overwrote contract")
	}
	if err := run([]string{"service", "../Notes"}); err == nil {
		t.Fatal("invalid service name")
	}
}

func read(t *testing.T, root, name string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(root, name))
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func TestScaffoldAndInvoke(t *testing.T) {
	if testing.Short() {
		t.Skip("builds an isolated consumer module")
	}
	framework, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(t.TempDir(), "project")
	if err := run([]string{"new", root, "--module", "example.org/project", "--framework", framework, "--go-only"}); err != nil {
		t.Fatal(err)
	}
	checkServerKey(t, root)
	if !strings.HasPrefix(read(t, root, ".gitignore"), ".seagull/\n") {
		t.Fatal("private signing key is not excluded from version control")
	}
	t.Chdir(root)
	t.Run("package diagnostic", func(t *testing.T) {
		const broken = "internal/service/broken.go"
		if err := os.WriteFile(broken, []byte("package service\nvar _ = missingImplementation\n"), 0600); err != nil {
			t.Fatal(err)
		}
		defer os.Remove(broken)
		data, err := exec.CommandContext(t.Context(), "go", "tool", "seagull", "check").CombinedOutput()
		diagnostic := string(data)
		if err == nil || !strings.Contains(diagnostic, "broken.go:2:") ||
			!strings.Contains(diagnostic, "missingImplementation") || !strings.Contains(diagnostic, "Go errors") ||
			strings.Contains(diagnostic, "<nil>") {
			t.Fatalf("expected source position and package diagnostic, got %v\n%s", err, diagnostic)
		}
	})
	for _, args := range [][]string{{"module", "notes"}, {"client", "bot", "--lang", "go"}} {
		if err := run(args); err != nil {
			t.Fatal(err)
		}
	}
	// A conflict must not leave the command in a state where retrying the
	// exact same arguments fails because it has already created its inputs.
	checkRetry := func(args []string, target string, added ...string) {
		t.Helper()
		const rules = "seagull/clients.json"
		original, policy := read(t, root, target), read(t, root, rules)
		edited := original + "\n// handwritten\n"
		if err := os.WriteFile(target, []byte(edited), 0644); err != nil {
			t.Fatal(err)
		}
		if err := run(args); err == nil {
			t.Fatal("ignored output conflict", args)
		}
		if read(t, root, target) != edited || read(t, root, rules) != policy {
			t.Fatal("changed user data or client policy", args)
		}
		for _, path := range added {
			if _, err := os.Lstat(path); !os.IsNotExist(err) {
				t.Fatal("left partial source", path, err)
			}
		}
		if err := os.WriteFile(target, []byte(original), 0644); err != nil {
			t.Fatal(err)
		}
		if err := run(args); err != nil {
			t.Fatal("retry", args, err)
		}
	}
	checkRetry([]string{"service", "Notes", "--clients", "native,bot"}, "internal/generated/server/application_gen.go", "internal/service/notes.go")
	checkRetry([]string{"contract", "Notes", "Echo", "--public", "--clients", "native,bot"}, "internal/generated/server/services_gen.go", "internal/service/notes_echo.go", "contracts/notes_echo.go")
	for _, args := range [][]string{
		{"clients", "Notes.Echo", "--clients", "inherit"},
		{"contract", "Notes", "Mirror", "--public", "--stream", "duplex", "--clients", "native"},
		{"contract", "Notes", "Upload", "--public", "--stream", "input"},
		{"contract", "Notes", "Edit", "--roles", "editor,admin"},
	} {
		if err := run(args); err != nil {
			t.Fatal(err)
		}
	}
	for _, params := range [][]string{{"--roles", "*"}, {"--roles", "admin,admin"}, {"--public", "--roles", "member"}} {
		if err := run(append([]string{"contract", "Notes", "Ambiguous"}, params...)); err == nil {
			t.Fatal("invalid policy accepted", params)
		}
	}
	if !strings.Contains(read(t, root, "internal/generated/server/services_gen.go"), `reg.RequireRoles("Notes.Edit", "editor", "admin")`) {
		t.Fatal("missing role check")
	}
	source := read(t, root, "internal/server/server_test.go")
	source = strings.Replace(source, "import (", "import (\n \"example.org/project/contracts\"\n api \"example.org/project/internal/generated/clients/native\"\n \"io\"\n", 1)
	source = strings.TrimSuffix(strings.TrimSpace(source), "}") + `
 typed:=api.New(c)
 if typed.GetRole()!="guest"{t.Fatal("unexpected initial role")}
 if err:=typed.Notes().Edit(&contracts.NotesEditRequest{},&contracts.NotesEditResponse{});err==nil{t.Fatal("guest changed a note")}
 var reply contracts.NotesEchoResponse
 if err:=typed.Notes().Echo(&contracts.NotesEchoRequest{Value:"Hello"},&reply);err!=nil||reply.Value!="Hello"{t.Fatal(err,reply)}
 st,err:=typed.Notes().Mirror(t.Context(),&contracts.NotesMirrorRequest{Value:"done"});if err!=nil{t.Fatal(err)}
 defer st.Close()
 if _,err=st.Write([]byte("abc"));err!=nil{t.Fatal(err)}
 if err=st.CloseWrite();err!=nil{t.Fatal(err)}
 got,err:=io.ReadAll(st);if err!=nil||string(got)!="abc"{t.Fatal(err,string(got))}
 response,err:=st.Result();if err!=nil||response.Value!="done"{t.Fatal(err,response)}
 up,err:=typed.Notes().Upload(t.Context(),&contracts.NotesUploadRequest{Value:"received"});if err!=nil{t.Fatal(err)}
 defer up.Close()
 if _,err=up.Write([]byte("abc"));err!=nil{t.Fatal(err)}
 result,err:=up.Result();if err!=nil||result.Value!="received"{t.Fatal(err,result)}
 }`
	if err := os.WriteFile("internal/server/server_test.go", []byte(source), 0644); err != nil {
		t.Fatal(err)
	}
	original := read(t, root, "internal/generated/server/services_gen.go")
	if err := run([]string{"check"}); err != nil {
		t.Fatal(err)
	}
	if read(t, root, "internal/generated/server/services_gen.go") != original {
		t.Fatal("generation is not deterministic")
	}
	if !strings.Contains(read(t, root, "internal/modules/notes/notes.go"), "func New() *Module") {
		t.Fatal("missing constructor")
	}
	if _, err := os.Stat("clients/apps"); !os.IsNotExist(err) {
		t.Fatal("unexpected UI", err)
	}
	bot := "internal/generated/clients/bot/api_gen.go"
	native := "internal/generated/clients/native/api_gen.go"
	if !strings.Contains(read(t, root, native), "func (s NotesClient) Mirror(") || strings.Contains(read(t, root, bot), "Mirror") {
		t.Fatal("client method override")
	}
	if err := run([]string{"clients", "Notes.Mirror", "--clients", "inherit"}); err != nil || !strings.Contains(read(t, root, bot), "Mirror") {
		t.Fatal("inherit", err)
	}
	if err := run([]string{"clients", "Notes", "--clients", "native"}); err != nil || strings.Contains(read(t, root, bot), "Notes") {
		t.Fatal("service rule", err)
	}
	if err := run([]string{"clients", "Notes.Echo", "--clients", "none"}); err != nil || strings.Contains(read(t, root, native), "Echo") || !strings.Contains(read(t, root, "internal/generated/server/services_gen.go"), "Notes.Echo") {
		t.Fatal("none should keep server binding", err)
	}
	for _, args := range [][]string{{"clients", "Notes", "--clients", "unknown"}, {"clients", "Notes.Missing", "--clients", "bot"}, {"client", "bad", "--lang", "missing"}} {
		before := read(t, root, "seagull/clients.json")
		if err := run(args); err == nil || read(t, root, "seagull/clients.json") != before {
			t.Fatal("invalid policy", args)
		}
	}
	if err := run([]string{"clients", "Notes.Echo", "--clients", "bot"}); err != nil {
		t.Fatal(err)
	}
	before := read(t, root, native)
	const manual = "internal/generated/clients/bot/README.md"
	if err := os.WriteFile(manual, []byte("manual"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"client", "bot", "--remove"}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(bot); !os.IsNotExist(err) {
		t.Fatal("obsolete client retained", err)
	}
	if read(t, root, manual) != "manual" || read(t, root, native) != before || strings.Contains(read(t, root, native), "Echo") {
		t.Fatal("removed client changed a neighbour or enabled method inheritance")
	}
	if err := run([]string{"client", "bot", "--remove"}); err == nil {
		t.Fatal("removed unknown client")
	}
	if err := run([]string{"client", "native", "--remove", "--lang", "go"}); err == nil {
		t.Fatal("mixed add/remove flags")
	}
	if err := run([]string{"clients", "Notes.Echo", "--clients", "inherit"}); err != nil {
		t.Fatal(err)
	}
	if err := run([]string{"check"}); err != nil {
		t.Fatal("remaining client is not usable", err)
	}

}

func TestRollbackPreservesConcurrentEdits(t *testing.T) {
	root := t.TempDir()
	files := map[string]string{"edited.txt": "initial", "ours.txt": "unchanged"}
	if err := create(root, files); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "edited.txt")
	if err := os.WriteFile(path, []byte("external change"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := replaceFile(path, []byte("initial"), []byte("restored")); err == nil {
		t.Fatal("replaced concurrently edited file")
	}
	if err := removeCreated(root, files); err == nil {
		t.Fatal("ignored external change")
	}
	if read(t, root, "edited.txt") != "external change" {
		t.Fatal("lost external change")
	}
	if _, err := os.Stat(filepath.Join(root, "ours.txt")); !os.IsNotExist(err) {
		t.Fatal("did not remove unchanged source")
	}
}
