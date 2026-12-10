package main

import (
	"path/filepath"
	"testing"

	"golang.org/x/sys/windows"
)

func TestDowngradeRecoveryUsesPrivateACL(t *testing.T) {
	source, destination := downgradeTestPaths(t)
	writeDowngradeFixture(t, source)
	if _, err := stageDowngrade(source, destination); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{destination, filepath.Join(destination, "recovery", "originals", "N2WQ.yaml")} {
		descriptor, err := windows.GetNamedSecurityInfo(path, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION)
		if err != nil {
			t.Fatal(err)
		}
		acl, _, err := descriptor.DACL()
		if err != nil || acl == nil || acl.AceCount != 1 {
			t.Fatalf("expected only owner access at %q: %v, %v", path, acl, err)
		}
		control, _, err := descriptor.Control()
		if err != nil || (path == destination && control&windows.SE_DACL_PROTECTED == 0) {
			t.Fatalf("private root ACL lost protection at %q: %v", path, err)
		}
	}
}
