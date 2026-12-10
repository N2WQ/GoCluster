package main

import (
	"os"
	"syscall"
	"unsafe"

	"golang.org/x/sys/windows"
)

func isStageLink(info os.FileInfo) bool {
	file, ok := info.Sys().(*syscall.Win32FileAttributeData)
	return !ok || file.FileAttributes&syscall.FILE_ATTRIBUTE_REPARSE_POINT != 0
}

func createPrivateStage(path string) error {
	user, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		return err
	}
	// A protected ACL restricts the staging tree from the moment it is
	// created. Its profile and recovery files inherit the same access.
	descriptor, err := windows.SecurityDescriptorFromString("D:P(A;OICI;FA;;;" + user.User.Sid.String() + ")")
	if err != nil {
		return err
	}
	attributes := windows.SecurityAttributes{SecurityDescriptor: descriptor}
	attributes.Length = uint32(unsafe.Sizeof(attributes))
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return err
	}
	return windows.CreateDirectory(name, &attributes)
}

func publishStage(source, destination string) error {
	from, err := windows.UTF16PtrFromString(source)
	if err != nil {
		return err
	}
	to, err := windows.UTF16PtrFromString(destination)
	if err != nil {
		return err
	}
	return windows.MoveFileEx(from, to, windows.MOVEFILE_WRITE_THROUGH)
}

// Files are synced before publication. The same-volume write-through move
// owns completion of the directory move on Windows.
func syncStageDirectory(*os.Root, string) error { return nil }
