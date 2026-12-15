package main

import (
	"os"
	"syscall"
)

// Lstat can identify Windows junctions and other reparse tags as directories.
func reparsePoint(info os.FileInfo) bool {
	raw, ok := info.Sys().(*syscall.Win32FileAttributeData)
	return !ok || raw.FileAttributes&syscall.FILE_ATTRIBUTE_REPARSE_POINT != 0
}
