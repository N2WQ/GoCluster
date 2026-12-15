package main

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"
)

type member struct {
	name, source, digest string
	mode                 fs.FileMode
	size                 int64
}

func (o options) members(files []item) []member {
	entries := make([]member, 1, len(files)+1)
	entries[0] = member{name: o.root + "/", mode: fs.ModeDir | 0755}
	for i := range files {
		f := &files[i]
		m := member{name: o.root + "/" + f.Path, source: f.Path, digest: f.Sha256, mode: 0644, size: f.size}
		if f.Kind == "directory" {
			m.mode = fs.ModeDir | 0755
			m.name += "/"
		} else if f.Path == "gocluster" {
			m.mode = 0755
		}
		entries = append(entries, m)
	}
	return entries
}

func (o options) archive(root *os.Root, files []item) (err error) {
	// Never reuse a file left by a previous attempt. Only this invocation's
	// unpublished candidate can be discarded on write or readback failure.
	out, err := os.OpenFile(o.out, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600) // #nosec G304 -- validated private path.
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, os.Remove(o.out))
		}
	}()
	entries := o.members(files)
	written := sha256.New()
	err = errors.Join(writeArchive(root, io.MultiWriter(out, written), entries, o.windows()), out.Close())
	if err != nil {
		return err
	}
	file, err := os.Open(o.out) // #nosec G304 -- re-open only the private file just created.
	if err != nil {
		return err
	}
	if err = checkArchiveDigest(file, written.Sum(nil)); err == nil {
		err = verify(file, entries, o.windows())
	}
	return errors.Join(err, file.Close())
}

// Include framing bytes that logical readers can ignore, such as ZIP local
// names. A section reader keeps the file offset at zero for TAR verification.
func checkArchiveDigest(file *os.File, expected []byte) error {
	const limit = maxBytes + 64<<20
	h := sha256.New()
	n, err := io.Copy(h, io.NewSectionReader(file, 0, limit+1))
	if err != nil {
		return err
	}
	if n > limit || !bytes.Equal(h.Sum(nil), expected) {
		return errors.New("archive bytes changed after writing")
	}
	return nil
}

func writeArchive(root *os.Root, out io.Writer, entries []member, windows bool) (err error) {
	var zw *zip.Writer
	var tw *tar.Writer
	if windows {
		zw = zip.NewWriter(out)
		defer func() { err = errors.Join(err, zw.Close()) }()
	} else {
		gz := gzip.NewWriter(out)
		tw = tar.NewWriter(gz)
		defer func() { err = errors.Join(err, tw.Close(), gz.Close()) }()
	}
	for i := range entries {
		m := &entries[i]
		var writer io.Writer
		if windows {
			h := &zip.FileHeader{Name: m.name, Method: zip.Deflate, Modified: time.Date(1980, 1, 1, 0, 0, 0, 0, time.UTC)}
			h.SetMode(m.mode)
			writer, err = zw.CreateHeader(h)
		} else {
			h := &tar.Header{Name: m.name, Typeflag: tar.TypeReg, Mode: int64(m.mode.Perm()), Size: m.size, Format: tar.FormatUSTAR}
			if m.mode.IsDir() {
				h.Typeflag = tar.TypeDir
			}
			err = tw.WriteHeader(h)
			writer = tw
		}
		if err != nil {
			return err
		}
		if m.mode.IsDir() {
			continue
		}
		file, openErr := root.Open(filepath.FromSlash(m.source))
		if openErr != nil {
			return openErr
		}
		err = errors.Join(m.copyChecked(writer, file), file.Close())
		if err != nil {
			return err
		}
	}
	return nil
}

// Use the independently supplied size and SHA-256 on both passes. One
// additional byte distinguishes an overlong stream from exact completion.
func (m *member) copyChecked(dst io.Writer, src io.Reader) error {
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(h, dst), io.LimitReader(src, m.size+1))
	if err != nil {
		return err
	}
	if n != m.size || !strings.EqualFold(hex.EncodeToString(h.Sum(nil)), m.digest) {
		return fmt.Errorf("size or SHA-256 mismatch: %s", m.name)
	}
	return nil
}

func verify(file *os.File, entries []member, windows bool) error {
	stat, err := file.Stat()
	if err != nil {
		return err
	}
	if stat.Size() > maxBytes+64<<20 {
		return errors.New("archive exceeds capacity")
	}
	if windows {
		zr, zipErr := zip.NewReader(file, stat.Size())
		if zipErr != nil {
			return zipErr
		}
		return verifyZip(zr, entries)
	}
	return verifyTar(file, entries)
}

// Compare in canonical order. A duplicate, alias, omission or unexpected
// member cannot hide behind an entry with the same normalized path.
func verifyZip(zr *zip.Reader, entries []member) error {
	if len(zr.File) != len(entries) {
		return errors.New("wrong ZIP member count")
	}
	for i, f := range zr.File {
		m := &entries[i]
		if f.Name != m.name || f.Mode() != m.mode || f.UncompressedSize64 != uint64(m.size) {
			return fmt.Errorf("unexpected ZIP entry for %s", m.name)
		}
		if m.mode.IsDir() {
			if f.CompressedSize64 != 0 {
				return errors.New("nonempty ZIP directory")
			}
			continue
		}
		reader, err := f.Open()
		if err != nil {
			return err
		}
		if err = errors.Join(m.copyChecked(io.Discard, reader), reader.Close()); err != nil {
			return err
		}
	}
	return nil
}

func verifyTar(file io.Reader, entries []member) (err error) {
	gz, err := gzip.NewReader(file)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, gz.Close()) }()
	tr := tar.NewReader(gz)
	for i := range entries {
		h, nextErr := tr.Next()
		if nextErr != nil {
			return fmt.Errorf("missing TAR entry: %w", nextErr)
		}
		m := &entries[i]
		kind := byte(tar.TypeReg)
		if m.mode.IsDir() {
			kind = tar.TypeDir
		}
		if h.Name != m.name || h.Typeflag != kind || h.Mode != int64(m.mode.Perm()) || h.Size != m.size || h.Format != tar.FormatUSTAR || h.Linkname != "" {
			return fmt.Errorf("unexpected TAR entry for %s", m.name)
		}
		if !m.mode.IsDir() {
			if err = m.copyChecked(io.Discard, tr); err != nil {
				return err
			}
		}
	}
	if _, err = tr.Next(); !errors.Is(err, io.EOF) {
		return errors.New("extra or invalid TAR entry")
	}
	// tar.Reader stops at the end markers before gzip checks its checksum.
	if n, readErr := io.Copy(io.Discard, io.LimitReader(gz, 1)); n != 0 || readErr != nil {
		return errors.New("invalid gzip trailer or trailing data")
	}
	return nil
}
