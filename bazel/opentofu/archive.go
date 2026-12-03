// archive packages the verified OpenTofu source without host archive tools.
package main

import (
	"archive/tar"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
)

func main() {
	if err := archive(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func archive() error {
	out, err := os.Create("source.tar")
	if err != nil {
		return err
	}
	writer := tar.NewWriter(out)
	err = filepath.Walk(".", func(path string, info os.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if path == "." {
			return nil
		}
		if path == "source.tar" || path == "_go_sdk" || path == "_go_cache" || path == "_go_path" {
			if info.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		name := filepath.ToSlash(path)
		var link string
		switch {
		case info.Mode().IsRegular(), info.IsDir():
		case info.Mode()&os.ModeSymlink != 0:
			var err error
			link, err = os.Readlink(path)
			if err != nil {
				return err
			}
			link = filepath.ToSlash(link)
		default:
			return fmt.Errorf("unsupported source file type: %s", path)
		}
		header, err := tar.FileInfoHeader(info, link)
		if err != nil {
			return err
		}
		header.Name = name
		if info.IsDir() && !strings.HasSuffix(header.Name, "/") {
			header.Name += "/"
		}
		header.Format = tar.FormatPAX
		header.ModTime = time.Unix(0, 0).UTC()
		header.AccessTime = time.Time{}
		header.ChangeTime = time.Time{}
		header.Uid, header.Gid, header.Uname, header.Gname = 0, 0, "", ""
		switch {
		case info.IsDir():
			header.Mode = 0755
		case info.Mode().IsRegular():
			header.Mode = 0644 | int64(info.Mode().Perm()&0111)
		default:
			header.Mode = 0777
		}
		if err := writer.WriteHeader(header); err != nil {
			return err
		}
		if !info.Mode().IsRegular() {
			return nil
		}
		file, err := os.Open(path)
		if err != nil {
			return err
		}
		_, copyErr := io.Copy(writer, file)
		closeErr := file.Close()
		if copyErr != nil {
			return copyErr
		}
		return closeErr
	})
	if err != nil {
		out.Close()
		return err
	}
	if err = writer.Close(); err != nil {
		out.Close()
		return err
	}
	return out.Close()
}
