//go:build !darwin && !dragonfly && !freebsd && !illumos && !linux && !netbsd && !openbsd

package main

import "os"

func lockJournal(*os.File) error {
	return os.ErrUnsupported
}
