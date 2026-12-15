// Package shuffle materializes each task's Arrow IPC streams on its worker.
package shuffle

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"

	"queryfleet/internal/operator"
)

type Store struct{ root string }

type Output struct {
	Query                     string
	Stage, Partition, Attempt uint32
}

var validID = regexp.MustCompile("^[a-zA-Z0-9]{1,128}$")

func New(parent string) (*Store, error) {
	root, err := os.MkdirTemp(parent, "queryfleet-")
	if err != nil {
		return nil, err
	}
	return &Store{root}, nil
}

func (s *Store) Close() error { return os.RemoveAll(s.root) }

func (s *Store) Drop(query string) error {
	if !validID.MatchString(query) {
		return errors.New("invalid query ID")
	}
	return os.RemoveAll(filepath.Join(s.root, query))
}

func (s *Store) path(id Output) (string, error) {
	if !validID.MatchString(id.Query) || id.Stage == 0 || id.Attempt == 0 {
		return "", errors.New("invalid shuffle output ID")
	}
	return filepath.Join(s.root, id.Query, fmt.Sprintf("%d-%d-%d", id.Stage, id.Partition, id.Attempt)), nil
}

func bucketName(i uint32) string { return fmt.Sprintf("%d.arrow", i) }

func (s *Store) Open(id Output, bucket uint32) (*os.File, error) {
	dir, err := s.path(id)
	if err != nil {
		return nil, err
	}
	return os.Open(filepath.Join(dir, bucketName(bucket)))
}

// A single rename publishes all buckets only after every writer has closed.
func (s *Store) Write(ctx context.Context, id Output, input operator.Operator, keys []string, buckets uint32) (int64, error) {
	dir, err := s.path(id)
	if err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	parent := filepath.Dir(dir)
	if err := os.MkdirAll(parent, 0700); err != nil {
		return 0, err
	}
	tmp, err := os.MkdirTemp(parent, ".partial-")
	if err != nil {
		return 0, err
	}
	defer os.RemoveAll(tmp)
	size, err := partition(ctx, tmp, input, keys, buckets)
	if err != nil {
		return 0, err
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if err := os.Rename(tmp, dir); err != nil {
		return 0, err
	}
	return size, nil
}
