package stream

import (
	"bytes"
	"errors"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/ipc"
)

// EncodeSchema preserves the physical plan's Arrow types in an empty IPC stream.
func EncodeSchema(schema *arrow.Schema) ([]byte, error) {
	var buf bytes.Buffer
	w := ipc.NewWriter(&buf, ipc.WithSchema(schema))
	if err := w.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// DecodeSchema accepts exactly one schema followed by the IPC end marker.
func DecodeSchema(data []byte) (*arrow.Schema, error) {
	buf := bytes.NewBuffer(data)
	r, err := ipc.NewReader(buf, ipc.WithMetadataSizeLimit(int64(len(data))), ipc.WithBodySizeLimit(1))
	if err != nil {
		return nil, err
	}
	defer r.Release()
	if !bytes.Equal(buf.Bytes(), []byte{0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0}) {
		return nil, errors.New("expected only an Arrow IPC schema")
	}
	return r.Schema(), nil
}
