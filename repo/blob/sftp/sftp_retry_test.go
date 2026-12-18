//go:build !no_extra_providers

package sftp

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	sftpprotocol "github.com/pkg/sftp"
	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/internal/connection"
	"github.com/kopia/kopia/internal/gather"
)

func TestGetBlobFromPathPartialReadRetry(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	const offset, length = 19, 5 * packetSize
	data := make([]byte, offset+length+19)
	for i := range data {
		data[i] = byte(i % 251)
	}

	for _, tc := range []struct {
		name   string
		offset int64
		length int64
		want   []byte
	}{
		{"range", offset, length, data[offset : offset+length]},
		{"whole file", 0, -1, data},
	} {
		t.Run(tc.name, func(t *testing.T) {
			connector := &testRetryConnector{data: data, resetAt: tc.offset + packetSize}
			storage := &sftpImpl{rec: connection.NewReconnector(connector)}
			t.Cleanup(func() { storage.rec.CloseActiveConnection(context.Background()) })

			out := gather.NewWriteBuffer()
			defer out.Close()

			err := storage.GetBlobFromPath(ctx, "", "/blob", tc.offset, tc.length, out)
			require.Equal(t, 2, connector.connections, "the real reconnector must retry once")
			require.NoError(t, err, "returned %d bytes after the retry; wanted %d", out.Length(), len(tc.want))
			require.Equal(t, tc.want, out.ToByteSlice())
		})
	}
}

type testRetryConnector struct {
	sftpImpl
	data        []byte
	resetAt     int64
	connections int
}

func (c *testRetryConnector) NewConnection(ctx context.Context) (connection.Connection, error) {
	c.connections++
	clientPipe, serverPipe := net.Pipe()
	if deadline, ok := ctx.Deadline(); ok {
		_ = clientPipe.SetDeadline(deadline)
		_ = serverPipe.SetDeadline(deadline)
	}

	h := sftpprotocol.InMemHandler()
	reader := testRetryFile{Reader: bytes.NewReader(c.data)}
	var transport io.Reader = clientPipe

	if c.connections == 1 {
		reader.resetAt = c.resetAt
		reader.reset = func() { _ = serverPipe.Close() }

		// Map the pipe's clean EOF to an abrupt read failure, as with a reset TCP connection.
		transport = testResetTransport{Reader: clientPipe}
	}

	h.FileGet = reader
	server := sftpprotocol.NewRequestServer(serverPipe, h)
	go func() { _ = server.Serve() }()

	client, err := sftpprotocol.NewClientPipe(transport, clientPipe, sftpprotocol.UseConcurrentReads(false))
	if err != nil {
		_ = clientPipe.Close()
		_ = serverPipe.Close()

		return nil, err //nolint:wrapcheck
	}

	return &sftpConnection{currentClient: client, closeFunc: serverPipe.Close}, nil
}

type testRetryFile struct {
	*bytes.Reader

	resetAt int64
	reset   func()
}

func (f testRetryFile) Fileread(_ *sftpprotocol.Request) (io.ReaderAt, error) {
	return f, nil
}

func (f testRetryFile) ReadAt(p []byte, off int64) (int, error) {
	if f.reset != nil && off >= f.resetAt {
		f.reset()
		return 0, io.ErrClosedPipe
	}
	return f.Reader.ReadAt(p, off) //nolint:wrapcheck
}

type testResetTransport struct{ io.Reader }

func (r testResetTransport) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if errors.Is(err, io.EOF) {
		return n, io.ErrClosedPipe
	}

	return n, err //nolint:wrapcheck
}
