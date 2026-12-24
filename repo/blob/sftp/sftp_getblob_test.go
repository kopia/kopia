//go:build !no_extra_providers

package sftp

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"sync/atomic"
	"testing"

	pkgsftp "github.com/pkg/sftp"
	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/internal/connection"
	"github.com/kopia/kopia/internal/gather"
	"github.com/kopia/kopia/internal/testlogging"
)

func TestGetBlobFromPath_ResetsOutputOnRetry(t *testing.T) {
	t.Parallel()

	const (
		offset = 17
		length = 4 * packetSize
	)

	data := make([]byte, offset+length+17)
	for i := range data {
		data[i] = byte(i % 251)
	}

	cases := []struct {
		name   string
		offset int64
		length int64
		want   []byte
	}{
		{
			name:   "partial read",
			offset: offset,
			length: length,
			want:   data[offset : offset+length],
		},
		{
			name:   "whole blob",
			offset: 0,
			length: -1,
			want:   data,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ctx := testlogging.Context(t)
			connector := &retryingTestConnector{
				data:   data,
				dropAt: tc.offset + packetSize,
			}

			st := &sftpImpl{
				rec: connection.NewReconnector(connector),
			}

			t.Cleanup(func() {
				st.rec.CloseActiveConnection(testlogging.ContextForCleanup(t))
			})

			out := gather.NewWriteBuffer()
			defer out.Close()

			err := st.GetBlobFromPath(ctx, "", "/blob", tc.offset, tc.length, out)
			require.NoError(t, err)
			require.Equal(t, int32(2), connector.connections.Load())
			require.Equal(t, tc.want, out.ToByteSlice())
		})
	}
}

type retryingTestConnector struct {
	sftpImpl

	data        []byte
	dropAt      int64
	connections atomic.Int32
}

func (c *retryingTestConnector) NewConnection(_ context.Context) (connection.Connection, error) {
	connNum := c.connections.Add(1)
	clientPipe, serverPipe := net.Pipe()

	reader := &droppingFileReader{
		Reader: bytes.NewReader(c.data),
	}

	var transport io.Reader = clientPipe

	if connNum == 1 {
		reader.dropAt = c.dropAt
		reader.drop = func() {
			_ = serverPipe.Close()
		}

		// Convert net.Pipe's clean EOF on close into a read failure so the
		// SFTP client reports a lost connection rather than a normal EOF.
		transport = eofAsClosedPipeReader{Reader: clientPipe}
	}

	handlers := pkgsftp.InMemHandler()
	handlers.FileGet = reader

	server := pkgsftp.NewRequestServer(serverPipe, handlers)
	serverDone := make(chan struct{})

	go func() {
		defer close(serverDone)

		_ = server.Serve()
	}()

	client, err := pkgsftp.NewClientPipe(
		transport,
		clientPipe,
		pkgsftp.MaxPacket(packetSize),
		pkgsftp.UseConcurrentReads(false),
	)
	if err != nil {
		_ = clientPipe.Close()
		_ = serverPipe.Close()

		<-serverDone

		return nil, err
	}

	closeFunc := func() error {
		err := serverPipe.Close()

		<-serverDone

		return err
	}

	return &sftpConnection{
		currentClient: client,
		closeFunc:     closeFunc,
	}, nil
}

type droppingFileReader struct {
	*bytes.Reader

	dropAt int64
	drop   func()
}

func (f *droppingFileReader) Fileread(_ *pkgsftp.Request) (io.ReaderAt, error) {
	return f, nil
}

func (f *droppingFileReader) ReadAt(p []byte, off int64) (int, error) {
	if f.drop != nil && off >= f.dropAt {
		f.drop()

		return 0, io.ErrClosedPipe
	}

	return f.Reader.ReadAt(p, off)
}

type eofAsClosedPipeReader struct {
	io.Reader
}

func (r eofAsClosedPipeReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if errors.Is(err, io.EOF) {
		return n, io.ErrClosedPipe
	}

	return n, err
}
