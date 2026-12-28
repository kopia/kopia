package repo

import (
	"context"
	"crypto/sha256"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"
	"golang.org/x/sync/errgroup"

	"github.com/kopia/kopia/internal/gather"
	apipb "github.com/kopia/kopia/internal/grpcapi"
	"github.com/kopia/kopia/repo/content"
)

// batchTestStream records WriteContent requests so the test decides when each one
// is answered; Flush requests are answered immediately.
type batchTestStream struct {
	apipb.KopiaRepository_SessionClient

	session *grpcInnerSession
	writes  chan int64
}

func (s *batchTestStream) Send(req *apipb.SessionRequest) error {
	switch req.GetRequest().(type) {
	case *apipb.SessionRequest_WriteContent:
		s.writes <- req.GetRequestId()

	case *apipb.SessionRequest_Flush:
		s.reply(req.GetRequestId(), &apipb.SessionResponse{
			Response: &apipb.SessionResponse_Flush{Flush: &apipb.FlushResponse{}},
		})
	}

	return nil
}

func (s *batchTestStream) reply(id int64, response *apipb.SessionResponse) {
	s.session.activeRequestsMutex.Lock()
	ch := s.session.getAndDeleteResponseChannelLocked(id)
	s.session.activeRequestsMutex.Unlock()

	response.RequestId = id
	ch <- response

	close(ch)
}

func (s *batchTestStream) ackWrite(id int64, contentID string) {
	s.reply(id, &apipb.SessionResponse{
		Response: &apipb.SessionResponse_WriteContent{
			WriteContent: &apipb.WriteContentResponse{ContentId: contentID},
		},
	})
}

func newBatchTestClient() (*grpcRepositoryClient, *batchTestStream) {
	stream := &batchTestStream{writes: make(chan int64, 4)}
	stream.session = &grpcInnerSession{
		cli:            stream,
		activeRequests: make(map[int64]chan *apipb.SessionResponse),
	}

	r := &grpcRepositoryClient{
		innerSession:  stream.session,
		asyncWritesWG: new(errgroup.Group),
		immutableServerRepositoryParameters: &immutableServerRepositoryParameters{
			h: func(output []byte, data gather.Bytes) []byte {
				sum := sha256.Sum256(data.ToByteSlice())
				return append(output, sum[:]...)
			},
		},
	}
	r.opt.OnUpload = func(int64) {}

	return r, stream
}

// writeAsync starts an asynchronous write and returns its request ID and the content ID the server must echo.
func writeAsync(ctx context.Context, t *testing.T, r *grpcRepositoryClient, s *batchTestStream, value string) (int64, string) {
	t.Helper()

	cid, err := r.WriteContent(ctx, gather.FromSlice([]byte(value)), "", content.NoCompression)
	require.NoError(t, err)

	return <-s.writes, cid.String()
}

func TestGRPCFlushDoesNotWaitForLaterWrites(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		r, stream := newBatchTestClient()

		firstID, firstContent := writeAsync(ctx, t, r, stream, "first")

		done := make(chan error, 1)

		go func() { done <- r.Flush(ctx) }()

		synctest.Wait()
		require.Empty(t, done, "Flush returned before an earlier write was acknowledged")

		secondID, secondContent := writeAsync(ctx, t, r, stream, "second")

		stream.ackWrite(firstID, firstContent)
		synctest.Wait()

		flushedBeforeSecondAck := len(done) == 1

		// always answer the second write so a failing Flush can return and the bubble can exit.
		stream.ackWrite(secondID, secondContent)

		require.True(t, flushedBeforeSecondAck, "Flush waited for a write started after it")
		require.NoError(t, <-done)
		require.NoError(t, r.Flush(ctx))
	})
}

func TestGRPCFlushKeepsReportingAsyncWriteError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		r, stream := newBatchTestClient()

		id, _ := writeAsync(ctx, t, r, stream, "failing")
		stream.reply(id, &apipb.SessionResponse{
			Response: &apipb.SessionResponse_Error{Error: &apipb.ErrorResponse{Message: "write failed"}},
		})

		require.ErrorContains(t, r.Flush(ctx), "write failed")
		// the failed batch has already been waited for; the error must not be lost.
		require.ErrorContains(t, r.Flush(ctx), "write failed")
	})
}

func TestGRPCFlushRegistersWriteBeforeBlockedSend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.Background()
		r, stream := newBatchTestClient()
		stream.writes = make(chan int64) // Block Send until we read the request ID.

		var cid content.ID

		sent := make(chan error, 1)

		go func() {
			var err error

			cid, err = r.WriteContent(ctx, gather.FromSlice([]byte("blocked")), "", content.NoCompression)
			sent <- err
		}()

		synctest.Wait()

		free := r.asyncWritesMutex.TryLock()
		if free {
			r.asyncWritesMutex.Unlock()
		}

		done := make(chan error, 1)
		if free {
			go func() { done <- r.waitForAsyncWrites() }()
			synctest.Wait()
		}

		early := len(done) != 0
		id := <-stream.writes
		require.NoError(t, <-sent)
		synctest.Wait()

		beforeAck := len(done) != 0
		stream.ackWrite(id, cid.String())

		require.True(t, free, "blocked Send held asyncWritesMutex")
		require.False(t, early, "batch completed while Send was blocked")
		require.False(t, beforeAck, "batch completed before the write acknowledgement")
		require.NoError(t, <-done)
	})
}
