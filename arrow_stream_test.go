package gosnowflake

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	ia "github.com/snowflakedb/gosnowflake/v2/internal/arrow"
	"github.com/snowflakedb/gosnowflake/v2/internal/query"
)

type finalEOFStreamBody struct {
	blockingReadStarted chan struct{}
	unblockRead         chan struct{}

	blockOnce sync.Once
	closeOnce sync.Once
	closed    atomic.Bool
	delivered bool
	payload   []byte
}

func newFinalEOFStreamBody(payload []byte) *finalEOFStreamBody {
	return &finalEOFStreamBody{
		blockingReadStarted: make(chan struct{}),
		unblockRead:         make(chan struct{}),
		payload:             append([]byte(nil), payload...),
	}
}

func (b *finalEOFStreamBody) Read(p []byte) (int, error) {
	if b.delivered {
		return 0, io.EOF
	}
	b.blockOnce.Do(func() {
		close(b.blockingReadStarted)
	})
	<-b.unblockRead
	b.delivered = true
	copy(p, b.payload)
	return len(b.payload), io.EOF
}

func (b *finalEOFStreamBody) Close() error {
	b.closed.Store(true)
	b.closeOnce.Do(func() {
		close(b.unblockRead)
	})
	return nil
}

type closeCountingReadCloser struct {
	closeCalls  atomic.Int32
	secondClose chan struct{}
}

func (c *closeCountingReadCloser) Read(_ []byte) (int, error) {
	return 0, io.EOF
}

func (c *closeCountingReadCloser) Close() error {
	if c.closeCalls.Add(1) == 2 && c.secondClose != nil {
		close(c.secondClose)
	}
	return nil
}

func gzipBody(payload []byte) io.ReadCloser {
	return io.NopCloser(bytes.NewReader(gzipBytes(payload)))
}

func gzipBytes(payload []byte) []byte {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	_, _ = zw.Write(payload)
	_ = zw.Close()
	return buf.Bytes()
}

func TestArrowStreamBatchGetStreamCancellationUnblocksStalledRead(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	body := newBlockingReadCloser([]byte("ok"), io.EOF)
	batch := newTestArrowStreamBatch(static200OK(body))

	stream, err := batch.GetStream(ctx)
	assertNilF(t, err, "GetStream should succeed")
	defer func() {
		_ = stream.Close()
	}()

	type readResult struct {
		data []byte
		err  error
	}

	readResultCh := make(chan readResult, 1)
	go func() {
		data, readErr := io.ReadAll(stream)
		readResultCh <- readResult{data: data, err: readErr}
	}()

	readBlocked := false
	select {
	case <-body.blockingReadStarted:
		readBlocked = true
	case <-time.After(100 * time.Millisecond):
	}
	assertTrueF(t, readBlocked, "read should block after the stream opens")

	cancel()

	var result readResult
	readFinished := false
	select {
	case result = <-readResultCh:
		readFinished = true
	case <-time.After(200 * time.Millisecond):
	}
	assertTrueF(t, readFinished, "cancellation should unblock a stalled read promptly")
	assertEqualF(t, string(result.data), "ok", "buffered bytes should still be returned before cancellation")
	assertErrIsF(t, result.err, context.Canceled, "stalled read should surface cancellation")
	assertTrueF(t, body.closed.Load(), "cancellation should close the underlying body")
}

func TestArrowStreamBatchGetStreamCancellationNormalizesCloseErrors(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	terminalErr := errors.New("read from closed body")
	body := newBlockingReadCloser([]byte("ok"), terminalErr)
	batch := newTestArrowStreamBatch(static200OK(body))

	stream, err := batch.GetStream(ctx)
	assertNilF(t, err, "GetStream should succeed")
	defer func() {
		_ = stream.Close()
	}()

	type readResult struct {
		data []byte
		err  error
	}

	readResultCh := make(chan readResult, 1)
	go func() {
		data, readErr := io.ReadAll(stream)
		readResultCh <- readResult{data: data, err: readErr}
	}()

	readBlocked := false
	select {
	case <-body.blockingReadStarted:
		readBlocked = true
	case <-time.After(100 * time.Millisecond):
	}
	assertTrueF(t, readBlocked, "read should block after the stream opens")

	cancel()

	result := <-readResultCh
	assertEqualF(t, string(result.data), "ok", "buffered bytes should still be returned before cancellation")
	assertErrIsF(t, result.err, context.Canceled, "canceled reads should surface context cancellation")
	assertFalseF(t, errors.Is(result.err, terminalErr), "canceled reads should not leak the transport close error")
}

func TestArrowStreamBatchGetStreamCancellationNormalizesGzipBlockedRead(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	terminalErr := errors.New("read from closed body")
	body := newBlockingReadCloser(gzipBytes([]byte("ok")), terminalErr)
	// Withhold exactly the 8-byte gzip trailer (CRC32 + ISIZE). The deflate
	// stream itself is complete, so the reader can emit the whole payload and
	// then blocks waiting for the trailer - which is what this test exercises.
	// Splitting at a fraction of the compressed length instead would depend on
	// how compress/flate frames small inputs, and that changed in Go 1.27
	// (a stored block now, Huffman coding before).
	const gzipTrailerLen = 8
	body.firstChunkSize = len(body.payload) - gzipTrailerLen
	batch := newTestArrowStreamBatch(static200OK(body))

	stream, err := batch.GetStream(ctx)
	assertNilF(t, err, "GetStream should succeed")
	defer func() {
		_ = stream.Close()
	}()

	type readResult struct {
		data []byte
		err  error
	}

	readResultCh := make(chan readResult, 1)
	go func() {
		data, readErr := io.ReadAll(stream)
		readResultCh <- readResult{data: data, err: readErr}
	}()

	readBlocked := false
	select {
	case <-body.blockingReadStarted:
		readBlocked = true
	case <-time.After(100 * time.Millisecond):
	}
	assertTrueF(t, readBlocked, "gzip read should block waiting for more compressed bytes")

	cancel()

	result := <-readResultCh
	assertEqualF(t, string(result.data), "ok", "buffered gzip payload should still be returned before cancellation")
	assertErrIsF(t, result.err, context.Canceled, "canceled gzip reads should surface context cancellation")
	assertFalseF(t, errors.Is(result.err, terminalErr), "canceled gzip reads should not leak the transport close error")
	assertTrueF(t, body.closed.Load(), "cancellation should close the underlying body")
}

func TestArrowStreamBatchGetStreamAlreadyCanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	batch := ArrowStreamBatch{
		idx: 0,
		scd: &snowflakeArrowStreamChunkDownloader{
			sc: &snowflakeConn{
				rest: &snowflakeRestful{RequestTimeout: time.Second},
			},
			ChunkMetas: []query.ExecResponseChunk{{
				URL:      "https://example.com/chunk",
				RowCount: 1,
			}},
			FuncGet: func(ctx context.Context, _ *snowflakeConn, _ string, _ map[string]string, _ time.Duration) (*http.Response, error) {
				return nil, ctx.Err()
			},
		},
	}

	stream, err := batch.GetStream(ctx)
	assertNilF(t, stream, "GetStream should not return a stream for an already-canceled context")
	assertErrIsF(t, err, context.Canceled, "GetStream should surface the canceled context before opening the stream")
}

func TestCancelableStreamCancellationAfterFinalPayloadPreservesCompletion(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	body := newFinalEOFStreamBody([]byte("ok"))
	stream := newCancelableStream(ctx, body)
	defer func() {
		assertNilF(t, stream.Close(), "closing stream should succeed")
	}()

	type readResult struct {
		data []byte
		err  error
	}

	readResultCh := make(chan readResult, 1)
	go func() {
		data, readErr := io.ReadAll(stream)
		readResultCh <- readResult{data: data, err: readErr}
	}()

	readBlocked := false
	select {
	case <-body.blockingReadStarted:
		readBlocked = true
	case <-time.After(100 * time.Millisecond):
	}
	assertTrueF(t, readBlocked, "read should block before the final payload is delivered")

	cancel()

	result := <-readResultCh
	assertEqualF(t, string(result.data), "ok", "final payload should still be returned")
	assertNilF(t, result.err, "final payload delivery should still complete successfully")
}

func TestCancelableStreamCloseStopsWatcherBeforeCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	body := &closeCountingReadCloser{secondClose: make(chan struct{})}
	stream := newCancelableStream(ctx, body)

	assertNilF(t, stream.Close(), "closing stream should succeed")
	assertEqualF(t, body.closeCalls.Load(), int32(1), "closing the stream should close the body exactly once")

	cancel()

	secondClose := false
	select {
	case <-body.secondClose:
		secondClose = true
	case <-time.After(50 * time.Millisecond):
	}

	assertFalseF(t, secondClose, "canceling after close should not re-close the body")
	assertEqualF(t, body.closeCalls.Load(), int32(1), "canceling after close should not re-close the body")
}

func TestArrowStreamBatchGetStreamPreservesCompletedEOF(t *testing.T) {
	payload := []byte(`{"key":"value"}`)

	testCases := []struct {
		name string
		body io.ReadCloser
	}{
		{
			name: "plain",
			body: io.NopCloser(bytes.NewReader(payload)),
		},
		{
			name: "gzip",
			body: gzipBody(payload),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			batch := newTestArrowStreamBatch(static200OK(tc.body))
			stream, err := batch.GetStream(context.Background())
			assertNilF(t, err, "GetStream should succeed")
			defer func() {
				assertNilF(t, stream.Close(), "closing stream should succeed")
			}()

			data, err := io.ReadAll(stream)
			assertNilF(t, err, "completed streams should read successfully")
			assertEqualF(t, string(data), string(payload), "stream content should match the response body")

			n, err := stream.Read(make([]byte, 1))
			assertEqualF(t, n, 0, "completed streams should not return extra bytes")
			assertErrIsF(t, err, io.EOF, "completed streams should preserve EOF")
		})
	}
}

func TestArrowStreamBatchGetStreamRequestsGzip(t *testing.T) {
	var gotHeaders map[string]string
	batch := ArrowStreamBatch{
		idx: 0,
		scd: &snowflakeArrowStreamChunkDownloader{
			sc: &snowflakeConn{
				rest: &snowflakeRestful{RequestTimeout: time.Second},
			},
			ChunkMetas: []query.ExecResponseChunk{{
				URL:      "https://example.com/chunk",
				RowCount: 1,
			}},
			FuncGet: func(_ context.Context, _ *snowflakeConn, _ string, headers map[string]string, _ time.Duration) (*http.Response, error) {
				gotHeaders = headers
				return &http.Response{StatusCode: http.StatusOK, Body: gzipBody([]byte("chunk"))}, nil
			},
		},
	}

	stream, err := batch.GetStream(context.Background())
	assertNilF(t, err)
	defer func() {
		assertNilF(t, stream.Close())
	}()
	data, err := io.ReadAll(stream)
	assertNilF(t, err)
	assertEqualE(t, gotHeaders["Accept-Encoding"], "gzip")
	assertEqualE(t, string(data), "chunk")
}

// newTailDelayingChunkServer serves a gzip-compressed Arrow IPC stream whose
// data is sync-flushed before the gzip writer is closed, so the stream ends
// with an empty final deflate block and the gzip trailer. Decoders hand out all
// of the Arrow data without reading that tail, and an Arrow reader stops at the
// end-of-stream marker, so the tail is still unread when the consumer closes
// the stream. The server sends the tail after tailDelay, as when it lands in a
// separate network read; the connection only goes back to the keep-alive pool
// if Close reads it. The returned counter reports how many TCP connections the
// server accepted.
func newTailDelayingChunkServer(t *testing.T, tailDelay time.Duration) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	_, err := zw.Write(buildArrowChunkBytes(t))
	assertNilF(t, err)
	assertNilF(t, zw.Flush())
	tailStart := buf.Len()
	assertNilF(t, zw.Close())
	payload := buf.Bytes()

	var newConns atomic.Int32
	stop := make(chan struct{})
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", strconv.Itoa(len(payload)))
		_, _ = w.Write(payload[:tailStart])
		w.(http.Flusher).Flush()
		select {
		case <-time.After(tailDelay):
		case <-r.Context().Done():
			return
		case <-stop:
			return
		}
		_, _ = w.Write(payload[tailStart:])
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			newConns.Add(1)
		}
	}
	srv.Start()
	// Cleanups run last-in first-out: release stalled handlers, then close.
	t.Cleanup(srv.Close)
	t.Cleanup(func() { close(stop) })
	return srv, &newConns
}

func httpChunkGetter(srv *httptest.Server) func(context.Context, *snowflakeConn, string, map[string]string, time.Duration) (*http.Response, error) {
	client := srv.Client()
	return func(ctx context.Context, _ *snowflakeConn, _ string, headers map[string]string, _ time.Duration) (*http.Response, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL, nil)
		if err != nil {
			return nil, err
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		return client.Do(req)
	}
}

// chunkDownloadPaths download the chunk served by srv through each download
// path, reading it to the Arrow end-of-stream marker and closing it. Each
// returned function downloads the chunk once per call.
var chunkDownloadPaths = []struct {
	name string
	new  func(srv *httptest.Server) func() error
}{
	{
		name: "ArrowStreamBatch",
		new: func(srv *httptest.Server) func() error {
			batch := newTestArrowStreamBatch(httpChunkGetter(srv))
			return func() error {
				if err := batch.Reset(); err != nil {
					return err
				}
				stream, err := batch.GetStream(context.Background())
				if err != nil {
					return err
				}
				rdr, err := ipc.NewReader(stream)
				if err != nil {
					return errors.Join(err, stream.Close())
				}
				for rdr.Next() {
				}
				err = rdr.Err()
				rdr.Release()
				return errors.Join(err, stream.Close())
			}
		},
	},
	{
		name: "downloadChunkHelper",
		new: func(srv *httptest.Server) func() error {
			ctx := ia.EnableArrowBatches(context.Background())
			scd := newCancelableTestChunkDownloader(ctx, nil)
			scd.FuncGet = httpChunkGetter(srv)
			scd.QueryResultFormat = "arrow"
			scd.pool = memory.DefaultAllocator
			scd.rawBatches = []*rawArrowBatchData{{}}
			return func() error {
				return downloadChunkHelper(ctx, scd, 0)
			}
		},
	},
}

func TestChunkDownloadsReuseConnection(t *testing.T) {
	for _, path := range chunkDownloadPaths {
		t.Run(path.name, func(t *testing.T) {
			srv, newConns := newTailDelayingChunkServer(t, 50*time.Millisecond)
			download := path.new(srv)
			for range 3 {
				assertNilF(t, download(), "chunk download should succeed")
			}
			assertEqualE(t, newConns.Load(), int32(1), "sequential chunk downloads should reuse one connection")
		})
	}
}

func TestChunkDownloadCloseDoesNotWaitForStalledTail(t *testing.T) {
	for _, path := range chunkDownloadPaths {
		t.Run(path.name, func(t *testing.T) {
			srv, _ := newTailDelayingChunkServer(t, time.Hour)
			download := path.new(srv)
			errCh := make(chan error, 1)
			go func() {
				errCh <- download()
			}()
			select {
			case err := <-errCh:
				assertNilF(t, err, "chunk download should succeed without the tail")
			case <-time.After(maxChunkBodyDrainDuration + 5*time.Second):
				t.Fatal("closing a chunk whose tail never arrives should not wait for it")
			}
		})
	}
}
