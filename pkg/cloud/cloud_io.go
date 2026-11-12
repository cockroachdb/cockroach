// Copyright 2021 The Cockroach Authors.
//
// Use of this software is governed by the CockroachDB Software License
// included in the /LICENSE file.

package cloud

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/cockroachdb/cockroach/pkg/base"
	"github.com/cockroachdb/cockroach/pkg/settings"
	"github.com/cockroachdb/cockroach/pkg/settings/cluster"
	"github.com/cockroachdb/cockroach/pkg/util/ctxgroup"
	"github.com/cockroachdb/cockroach/pkg/util/ioctx"
	"github.com/cockroachdb/cockroach/pkg/util/log"
	"github.com/cockroachdb/cockroach/pkg/util/retry"
	"github.com/cockroachdb/cockroach/pkg/util/sysutil"
	"github.com/cockroachdb/cockroach/pkg/util/tracing"
	"github.com/cockroachdb/errors"
)

// HTTPClientConfig defines the settings for building the underlying transport.
type HTTPClientConfig struct {
	// Bucket is name of the bucket. Used to label metrics.
	Bucket string
	// Client type (e.g. CDC vs backup). Used to label metrics.
	Client string
	// Cloud is the storage provider. Used to label metrics.
	Cloud string
	// InsecureSkipVerify controls whether a client verifies the server's
	// certificate chain and host name. If InsecureSkipVerify is true, crypto/tls
	// accepts any certificate presented by the server and any host name in that
	// certificate. In this mode, TLS is susceptible to machine-in-the-middle attacks.
	InsecureSkipVerify bool

	HttpMiddleware HttpMiddleware
}

// Timeout is a cluster setting used for cloud storage interactions.
var Timeout = settings.RegisterDurationSetting(
	settings.ApplicationLevel,
	"cloudstorage.timeout",
	"the timeout for import/export storage operations",
	10*time.Minute,
	settings.WithPublic)

var httpCustomCA = settings.RegisterStringSetting(
	settings.ApplicationLevel,
	"cloudstorage.http.custom_ca",
	"custom root CA (appended to system's default CAs) for verifying certificates when interacting with HTTPS storage",
	"",
	settings.WithReportable(false),
	// Marked sensitive for consistency with the other custom-CA settings
	// (e.g. server.ldap_authentication.domain.custom_ca).
	settings.Sensitive,
	settings.WithPublic)

// WriteChunkSize is used to control the size of each chunk that is buffered and
// uploaded by the cloud storage client.
var WriteChunkSize = settings.RegisterByteSizeSetting(
	settings.ApplicationLevel,
	"cloudstorage.write_chunk.size",
	"controls the size of each file chunk uploaded by the cloud storage client",
	5<<20,
)

var retryConnectionTimedOut = settings.RegisterBoolSetting(
	settings.ApplicationLevel,
	"cloudstorage.connection_timed_out_retries.enabled",
	"retry generic connection timed out errors; use with extreme caution",
	false,
)

// ReadStallTimeout is a cluster setting that bounds how long a cloud storage
// read may wait for data. See ReadStallResumingReaderOpener.
var ReadStallTimeout = settings.RegisterDurationSetting(
	settings.ApplicationLevel,
	"cloudstorage.read_stall.timeout",
	"how long a read from cloud storage may wait for data before it is retried; 0 disables",
	0,
	settings.DurationWithMinimumOrZeroDisable(time.Second),
)

// HTTPRetryOptions defines the tunable settings which control the retry of HTTP
// operations.
var HTTPRetryOptions = retry.Options{
	InitialBackoff: 100 * time.Millisecond,
	MaxBackoff:     2 * time.Second,
	MaxRetries:     32,
	Multiplier:     4,
}

var httpMetrics = settings.RegisterBoolSetting(
	settings.ApplicationLevel,
	"cloudstorage.http.detailed_metrics.enabled",
	"enabled collection of detailed metrics on cloud http requests",
	true)

// MakeHTTPClient makes an http client configured with the common settings used
// for interacting with cloud storage (timeouts, retries, CA certs, etc).
func MakeHTTPClient(
	settings *cluster.Settings, metrics *Metrics, config HTTPClientConfig,
) (*http.Client, error) {
	t, err := MakeTransport(settings, metrics, config)
	if err != nil {
		return nil, err
	}
	return MakeHTTPClientForTransport(t)
}

// MakeHTTPClientForTransport creates a new http.Client with the given
// transport.
//
// NB: This indirection is a little silly. But the goal is to prevent
// us from modifying the defaults on some clients and not others.
func MakeHTTPClientForTransport(t http.RoundTripper) (*http.Client, error) {
	return &http.Client{Transport: t}, nil
}

// MakeTransport makes an http transport configured with the common settings
// used for interacting with cloud storage (timeouts, retries, CA certs, etc).
// Prefer MakeHTTPClient where possible.
func MakeTransport(
	settings *cluster.Settings, metrics *Metrics, config HTTPClientConfig,
) (http.RoundTripper, error) {
	var tlsConf *tls.Config
	if config.InsecureSkipVerify {
		tlsConf = &tls.Config{InsecureSkipVerify: true}
	} else if pem := httpCustomCA.Get(&settings.SV); pem != "" {
		roots, err := x509.SystemCertPool()
		if err != nil {
			return nil, errors.Wrap(err, "could not load system root CA pool")
		}
		if !roots.AppendCertsFromPEM([]byte(pem)) {
			// Do not include the PEM in the error: it is the value of a
			// cluster setting, and errors end up in logs and job records
			// that are collected into diagnostics artifacts.
			return nil, errors.Errorf(
				"failed to parse root CA certificate from the %s cluster setting",
				httpCustomCA.Name())
		}
		tlsConf = &tls.Config{RootCAs: roots}
	}
	t := http.DefaultTransport.(*http.Transport).Clone()

	// Add our custom CA.
	t.TLSClientConfig = tlsConf
	// Bump up the default idle conn pool size as we have many parallel workers in
	// most bulk jobs.
	t.MaxIdleConnsPerHost = 64
	if metrics != nil {
		t.DialContext = metrics.NetMetrics.Wrap(t.DialContext, config.Cloud, config.Bucket, config.Client)
	}

	var roundTripper http.RoundTripper = t
	if config.HttpMiddleware != nil {
		roundTripper = config.HttpMiddleware(roundTripper)
	}
	roundTripper = maybeAddLogging(roundTripper)
	return roundTripper, nil
}

// MaxDelayedRetryAttempts is the number of times the delayedRetry method will
// re-run the provided function.
const MaxDelayedRetryAttempts = 3

// DelayedRetry runs fn and re-runs it a limited number of times if it
// fails. It knows about specific kinds of errors that need longer retry
// delays than normal.
func DelayedRetry(
	ctx context.Context, opName string, customDelay func(error) time.Duration, fn func() error,
) error {
	ctx, sp := tracing.ChildSpan(ctx, fmt.Sprintf("cloud.DelayedRetry.%s", opName))
	defer sp.Finish()

	return retry.WithMaxAttempts(ctx, base.DefaultRetryOptions(), MaxDelayedRetryAttempts, func() error {
		err := fn()
		if err == nil {
			return nil
		}
		if customDelay != nil {
			if d := customDelay(err); d > 0 {
				select {
				case <-time.After(d):
				case <-ctx.Done():
				}
			}
		}
		// See https:github.com/GoogleCloudPlatform/google-cloudimpl-go/issues/1012#issuecomment-393606797
		// which suggests this GCE error message could be due to auth quota limits
		// being reached.
		if strings.Contains(err.Error(), "net/http: timeout awaiting response headers") {
			select {
			case <-time.After(time.Second * 5):
			case <-ctx.Done():
			}
		}
		return err
	})
}

// IsResumableHTTPError returns true if we can
// resume download after receiving an error 'err'.
// We can attempt to resume download if the error is ErrUnexpectedEOF.
// In particular, we should not worry about a case when error is io.EOF.
// The reason for this is two-fold:
//  1. The underlying http library converts io.EOF to io.ErrUnexpectedEOF
//     if the number of bytes transferred is less than the number of
//     bytes advertised in the Content-Length header.  So if we see
//     io.ErrUnexpectedEOF we can simply request the next range.
//  2. If the server did *not* advertise Content-Length, then
//     there is really nothing we can do: http standard says that
//     the stream ends when the server terminates connection.
//
// In addition, we treat connection reset by peer errors (which can
// happen if we didn't read from the connection too long due to e.g. load),
// the same as unexpected eof errors.
func IsResumableHTTPError(err error) bool {
	return errors.Is(err, io.ErrUnexpectedEOF) ||
		sysutil.IsErrConnectionReset(err) ||
		sysutil.IsErrConnectionRefused(err)
}

// ResumingReaderRetryOnErrFnForSettings returns a function that can
// be passed as a RetryOnErrFn to NewResumingReader.
func ResumingReaderRetryOnErrFnForSettings(
	ctx context.Context, st *cluster.Settings,
) func(error) bool {
	return func(err error) bool {
		if IsResumableHTTPError(err) || errors.Is(err, errReadStalled) {
			return true
		}

		retryTimeouts := retryConnectionTimedOut.Get(&st.SV)
		if retryTimeouts && sysutil.IsErrTimedOut(err) {
			log.Dev.Warningf(ctx, "retrying connection timed out because %s = true", retryConnectionTimedOut.Name())
			return true
		}
		return false
	}
}

// Maximum number of times we can attempt to retry reading from external storage,
// without making any progress.
const maxNoProgressReads = 3

// ReaderOpenerAt describes a function that opens a ReadCloser at the passed
// offset.
type ReaderOpenerAt func(ctx context.Context, pos int64) (io.ReadCloser, int64, error)

// ResumingReader is a reader which retries reads in case of a transient errors.
type ResumingReader struct {
	Opener       ReaderOpenerAt   // Get additional content
	Reader       io.ReadCloser    // Currently opened reader
	ReaderSpan   *tracing.Span    // Span for the current reader, if Reader is non-nil
	Filename     string           // Used for logging
	Pos          int64            // How much data was received so far
	Size         int64            // Total size of the file
	RetryOnErrFn func(error) bool // custom retry-on-error function
	// ErrFn injects a delay between retries on errors. nil means no delay.
	ErrFn func(error) time.Duration
}

var _ ioctx.ReadCloserCtx = &ResumingReader{}

// NewResumingReader returns a ResumingReader instance. Reader does not have to
// be provided, and will be created with the opener if it's not provided. Size
// can also be empty, and will be determined by the opener on the next open of
// the file.
func NewResumingReader(
	ctx context.Context,
	opener ReaderOpenerAt,
	reader io.ReadCloser,
	pos int64,
	size int64,
	filename string,
	retryOnErrFn func(error) bool,
	errFn func(error) time.Duration,
) *ResumingReader {
	r := &ResumingReader{
		Opener:       opener,
		Reader:       reader,
		Pos:          pos,
		Size:         size,
		Filename:     filename,
		RetryOnErrFn: retryOnErrFn,
		ErrFn:        errFn,
	}
	if r.RetryOnErrFn == nil {
		log.Dev.Warning(ctx, "no RetryOnErrFn specified when configuring ResumingReader, setting to default value")
		r.RetryOnErrFn = sysutil.IsErrConnectionReset
	}
	return r
}

// Open opens the reader at its current offset.
func (r *ResumingReader) Open(ctx context.Context) error {
	if r.Reader != nil {
		return errors.AssertionFailedf("reader already open")
	}

	if r.Size > 0 && r.Pos >= r.Size {
		// Don't try to open a file if the size has been set and the position is
		// at size. This generally results in an invalid range error for the
		// request. Note that we still allow reads at Pos 0 even if Size is 0
		// since this seems to be allowed in the cloud SDKs.
		return io.EOF
	}

	return DelayedRetry(ctx, "Open", r.ErrFn, func() error {
		var readErr error

		ctx, span := tracing.ForkSpan(ctx, "resuming-reader")
		r.Reader, r.Size, readErr = r.Opener(ctx, r.Pos)
		if readErr != nil {
			span.Finish()
			return errors.Wrapf(readErr, "open %s", r.Filename)
		}

		// We hold onto the span for the lifetime of the reader because the reader
		// may issue new HTTP requests after Open returns.
		r.ReaderSpan = span

		return nil
	})
}

// Read implements ioctx.ReaderCtx.
func (r *ResumingReader) Read(ctx context.Context, p []byte) (int, error) {
	ctx, sp := tracing.ChildSpan(ctx, "cloud.ResumingReader.Read")
	defer sp.Finish()

	var read int

	var lastErr error
	for retries := 0; lastErr == nil; retries++ {
		if r.Reader == nil {
			lastErr = r.Open(ctx)
		}

		if lastErr == nil {
			n, readErr := r.Reader.Read(p[read:])
			read += n
			r.Pos += int64(n)
			if readErr == nil || readErr == io.EOF {
				return read, readErr
			}
			if r.Size > 0 && r.Pos == r.Size {
				log.Dev.Warningf(ctx, "read %s ignoring read error received after completed read (%d): %v", r.Filename, r.Pos, readErr)
				return read, io.EOF
			}
			lastErr = errors.Wrapf(readErr, "read %s", r.Filename)
		}

		if !errors.IsAny(lastErr, io.EOF, io.ErrUnexpectedEOF) {
			log.Dev.Errorf(ctx, "%s", lastErr)
		}

		// Use the configured retry-on-error decider to check for a resumable error.
		if r.RetryOnErrFn(lastErr) {
			if retries >= maxNoProgressReads {
				return read, errors.Wrapf(lastErr, "multiple Read calls (%d) return no data", retries)
			}
			log.Dev.Errorf(ctx, "Retry IO error: %s", lastErr)
			lastErr = nil
			// Ignore the error from Close(). We are already handling a read error
			// so we know the handle is in a bad state.
			_ = r.Close(ctx)
		}
	}

	// NB: Go says Read() callers need to expect n > 0 *and* non-nil error, and do
	// something with what was read before the error, but this mostly applies to
	// err = EOF case which we handle above, so likely OK that we're discarding n
	// here and pretending it was zero.
	return read, lastErr
}

// Close implements io.Closer.
func (r *ResumingReader) Close(ctx context.Context) error {
	if r.Reader == nil {
		return nil
	}

	err := r.Reader.Close()
	r.ReaderSpan.Finish()
	r.Reader = nil
	return err
}

// errReadStalled marks the errors of reads cut off by
// openWithReadStallTimeout.
var errReadStalled = errors.New("read stalled")

// ReadStallResumingReaderOpener wraps opener so that it can be passed as the
// opener to NewResumingReader. A Read of a body it opens that blocks for longer
// than ReadStallTimeout fails with an error that
// ResumingReaderRetryOnErrFnForSettings resumes from.
func ReadStallResumingReaderOpener(st *cluster.Settings, opener ReaderOpenerAt) ReaderOpenerAt {
	return func(ctx context.Context, pos int64) (io.ReadCloser, int64, error) {
		return openWithReadStallTimeout(ctx, ReadStallTimeout.Get(&st.SV), opener, pos)
	}
}

// openWithReadStallTimeout calls opener with a context that is cancelled if a
// Read of the body it returns blocks for longer than timeout. The open itself
// isn't bounded, and time between Reads doesn't count, so a caller may leave
// long gaps between reads of one body. An error caused by the timeout is
// replaced by one that matches errReadStalled. A timeout of zero returns
// opener's body as is.
func openWithReadStallTimeout(
	ctx context.Context, timeout time.Duration, opener ReaderOpenerAt, pos int64,
) (io.ReadCloser, int64, error) {
	if timeout <= 0 {
		return opener(ctx, pos)
	}
	ctx, cancel := context.WithCancelCause(ctx)
	body, size, err := opener(ctx, pos)
	if err != nil {
		cancel(nil)
		return nil, 0, err
	}
	timer := time.AfterFunc(timeout, func() { cancel(errReadStalled) })
	timer.Stop()
	return &stallTimeoutReader{
		ctx: ctx, cancel: cancel, timer: timer, timeout: timeout, body: body,
	}, size, nil
}

// stallTimeoutReader is the body returned by openWithReadStallTimeout. timer
// runs only during each Read of body, and cancels ctx, the context body was
// opened with, when it fires.
type stallTimeoutReader struct {
	ctx     context.Context
	cancel  context.CancelCauseFunc
	timer   *time.Timer
	timeout time.Duration
	body    io.ReadCloser
}

func (r *stallTimeoutReader) Read(p []byte) (int, error) {
	r.timer.Reset(r.timeout)
	n, err := r.body.Read(p)
	r.timer.Stop()
	if err != nil && err != io.EOF && errors.Is(context.Cause(r.ctx), errReadStalled) {
		// The body's error is usually the cancelled context. Keep it out of the
		// chain so that callers don't take a stall for their own cancellation.
		err = errors.WithSecondaryError(errors.Wrapf(errReadStalled, "no data within %s (%s)",
			r.timeout, ReadStallTimeout.Name()), err)
	}
	return n, err
}

func (r *stallTimeoutReader) Close() error {
	err := r.body.Close()
	r.timer.Stop()
	r.cancel(nil)
	return err
}

// CheckHTTPContentRangeHeader parses Content-Range header and ensures that
// range start offset is the same as the expected 'pos'. It returns the total
// size of the remote object as extracted from the header.
// See https://developer.mozilla.org/en-US/docs/Web/HTTP/Headers/Content-Range
func CheckHTTPContentRangeHeader(h string, pos int64) (int64, error) {
	if len(h) == 0 {
		return 0, errors.New("http server does not honor download resume")
	}

	h = strings.TrimPrefix(h, "bytes ")
	dash := strings.IndexByte(h, '-')
	if dash <= 0 {
		return 0, errors.Errorf("malformed Content-Range header: %s", h)
	}

	resume, err := strconv.ParseInt(h[:dash], 10, 64)
	if err != nil {
		return 0, errors.Errorf("malformed start offset in Content-Range header: %s", h)
	}

	if resume != pos {
		return 0, errors.Errorf(
			"expected resume position %d, found %d instead in Content-Range header: %s",
			pos, resume, h)
	}

	slash := strings.IndexByte(h, '/')
	if slash <= 0 {
		return 0, errors.Errorf("malformed Content-Range header: %s", h)
	}
	size, err := strconv.ParseInt(h[slash+1:], 10, 64)
	if err != nil {
		return 0, errors.Errorf("malformed slash offset in Content-Range header: %s", h)
	}

	return size, nil
}

// BackgroundPipe is a helper for providing a Writer that is backed by a pipe
// that has a background process reading from it. It *must* be Closed().
func BackgroundPipe(
	ctx context.Context, fn func(ctx context.Context, pr io.Reader) error,
) io.WriteCloser {
	pr, pw := io.Pipe()
	w := &backgroundPipe{w: pw, grp: ctxgroup.WithContext(ctx), ctx: ctx}
	w.grp.GoCtx(func(ctx context.Context) error {
		err := fn(ctx, pr)
		if err != nil {
			closeErr := pr.CloseWithError(err)
			err = errors.CombineErrors(err, closeErr)
		} else {
			err = pr.Close()
		}
		return err
	})
	return w
}

type backgroundPipe struct {
	w   *io.PipeWriter
	grp ctxgroup.Group
	ctx context.Context
}

// Write writes to the writer.
func (s *backgroundPipe) Write(p []byte) (int, error) {
	return s.w.Write(p)
}

// Close closes the writer, finishing the write operation.
func (s *backgroundPipe) Close() error {
	err := s.w.CloseWithError(s.ctx.Err())
	return errors.CombineErrors(err, s.grp.Wait())
}

// WriteFile is a helper for writing the content of a Reader to the given path
// of an ExternalStorage.
func WriteFile(ctx context.Context, dest ExternalStorage, basename string, src io.Reader) error {
	var span *tracing.Span
	ctx, span = tracing.ChildSpan(ctx, fmt.Sprintf("%s.WriteFile", dest.Conf().Provider.String()))
	defer span.Finish()

	var cancel context.CancelFunc
	ctx, cancel = context.WithCancel(ctx)
	defer cancel()

	w, err := dest.Writer(ctx, basename)
	if err != nil {
		return errors.Wrap(err, "opening object for writing")
	}
	_, err = io.Copy(w, src)
	if err != nil {
		cancel()
		return errors.CombineErrors(err, w.Close())
	}
	return errors.Wrap(w.Close(), "closing object")
}
