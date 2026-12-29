package push

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	gphotos "github.com/gphotosuploader/google-photos-api-client-go/v3"
	"github.com/gphotosuploader/google-photos-api-client-go/v3/media_items"
	"github.com/gphotosuploader/google-photos-api-client-go/v3/uploader"
	"google.golang.org/api/googleapi"

	"github.com/gphotosuploader/gphotos-uploader-cli/internal/app"
	"github.com/gphotosuploader/gphotos-uploader-cli/internal/config"
	"github.com/gphotosuploader/gphotos-uploader-cli/internal/feedback"
	"github.com/gphotosuploader/gphotos-uploader-cli/internal/log"
	"github.com/gphotosuploader/gphotos-uploader-cli/internal/upload"
)

const (
	uploadsURL = "https://photoslibrary.googleapis.com/v1/uploads"

	maxBatchFiles = 50               // Limit of the API for a single batchCreate call.
	maxBatchBytes = 1 << 30          // Files are only recorded when their batch ends, so keep batches short.
	maxRawBytes   = 32 * 1024 * 1024 // Bigger files use the resumable protocol.
	maxAttempts   = 5
)

// sleep waits between attempts. It's replaced in tests.
var sleep = func(ctx context.Context, d time.Duration) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(d):
		return nil
	}
}

// fileUploader sends the bytes of a file and returns its upload token.
type fileUploader interface {
	UploadFile(ctx context.Context, path string) (string, error)
}

// pushBatches uploads the bytes of several files at once and creates their media items in groups.
// Only files confirmed by Google Photos are tracked as uploaded. It returns the number of them.
func (cmd *PushCmd) pushBatches(ctx context.Context, cli *app.App, up fileUploader, media gphotos.MediaItemsService,
	albumID string, files []upload.FileItem, job config.FolderUploadJob, done, total int, bar *feedback.Progress) (int, error) {
	uploaded := 0
	for _, batch := range splitBatches(files) {
		tokens, errs := uploadBytes(ctx, up, batch, cmd.Workers)

		var items []media_items.SimpleMediaItem
		var sent []upload.FileItem
		for i, file := range batch {
			if isDailyQuota(errs[i]) || errs[i] == nil && tokens[i] == "" {
				continue
			}
			if errs[i] != nil {
				cli.Logger.Failf("Error processing %s: %s", file, errs[i])
				continue
			}
			items = append(items, media_items.SimpleMediaItem{UploadToken: tokens[i], Filename: file.Path})
			sent = append(sent, file)
		}

		created, createErrs := createItems(ctx, media, albumID, items)
		quota := false
		for i, file := range sent {
			if isDailyQuota(createErrs[i]) {
				quota = true
				continue
			}
			if createErrs[i] != nil {
				cli.Logger.Failf("Error processing %s: %s", file, createErrs[i])
				continue
			}
			if created[i] == nil {
				cli.Logger.Failf("Error processing %s: the API did not create a media item", file)
				continue
			}

			if err := cli.FileTracker.MarkAsUploaded(file.Path); err != nil {
				cli.Logger.Warnf("Tracking file as uploaded failed: file=%s, error=%v", file, err)
			}
			if job.DeleteAfterUpload {
				if err := file.Remove(); err != nil {
					cli.Logger.Errorf("Deletion request failed: file=%s, err=%v", file, err)
				}
			}
			uploaded++
			bar.Add(1)
			cli.Logger.Infof("Uploaded (%d/%d): %s", done+uploaded, total, file)
		}

		for _, err := range errs {
			quota = quota || isDailyQuota(err)
		}
		if quota {
			cli.Logger.Failf("returning 'quota exceeded' error")
			return uploaded, &gphotos.ErrDailyQuotaExceeded{}
		}
		if ctx.Err() != nil {
			return uploaded, ctx.Err()
		}
	}
	return uploaded, nil
}

func splitBatches(files []upload.FileItem) [][]upload.FileItem {
	var batches [][]upload.FileItem
	var current []upload.FileItem
	var size int64
	for _, file := range files {
		s := file.Size()
		if len(current) > 0 && (len(current) == maxBatchFiles || size+s > maxBatchBytes) {
			batches = append(batches, current)
			current, size = nil, 0
		}
		current = append(current, file)
		size += s
	}
	if len(current) > 0 {
		batches = append(batches, current)
	}
	return batches
}

// uploadBytes returns a token or an error for every file. Both are empty for files that weren't
// started because the daily quota was exceeded.
func uploadBytes(ctx context.Context, up fileUploader, files []upload.FileItem, workers int) ([]string, []error) {
	tokens, errs := make([]string, len(files)), make([]error, len(files))
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	next := make(chan int)
	var stop sync.Once
	stopped := make(chan struct{})
	var wg sync.WaitGroup
	for w := 0; w < max(workers, 1); w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range next {
				tokens[i], errs[i] = up.UploadFile(ctx, files[i].Path)
				if errs[i] == nil && tokens[i] == "" {
					errs[i] = errors.New("the API returned an empty upload token")
				}
				if isDailyQuota(errs[i]) {
					stop.Do(func() { close(stopped) })
				}
			}
		}()
	}
loop:
	for i := range files {
		select {
		case <-stopped:
			break loop
		default:
		}
		select {
		case next <- i:
		case <-stopped:
			break loop
		}
	}
	close(next)
	wg.Wait()
	return tokens, errs
}

// createItems returns a media item or an error for every item, in the same order. A nil media item
// without an error means that Google Photos rejected it.
func createItems(ctx context.Context, media gphotos.MediaItemsService, albumID string, items []media_items.SimpleMediaItem) ([]*media_items.MediaItem, []error) {
	created, errs := make([]*media_items.MediaItem, len(items)), make([]error, len(items))
	if len(items) == 0 {
		return created, errs
	}

	var result []*media_items.MediaItem
	err := withRetries(ctx, func() error {
		var err error
		result, err = media.CreateManyToAlbum(ctx, albumID, items)
		return err
	})

	switch {
	case err == nil && len(result) == len(items):
		return result, errs
	case err == nil:
		err = fmt.Errorf("the API answered for %d of %d files", len(result), len(items))
	case len(items) > 1 && hasStatus(err, http.StatusBadRequest):
		// The whole request was refused: one bad file must not block the others.
		for i := range items {
			one, oneErrs := createItems(ctx, media, albumID, items[i:i+1])
			created[i], errs[i] = one[0], oneErrs[0]
		}
		return created, errs
	}
	for i := range errs {
		errs[i] = err
	}
	return created, errs
}

func withRetries(ctx context.Context, fn func() error) error {
	for attempt := 1; ; attempt++ {
		err := fn()
		if err == nil || attempt == maxAttempts || ctx.Err() != nil || !isRetryable(err) {
			return err
		}
		wait := time.Duration(1<<attempt) * time.Second
		if hasStatus(err, http.StatusTooManyRequests) {
			wait = time.Duration(attempt) * 30 * time.Second // Google asks to wait 30 seconds or more.
		}
		if err := sleep(ctx, wait); err != nil {
			return err
		}
	}
}

func hasStatus(err error, code int) bool {
	var apiErr *googleapi.Error
	return errors.As(err, &apiErr) && apiErr.Code == code
}

func isDailyQuota(err error) bool {
	var e *gphotos.ErrDailyQuotaExceeded
	return errors.As(err, &e) || err != nil && strings.Contains(err.Error(), "limit 'All requests per day'")
}

// isRetryable reports whether trying again can help: network problems, short reads, 429 and 5xx.
func isRetryable(err error) bool {
	if isDailyQuota(err) || errors.Is(err, os.ErrNotExist) || errors.Is(err, os.ErrPermission) || errors.Is(err, context.Canceled) {
		return false
	}
	var apiErr *googleapi.Error
	if errors.As(err, &apiErr) {
		return apiErr.Code == http.StatusTooManyRequests || apiErr.Code == http.StatusRequestTimeout || apiErr.Code >= 500
	}
	return true
}

// newBatchUploader returns an uploader for --batch.
func newBatchUploader(client *http.Client, store app.UploadSessionTracker, logger log.Logger) (*batchUploader, error) {
	exact := *client
	if exact.Transport == nil {
		exact.Transport = http.DefaultTransport
	}
	exact.Transport = &exactLength{base: exact.Transport}

	r, err := uploader.NewResumableUploader(&exact)
	if err != nil {
		return nil, err
	}
	r.Store = store
	r.Logger = logger
	return &batchUploader{client: client, url: uploadsURL, resumable: r}, nil
}

// batchUploader sends small files with one request and the others with the resumable protocol.
type batchUploader struct {
	client    *http.Client
	url       string
	resumable fileUploader
}

func (u *batchUploader) UploadFile(ctx context.Context, path string) (string, error) {
	var token string
	err := withRetries(ctx, func() error {
		fi, err := os.Stat(path)
		if err != nil {
			return err
		}

		// A stuck connection must end some day: allow 5 minutes plus the time needed at 256 KB/s.
		ctx, cancel := context.WithTimeout(ctx, 5*time.Minute+time.Duration(fi.Size()/(256*1024))*time.Second)
		defer cancel()

		if fi.Size() > maxRawBytes {
			token, err = u.resumable.UploadFile(ctx, path) // Continues an interrupted upload.
			return err
		}
		token, err = u.uploadRaw(ctx, path, fi.Size())
		return err
	})
	return token, err
}

func (u *batchUploader) uploadRaw(ctx context.Context, path string, size int64) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	if int64(len(data)) != size {
		return "", fmt.Errorf("read %d of %d bytes: %w", len(data), size, io.ErrUnexpectedEOF)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.url, bytes.NewReader(data))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("X-Goog-Upload-Content-Type", "application/octet-stream")
	req.Header.Set("X-Goog-Upload-File-Name", filepath.Base(path))
	req.Header.Set("X-Goog-Upload-Protocol", "raw")

	res, err := u.client.Do(req)
	if err != nil {
		return "", err
	}
	defer func() { _ = res.Body.Close() }()
	if err := googleapi.CheckResponse(res); err != nil {
		return "", err
	}
	token, err := io.ReadAll(res.Body)
	return string(token), err
}

// exactLength makes resumable uploads fail when fewer bytes than the size of the file are read,
// instead of sending an incomplete file.
type exactLength struct {
	base http.RoundTripper
}

func (t *exactLength) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Body != nil && strings.HasPrefix(req.Header.Get("X-Goog-Upload-Command"), "upload") {
		size, err1 := strconv.ParseInt(req.Header.Get("Content-Length"), 10, 64)
		offset, err2 := strconv.ParseInt(req.Header.Get("X-Goog-Upload-Offset"), 10, 64)
		if err1 == nil && err2 == nil && size > offset {
			req = req.Clone(req.Context())
			req.ContentLength = size - offset
			req.Body = &exactReader{ReadCloser: req.Body, left: size - offset}
		}
	}
	return t.base.RoundTrip(req)
}

type exactReader struct {
	io.ReadCloser
	left int64
}

func (r *exactReader) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	r.left -= int64(n)
	if err == io.EOF && r.left > 0 {
		return n, fmt.Errorf("the file ended %d bytes too early: %w", r.left, io.ErrUnexpectedEOF)
	}
	return n, err
}
