package push

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	gphotos "github.com/gphotosuploader/google-photos-api-client-go/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/gphotosuploader/gphotos-uploader-cli/internal/app"
	"github.com/gphotosuploader/gphotos-uploader-cli/internal/cli/flags"
	"github.com/gphotosuploader/gphotos-uploader-cli/internal/config"
	"github.com/gphotosuploader/gphotos-uploader-cli/internal/mock"
	"github.com/gphotosuploader/gphotos-uploader-cli/internal/upload"
)

const dailyQuotaBody = `{"error":{"code":429,"message":"Quota exceeded for quota metric 'All requests' and limit 'All requests per day' of service 'photoslibrary.googleapis.com'","status":"RESOURCE_EXHAUSTED"}}`

// fakeAPI implements the upload and batchCreate endpoints of Google Photos.
type fakeAPI struct {
	mu       sync.Mutex
	requests int
	active   int
	peak     int
	creating int
	overlap  bool
	sessions map[string]*session
	tokens   map[string]string // token -> content
	library  []string          // contents of created items
	batches  []int
	fail     func(kind, name string, n int) (int, string) // n counts the requests of that kind and name
	seen     map[string]int
	cutAfter map[string]int64 // break the connection once after this many bytes
}

type session struct {
	name string
	size int64
	data []byte
}

func (f *fakeAPI) RoundTrip(req *http.Request) (*http.Response, error) {
	f.mu.Lock()
	f.requests++
	f.active++
	f.peak = max(f.peak, f.active)
	f.mu.Unlock()
	defer func() { f.mu.Lock(); f.active--; f.mu.Unlock() }()
	time.Sleep(2 * time.Millisecond)

	rec := httptest.NewRecorder()
	rec.Header().Set("Content-Type", "application/json")
	if err := f.serve(rec, req); err != nil {
		return nil, err
	}
	res := rec.Result()
	res.Request = req
	return res, nil
}

func (f *fakeAPI) failure(w *httptest.ResponseRecorder, kind, name string) bool {
	f.mu.Lock()
	f.seen[kind+name]++
	n := f.seen[kind+name]
	f.mu.Unlock()
	if f.fail != nil {
		if code, body := f.fail(kind, name, n); code != 0 {
			w.WriteHeader(code)
			_, _ = w.WriteString(body)
			return true
		}
	}
	return false
}

func (f *fakeAPI) token(content string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	t := fmt.Sprintf("token-%d", len(f.tokens))
	f.tokens[t] = content
	return t
}

func (f *fakeAPI) serve(w *httptest.ResponseRecorder, req *http.Request) error {
	name := req.Header.Get("X-Goog-Upload-File-Name")
	switch {
	case strings.Contains(req.URL.Path, "/session/"):
		s := f.sessions[filepath.Base(req.URL.Path)]
		if req.Header.Get("X-Goog-Upload-Command") == "query" {
			w.Header().Set("X-Goog-Upload-Status", "active")
			w.Header().Set("X-Goog-Upload-Size-Received", strconv.Itoa(len(s.data)))
			return nil
		}
		offset, _ := strconv.Atoi(req.Header.Get("X-Goog-Upload-Offset"))
		s.data = s.data[:offset]
		if cut := f.cutAfter[s.name]; cut > 0 {
			delete(f.cutAfter, s.name)
			part, _ := io.ReadAll(io.LimitReader(req.Body, cut))
			s.data = append(s.data, part...)
			return io.ErrUnexpectedEOF
		}
		rest, err := io.ReadAll(req.Body)
		if err != nil {
			return err
		}
		s.data = append(s.data, rest...)
		_, _ = w.WriteString(f.token(string(s.data)))
	case strings.HasSuffix(req.URL.Path, "/uploads") && req.Header.Get("X-Goog-Upload-Protocol") == "raw":
		data, err := io.ReadAll(req.Body)
		if err != nil {
			return err
		}
		if !f.failure(w, "raw", name) {
			_, _ = w.WriteString(f.token(string(data)))
		}
	case strings.HasSuffix(req.URL.Path, "/uploads"):
		f.mu.Lock()
		id := strconv.Itoa(len(f.sessions))
		f.sessions[id] = &session{name: name}
		f.mu.Unlock()
		w.Header().Set("X-Goog-Upload-URL", "https://photoslibrary.googleapis.com/session/"+id)
	case strings.Contains(req.URL.Path, "batchCreate"):
		f.mu.Lock()
		f.creating++
		f.overlap = f.overlap || f.creating > 1
		f.mu.Unlock()
		defer func() { f.mu.Lock(); f.creating--; f.mu.Unlock() }()
		var body struct {
			NewMediaItems []struct {
				SimpleMediaItem struct{ UploadToken string }
			}
		}
		if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
			return err
		}
		if f.failure(w, "create", "") {
			return nil
		}
		var results []string
		for _, item := range body.NewMediaItems {
			content := f.tokens[item.SimpleMediaItem.UploadToken]
			if strings.HasPrefix(content, "POISON") && len(body.NewMediaItems) > 1 {
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.WriteString(`{"error":{"code":400,"message":"bad item"}}`)
				return nil
			}
			if strings.HasPrefix(content, "POISON") || strings.HasPrefix(content, "REJECT") {
				results = append(results, `{"status":{"code":3,"message":"Failed"}}`)
				continue
			}
			f.library = append(f.library, content)
			results = append(results, `{"status":{"message":"Success"},"mediaItem":{"id":"x","mediaMetadata":{}}}`)
		}
		f.batches = append(f.batches, len(body.NewMediaItems))
		_, _ = w.WriteString(`{"newMediaItemResults":[` + strings.Join(results, ",") + `]}`)
	default:
		return fmt.Errorf("unexpected request %s", req.URL)
	}
	return nil
}

type memorySessions struct{ sync.Map }

func (m *memorySessions) Get(k string) (string, bool) {
	v, ok := m.Load(k)
	if !ok {
		return "", false
	}
	return v.(string), true
}
func (m *memorySessions) Set(k, v string) { m.Store(k, v) }
func (m *memorySessions) Delete(k string) { m.Map.Delete(k) }
func (m *memorySessions) Close()          {}

type batchEnv struct {
	*pushEnv
	api   *fakeAPI
	waits []time.Duration
	files map[string]string
}

func newBatchEnv(t *testing.T, files map[string]string) *batchEnv {
	e := &batchEnv{pushEnv: newPushEnv(t, config.FolderUploadJob{IncludePatterns: []string{"_ALL_FILES_"}}), files: files,
		api: &fakeAPI{sessions: map[string]*session{}, tokens: map[string]string{}, seen: map[string]int{}, cutAfter: map[string]int64{}}}
	for name, content := range files {
		require.NoError(t, os.WriteFile(e.path(name), []byte(content), 0600))
	}
	previous := sleep
	var mu sync.Mutex
	sleep = func(_ context.Context, d time.Duration) error {
		mu.Lock()
		defer mu.Unlock()
		e.waits = append(e.waits, d)
		return nil
	}
	t.Cleanup(func() { sleep = previous })
	return e
}

func (e *batchEnv) run() error {
	client := &http.Client{Transport: e.api}
	photos, err := gphotos.NewClient(client)
	require.NoError(e.t, err)
	photos.Uploader, err = newBatchUploader(client, &memorySessions{}, &mock.Logger{})
	require.NoError(e.t, err)
	cmd := &PushCmd{GlobalFlags: &flags.GlobalFlags{Debug: true}, Batch: true, Workers: 5}
	return cmd.push(context.Background(), e.cli, photos)
}

// assertTracked checks that exactly the files with these names are tracked, and that Google Photos
// has the identical content of each of them.
func (e *batchEnv) assertTracked(names ...string) {
	e.t.Helper()
	assert.ElementsMatch(e.t, e.paths(names...), e.tracker.uploadedPaths())
	for _, n := range names {
		found := false
		for _, content := range e.api.library {
			found = found || content == e.files[n]
		}
		assert.True(e.t, found, "%s isn't identical in the library", n)
	}
}

func manyFiles(n int) (map[string]string, []string) {
	files, names := map[string]string{}, []string{}
	for i := 0; i < n; i++ {
		name := fmt.Sprintf("p%03d é.jpg", i)
		files[name] = fmt.Sprintf("content %d", i)
		names = append(names, name)
	}
	return files, names
}

func big(seed string) string { return strings.Repeat(seed, (maxRawBytes+5000)/len(seed)) }

func TestBatch(t *testing.T) {
	t.Run("Should upload everything with about one request per file", func(t *testing.T) {
		files, names := manyFiles(120)
		e := newBatchEnv(t, files)
		require.NoError(t, e.run())
		e.assertTracked(names...)
		assert.Len(t, e.api.library, 120)
		assert.Equal(t, []int{50, 50, 20}, e.api.batches)
		assert.Equal(t, 123, e.api.requests)
		assert.Greater(t, e.api.peak, 1)
		assert.LessOrEqual(t, e.api.peak, 5)
		assert.False(t, e.api.overlap, "batchCreate calls must not overlap")
	})

	t.Run("Should continue a big file after a broken connection", func(t *testing.T) {
		e := newBatchEnv(t, map[string]string{"v.mp4": big("0123456789abcdef7"), "p.jpg": "photo"})
		e.api.cutAfter["v.mp4"] = 1000003
		require.NoError(t, e.run())
		e.assertTracked("v.mp4", "p.jpg")
		assert.Len(t, e.api.sessions, 1, "the same upload session must be continued")
	})

	t.Run("Should not track a rejected file", func(t *testing.T) {
		e := newBatchEnv(t, map[string]string{"a.jpg": "a", "r.jpg": "REJECT", "b.jpg": "b"})
		require.NoError(t, e.run())
		e.assertTracked("a.jpg", "b.jpg")
		assert.True(t, e.logger.FailfInvoked)
	})

	t.Run("Should not let one bad file block its group", func(t *testing.T) {
		e := newBatchEnv(t, map[string]string{"a.jpg": "a", "r.jpg": "POISON", "b.jpg": "b"})
		require.NoError(t, e.run())
		e.assertTracked("a.jpg", "b.jpg")
	})

	t.Run("Should retry temporary failures", func(t *testing.T) {
		files, names := manyFiles(12)
		e := newBatchEnv(t, files)
		e.api.fail = func(kind, name string, n int) (int, string) {
			switch {
			case kind == "raw" && name == names[3] && n <= 2:
				return 503, "try later"
			case kind == "raw" && name == names[7] && n == 1:
				return 429, `{"error":{"code":429,"message":"Quota exceeded for quota metric 'Write requests' and limit 'Write requests per minute'"}}`
			case kind == "create" && n == 1:
				return 500, "oops"
			}
			return 0, ""
		}
		require.NoError(t, e.run())
		e.assertTracked(names...)
		assert.Len(t, e.api.library, 12)
		assert.Contains(t, e.waits, 30*time.Second)
	})

	t.Run("Should report a file that keeps failing and upload the others", func(t *testing.T) {
		e := newBatchEnv(t, map[string]string{"a.jpg": "a", "bad.jpg": "bad", "b.jpg": "b"})
		e.api.fail = func(kind, name string, _ int) (int, string) {
			if name == "bad.jpg" {
				return 503, "always"
			}
			return 0, ""
		}
		require.NoError(t, e.run())
		e.assertTracked("a.jpg", "b.jpg")
	})

	for _, where := range []string{"raw", "create"} {
		t.Run("Should stop at the daily quota during "+where, func(t *testing.T) {
			files, _ := manyFiles(120)
			e := newBatchEnv(t, files)
			var mu sync.Mutex
			calls := 0
			e.api.fail = func(kind, _ string, _ int) (int, string) {
				mu.Lock()
				defer mu.Unlock()
				if kind == where {
					calls++
				}
				if kind == where && (where == "raw" && calls > 70 || where == "create" && calls > 1) {
					return 429, dailyQuotaBody
				}
				return 0, ""
			}
			var quota *gphotos.ErrDailyQuotaExceeded
			require.ErrorAs(t, e.run(), &quota)
			tracked := e.tracker.uploadedPaths()
			assert.Len(t, tracked, len(e.api.library), "tracked files and the library must match")
			assert.GreaterOrEqual(t, len(tracked), 50)
			assert.Less(t, e.api.requests, 130)
			assert.Empty(t, e.waits, "no waiting for a daily limit")
		})
	}
}

func TestExactLength(t *testing.T) {
	api := &fakeAPI{sessions: map[string]*session{"0": {}}, tokens: map[string]string{}, seen: map[string]int{}}
	req, _ := http.NewRequest("POST", "https://photoslibrary.googleapis.com/session/0", io.NopCloser(strings.NewReader("only this")))
	req.Header.Set("X-Goog-Upload-Command", "upload, finalize")
	req.Header.Set("X-Goog-Upload-Offset", "0")
	req.Header.Set("Content-Length", "1000")

	_, err := (&exactLength{base: api}).RoundTrip(req)

	assert.ErrorIs(t, err, io.ErrUnexpectedEOF)
	assert.Empty(t, api.tokens, "an incomplete file must not get a token")
}

func TestSplitBatches(t *testing.T) {
	sizes := func(sizes ...int64) []int {
		dir := t.TempDir()
		var files []upload.FileItem
		for i, size := range sizes {
			p := filepath.Join(dir, strconv.Itoa(i))
			require.NoError(t, os.WriteFile(p, nil, 0600))
			require.NoError(t, os.Truncate(p, size))
			files = append(files, upload.FileItem{Path: p})
		}
		var got []int
		for _, b := range splitBatches(files) {
			got = append(got, len(b))
		}
		return got
	}

	assert.Empty(t, sizes())
	assert.Equal(t, []int{50, 1}, sizes(make([]int64, 51)...))
	assert.Equal(t, []int{2, 1, 1}, sizes(400<<20, 400<<20, 400<<20, 700<<20))
}

var _ app.UploadSessionTracker = &memorySessions{}
