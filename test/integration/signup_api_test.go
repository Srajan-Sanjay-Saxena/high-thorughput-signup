//go:build integration

package integration

// End-to-end: HTTP request → Gin handler → service → shard queue → worker → Postgres,
// with two real shard databases.

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"

	"high-throughput-signup/internal/config"
	"high-throughput-signup/internal/handler"
	"high-throughput-signup/internal/queue"
	"high-throughput-signup/internal/service"
	"high-throughput-signup/internal/shard"
)

type app struct {
	router   *gin.Engine
	shards   []*gorm.DB
	queues   map[int]*queue.Queue
	registry *shard.ShardRegistry
	ids      *shard.UserIDGenerator
}

type appOptions struct {
	queue          config.QueueConfig
	requestTimeout time.Duration
	startQueues    bool
}

func defaultOptions() appOptions {
	return appOptions{queue: queueConfig(), requestTimeout: 3 * time.Second, startQueues: true}
}

// newApp wires the service the same way cmd/server does, on two fresh shard databases.
func newApp(t *testing.T, opts appOptions) *app {
	t.Helper()
	gin.SetMode(gin.TestMode)

	a := &app{queues: map[int]*queue.Queue{}}
	conns := make([]*shard.ShardConnections, 0, 2)
	for id := range 2 {
		db := newDB(t, true)
		a.shards = append(a.shards, db)
		conns = append(conns, &shard.ShardConnections{ID: id, Writer: db})

		q := queue.NewQueue(opts.queue, 2, db)
		if opts.startQueues {
			startQueue(t, q)
		}
		a.queues[id] = q
	}

	a.registry = shard.NewShardRegistry(1024, conns)
	a.ids = shard.NewUserIDGenerator(testSecret)

	h := handler.NewSignupHandler(service.NewSignupService(a.ids, a.registry, a.queues), opts.requestTimeout)
	a.router = gin.New()
	a.router.POST("/signup", h.Signup)
	return a
}

type signupResponse struct {
	UserID string `json:"user_id"`
	Error  string `json:"error"`
}

func (a *app) signup(t *testing.T, sub, email string) (int, signupResponse, http.Header) {
	t.Helper()
	body, _ := json.Marshal(map[string]string{"google_sub": sub, "email": email, "name": "N"})
	req := httptest.NewRequest(http.MethodPost, "/signup", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")

	rec := httptest.NewRecorder()
	a.router.ServeHTTP(rec, req)

	var resp signupResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &resp)
	return rec.Code, resp, rec.Header()
}

func (a *app) totalUsers(t *testing.T) int64 {
	var n int64
	for _, db := range a.shards {
		n += countUsers(t, db)
	}
	return n
}

// ---------- happy path ----------

func TestSignupAPI_CreatesUserOnTheRightShard(t *testing.T) {
	a := newApp(t, defaultOptions())

	code, resp, _ := a.signup(t, "1001", "a@x.com")
	if code != http.StatusCreated {
		t.Fatalf("status = %d (%s), want 201", code, resp.Error)
	}

	wantID := a.ids.Generate("1001")
	if resp.UserID != wantID {
		t.Fatalf("user_id = %q, want HMAC-derived %q", resp.UserID, wantID)
	}

	home := a.registry.GetShardID(wantID)
	for id, db := range a.shards {
		want := int64(0)
		if id == home {
			want = 1
		}
		if n := countUsers(t, db); n != want {
			t.Fatalf("shard %d has %d rows, want %d (user belongs to shard %d)", id, n, want, home)
		}
	}
}

func TestSignupAPI_SpreadsUsersAcrossShards(t *testing.T) {
	a := newApp(t, defaultOptions())

	var wg sync.WaitGroup
	codes := make([]int, 100)
	for i := range codes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			codes[i], _, _ = a.signup(t, fmt.Sprintf("sub-%d", i), fmt.Sprintf("u%d@x.com", i))
		}()
	}
	wg.Wait()

	for i, c := range codes {
		if c != http.StatusCreated {
			t.Fatalf("request %d: status %d, want 201", i, c)
		}
	}
	if n := a.totalUsers(t); n != 100 {
		t.Fatalf("total rows = %d, want 100", n)
	}
	for id, db := range a.shards {
		if countUsers(t, db) == 0 {
			t.Fatalf("shard %d got no users: routing is not spreading", id)
		}
	}
}

// ---------- idempotency ----------

func TestSignupAPI_DoubleClickReturnsTheSameUser(t *testing.T) {
	a := newApp(t, defaultOptions())

	var wg sync.WaitGroup
	results := make([]signupResponse, 2)
	codes := make([]int, 2)
	for i := range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			codes[i], results[i], _ = a.signup(t, "same-google-account", "same@x.com")
		}()
	}
	wg.Wait()

	for i := range 2 {
		if codes[i] != http.StatusCreated {
			t.Fatalf("request %d: status %d, want 201", i, codes[i])
		}
	}
	if results[0].UserID != results[1].UserID {
		t.Fatalf("double-click produced two ids: %q vs %q", results[0].UserID, results[1].UserID)
	}
	if n := a.totalUsers(t); n != 1 {
		t.Fatalf("total rows = %d, want exactly 1", n)
	}
}

// ---------- errors ----------

func TestSignupAPI_InvalidBodyIs400(t *testing.T) {
	a := newApp(t, defaultOptions())

	if code, _, _ := a.signup(t, "", "not-an-email"); code != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400", code)
	}
}

func TestSignupAPI_NoResultInTimeIs504(t *testing.T) {
	opts := defaultOptions()
	opts.startQueues = false // nobody consumes the queue
	opts.requestTimeout = 200 * time.Millisecond
	a := newApp(t, opts)

	code, _, _ := a.signup(t, "1001", "a@x.com")
	if code != http.StatusGatewayTimeout {
		t.Fatalf("status = %d, want 504", code)
	}
}

func TestSignupAPI_FullQueueIs503WithRetryAfter(t *testing.T) {
	opts := defaultOptions()
	opts.startQueues = false
	opts.queue.Capacity = 1
	opts.requestTimeout = 300 * time.Millisecond
	a := newApp(t, opts)

	// Fill the one slot of whichever shard queue this user maps to...
	sub := "fills-the-slot"
	var filler sync.WaitGroup
	filler.Add(1)
	go func() {
		defer filler.Done()
		a.signup(t, sub, "fill@x.com") // times out with 504: nobody consumes the queue
	}()
	defer filler.Wait()
	time.Sleep(50 * time.Millisecond)

	// ...then a second request for the same shard finds it full.
	code, _, header := a.signup(t, sub, "fill@x.com")
	if code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", code)
	}
	if header.Get("Retry-After") == "" {
		t.Fatal("503 must carry Retry-After")
	}
}

func TestSignupAPI_ShuttingDownIs503(t *testing.T) {
	a := newApp(t, defaultOptions())
	for _, q := range a.queues {
		q.BeginShutdown()
	}

	code, _, header := a.signup(t, "1001", "a@x.com")
	if code != http.StatusServiceUnavailable || header.Get("Retry-After") == "" {
		t.Fatalf("status = %d, Retry-After = %q; want 503 with Retry-After", code, header.Get("Retry-After"))
	}
}
