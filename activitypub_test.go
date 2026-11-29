package writefreely

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/writeas/web-core/activitystreams"
)

var actorTestTable = []struct {
	Name string
	Resp []byte
}{
	{
		"Context as a string",
		[]byte(`{"@context":"https://www.w3.org/ns/activitystreams"}`),
	},
	{
		"Context as a list",
		[]byte(`{"@context":["one string", "two strings"]}`),
	},
}

func TestUnmarshalActor(t *testing.T) {
	for _, tc := range actorTestTable {
		actor := activitystreams.Person{}
		err := unmarshalActor(tc.Resp, &actor)
		if err != nil {
			t.Errorf("%s failed with error %s", tc.Name, err)
		}
	}
}

func TestFollowPendingRetryWritesOneRecord(t *testing.T) {
	if !SQLiteEnabled {
		t.Skip("SQLite support not compiled in; run with `go test -tags sqlite` to run this test")
	}

	app, router := newTemplateTestApp(t, nil)
	u := &User{
		Username:   "blogger",
		HashedPass: []byte("hash"),
	}
	if err := app.db.CreateUser(app.cfg, u, "Blog", ""); err != nil {
		t.Fatalf("create user: %v", err)
	}
	c, err := app.db.GetCollection("blogger")
	if err != nil {
		t.Fatalf("get collection: %v", err)
	}
	c.hostName = app.cfg.App.Host

	var acceptRequests int32
	inbox := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if atomic.AddInt32(&acceptRequests, 1) == 1 {
			http.Error(w, "try again", http.StatusBadGateway)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer inbox.Close()

	actorID := inbox.URL + "/users/alice"
	_, err = app.db.Exec("INSERT INTO remoteusers (actor_id, inbox, shared_inbox) VALUES (?, ?, ?)",
		actorID, inbox.URL+"/inbox", inbox.URL+"/inbox")
	if err != nil {
		t.Fatalf("insert remote user: %v", err)
	}

	oldClient := activityPubClient
	activityPubClient = func() *http.Client {
		return inbox.Client()
	}
	defer func() { activityPubClient = oldClient }()

	follow := map[string]interface{}{
		"@context": activitystreams.Namespace,
		"id":       actorID + "/follows/1",
		"type":     "Follow",
		"actor":    actorID,
		"object":   c.FederatedAccount(),
	}
	body, err := json.Marshal(follow)
	if err != nil {
		t.Fatalf("marshal follow: %v", err)
	}

	postInbox := func() int {
		req := httptest.NewRequest(http.MethodPost, "/api/collections/blogger/inbox", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/activity+json")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		return rec.Code
	}

	// Deliver the same Follow twice. Both requests must return immediately,
	// before any Accept has been sent, and only one follow may be stored.
	for i := 0; i < 2; i++ {
		if code := postInbox(); code != http.StatusOK {
			t.Fatalf("inbox request %d: status = %d, want %d", i+1, code, http.StatusOK)
		}
	}
	if got := atomic.LoadInt32(&acceptRequests); got != 0 {
		t.Fatalf("inbox response waited for Accept: got %d Accept requests", got)
	}
	countRows(t, context.Background(), app.db.DB, 1, "SELECT COUNT(*) FROM remotefollows")
	countRows(t, context.Background(), app.db.DB, 1, "SELECT COUNT(*) FROM remoteusers")
	assertFollowConfirmed(t, app, c.ID, false)

	// The first delivery fails, but the pending follow remains and is retried.
	if err := runActivityPubFollowJobs(app); err != nil {
		t.Fatalf("first Accept retry: %v", err)
	}
	if got := atomic.LoadInt32(&acceptRequests); got != 1 {
		t.Fatalf("Accept attempts after first retry = %d, want 1", got)
	}
	countRows(t, context.Background(), app.db.DB, 1, "SELECT COUNT(*) FROM remotefollows")
	assertFollowConfirmed(t, app, c.ID, false)

	// The retry succeeds and confirms the existing follow instead of adding one.
	if err := runActivityPubFollowJobs(app); err != nil {
		t.Fatalf("second Accept retry: %v", err)
	}
	if got := atomic.LoadInt32(&acceptRequests); got != 2 {
		t.Fatalf("Accept attempts after second retry = %d, want 2", got)
	}
	countRows(t, context.Background(), app.db.DB, 1, "SELECT COUNT(*) FROM remotefollows")
	countRows(t, context.Background(), app.db.DB, 1, "SELECT COUNT(*) FROM remoteusers")
	assertFollowConfirmed(t, app, c.ID, true)
}

func assertFollowConfirmed(t *testing.T, app *App, collectionID int64, want bool) {
	t.Helper()

	var confirmed bool
	err := app.db.QueryRow("SELECT confirmed FROM remotefollows WHERE collection_id = ?", collectionID).Scan(&confirmed)
	if err != nil {
		t.Fatalf("query follow confirmation: %v", err)
	}
	if confirmed != want {
		t.Fatalf("follow confirmed = %t, want %t", confirmed, want)
	}
}
