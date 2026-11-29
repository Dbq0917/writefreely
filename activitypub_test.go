package writefreely

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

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

func TestDeleteAccountFederatesDeletes(t *testing.T) {
	app, _ := newTemplateTestApp(t, nil)
	u, coll, post := createTemplateTestUser(t, app, "apdelete")

	// Materialize the collection keys before deletion, as they would be for a
	// blog that has already federated.
	if pub, _ := app.db.GetAPActorKeys(coll.ID); len(pub) == 0 {
		t.Fatal("expected collection keys")
	}

	var mu sync.Mutex
	deliveries := []map[string]interface{}{}
	done := make(chan struct{})
	var once sync.Once
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read inbox request: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		activity := map[string]interface{}{}
		if err := json.Unmarshal(body, &activity); err != nil {
			t.Errorf("decode inbox activity: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		deliveries = append(deliveries, activity)
		n := len(deliveries)
		mu.Unlock()

		// Keep the first request open long enough to prove deletion doesn't
		// wait for remote inboxes.
		if n == 1 {
			time.Sleep(600 * time.Millisecond)
		}
		if n >= 3 {
			once.Do(func() { close(done) })
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()

	oldClient := activityPubHTTPClient
	activityPubHTTPClient = server.Client()
	defer func() { activityPubHTTPClient = oldClient }()

	addFakeInboxFollow(t, app, coll.ID, server.URL, "alice@remote.example")

	start := time.Now()
	if err := app.db.DeleteAccount(u.ID); err != nil {
		t.Fatalf("delete account: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("DeleteAccount blocked on remote delivery for %s", elapsed)
	}
	assertAccountDeletedLocally(t, app, u.ID, coll.ID, post.ID)

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for federated deletes")
	}

	mu.Lock()
	defer mu.Unlock()
	var gotCollection, gotPost, gotActor bool
	for _, activity := range deliveries {
		if activity["type"] != "Delete" {
			continue
		}
		id, _ := activity["id"].(string)
		switch {
		case strings.HasSuffix(id, "#DeleteCollection"):
			gotCollection = true
		case strings.HasSuffix(id, "#DeleteActor"):
			gotActor = true
		case strings.HasSuffix(id, "#Delete"):
			obj, _ := activity["object"].(map[string]interface{})
			if objID, _ := obj["id"].(string); strings.Contains(objID, "/api/posts/"+post.ID) {
				gotPost = true
			}
		}
	}
	if !gotCollection || !gotPost || !gotActor {
		t.Fatalf("missing federated deletes: collection=%v post=%v actor=%v (got %d deliveries)",
			gotCollection, gotPost, gotActor, len(deliveries))
	}
	waitForFederationQueueEmpty(t, app)
}

func TestFederationDeliveryRetries(t *testing.T) {
	app, _ := newTemplateTestApp(t, nil)
	u, coll, _ := createTemplateTestUser(t, app, "apretry")

	var mu sync.Mutex
	failures := map[string]bool{}
	succeeded := map[string]bool{}
	done := make(chan struct{})
	var once sync.Once
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		activity := struct {
			ID string `json:"id"`
		}{}
		if err := json.Unmarshal(body, &activity); err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}

		mu.Lock()
		if !failures[activity.ID] {
			failures[activity.ID] = true
			mu.Unlock()
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		succeeded[activity.ID] = true
		n := len(succeeded)
		mu.Unlock()

		if n >= 3 {
			once.Do(func() { close(done) })
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer server.Close()

	oldClient := activityPubHTTPClient
	activityPubHTTPClient = server.Client()
	defer func() { activityPubHTTPClient = oldClient }()

	addFakeInboxFollow(t, app, coll.ID, server.URL, "bob@remote.example")

	if err := app.db.DeleteAccount(u.ID); err != nil {
		t.Fatalf("delete account: %v", err)
	}

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for retried federated deletes")
	}

	waitForFederationQueueEmpty(t, app)
}

func waitForFederationQueueEmpty(t *testing.T, app *App) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		var queued int
		if err := app.db.QueryRow("SELECT COUNT(*) FROM federationdeliveries").Scan(&queued); err != nil {
			t.Fatalf("count queued deliveries: %v", err)
		}
		if queued == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d deliveries still queued after retries", queued)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func addFakeInboxFollow(t *testing.T, app *App, collectionID int64, inbox, handle string) int64 {
	t.Helper()
	actorID := "https://" + strings.SplitN(handle, "@", 2)[1] + "/users/" + strings.SplitN(handle, "@", 2)[0]
	res, err := app.db.Exec("INSERT INTO remoteusers (actor_id, inbox, shared_inbox, url, handle) VALUES (?, ?, ?, ?, ?)",
		actorID, inbox, "", "", handle)
	if err != nil {
		t.Fatalf("insert remote user: %v", err)
	}
	remoteID, err := res.LastInsertId()
	if err != nil {
		t.Fatalf("remote user ID: %v", err)
	}
	_, err = app.db.Exec("INSERT INTO remotefollows (collection_id, remote_user_id, created) VALUES (?, ?, "+app.db.now()+")", collectionID, remoteID)
	if err != nil {
		t.Fatalf("insert remote follow: %v", err)
	}
	return remoteID
}

func assertAccountDeletedLocally(t *testing.T, app *App, userID, collectionID int64, postID string) {
	t.Helper()
	queries := []struct {
		name  string
		query string
		arg   interface{}
	}{
		{"user", "SELECT COUNT(*) FROM users WHERE id = ?", userID},
		{"collection", "SELECT COUNT(*) FROM collections WHERE id = ?", collectionID},
		{"post", "SELECT COUNT(*) FROM posts WHERE id = ?", postID},
		{"remote follows", "SELECT COUNT(*) FROM remotefollows WHERE collection_id = ?", collectionID},
		{"collection keys", "SELECT COUNT(*) FROM collectionkeys WHERE collection_id = ?", collectionID},
	}
	for _, q := range queries {
		var count int
		if err := app.db.QueryRow(q.query, q.arg).Scan(&count); err != nil {
			t.Fatalf("count %s: %v", q.name, err)
		}
		if count != 0 {
			t.Fatalf("%s still present after deletion", q.name)
		}
	}
}
