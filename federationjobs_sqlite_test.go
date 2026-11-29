//go:build sqlite

package writefreely

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/guregu/null"
	"github.com/guregu/null/zero"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/writefreely/writefreely/config"
)

func TestFederationDeliveryRetriesWithStableActivityID(t *testing.T) {
	var (
		mu       sync.Mutex
		attempts int
		bodies   [][]byte
	)
	inbox := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}

		mu.Lock()
		attempts++
		bodies = append(bodies, body)
		attempt := attempts
		mu.Unlock()

		if attempt == 1 {
			http.Error(w, "temporarily unavailable", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer inbox.Close()

	previousClient := activityPubHTTPClient
	activityPubHTTPClient = inbox.Client()
	defer func() { activityPubHTTPClient = previousClient }()

	app, _ := newTemplateTestApp(t, func(cfg *config.Config) {
		cfg.App.Federation = true
		cfg.App.Private = false
	})
	collID := seedFederationTestCollection(t, app)
	seedFederationTestFollower(t, app, collID, inbox.URL)

	now := time.Now().UTC().Truncate(time.Second)
	post := &PublicPost{Post: &Post{
		ID:        "fedtest001",
		Slug:      null.StringFrom("fedtest"),
		Font:      "norm",
		Privacy:   1,
		Created:   now,
		Updated:   now,
		Title:     zero.StringFrom("Federation test"),
		Content:   "A post delivered through the retry queue.",
		ViewCount: 0,
	}}
	post.Collection = &CollectionObj{Collection: Collection{
		ID:         collID,
		Alias:      "fedtest",
		Title:      "Federation test",
		Visibility: CollPublic,
		hostName:   app.cfg.App.Host,
		db:         app.db,
	}}

	require.NoError(t, federatePost(app, post, collID, false))
	mu.Lock()
	assert.Zero(t, attempts, "publishing should only enqueue, not contact remote inboxes")
	mu.Unlock()

	var queuedID int64
	var queuedActivityID string
	err := app.db.QueryRow("SELECT id, activity_id FROM federationjobs").Scan(&queuedID, &queuedActivityID)
	require.NoError(t, err)

	jobs, err := getDueFederationJobs(app, 1)
	require.NoError(t, err)
	require.Len(t, jobs, 1)
	deliverFederationJob(app, jobs[0])

	var (
		attemptCount int
		lastError    string
		nextAttempt  time.Time
	)
	err = app.db.QueryRow(`SELECT attempts, last_error, next_attempt
		FROM federationjobs WHERE id = ?`, queuedID).Scan(&attemptCount, &lastError, &nextAttempt)
	require.NoError(t, err)
	assert.Equal(t, 1, attemptCount)
	assert.Contains(t, lastError, "503")
	assert.True(t, nextAttempt.After(time.Now().UTC()))

	_, err = app.db.Exec("UPDATE federationjobs SET next_attempt = ? WHERE id = ?", time.Now().UTC().Add(-time.Second), queuedID)
	require.NoError(t, err)

	jobs, err = getDueFederationJobs(app, 1)
	require.NoError(t, err)
	require.Len(t, jobs, 1)
	deliverFederationJob(app, jobs[0])

	var remaining int
	err = app.db.QueryRow("SELECT COUNT(*) FROM federationjobs").Scan(&remaining)
	require.NoError(t, err)
	assert.Zero(t, remaining)

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, bodies, 2)

	var firstActivityID, secondActivityID string
	for i, body := range bodies {
		var activity struct {
			ID string `json:"id"`
		}
		require.NoError(t, json.Unmarshal(body, &activity))
		if i == 0 {
			firstActivityID = activity.ID
		} else {
			secondActivityID = activity.ID
		}
	}
	assert.Equal(t, queuedActivityID, firstActivityID)
	assert.Equal(t, firstActivityID, secondActivityID)
}

func seedFederationTestCollection(t *testing.T, app *App) int64 {
	t.Helper()
	res, err := app.db.Exec(`INSERT INTO collections
		(alias, title, description, privacy, owner_id, view_count)
		VALUES (?, ?, ?, ?, ?, ?)`,
		"fedtest", "Federation test", "", CollPublic, 1, 0)
	require.NoError(t, err)
	id, err := res.LastInsertId()
	require.NoError(t, err)
	return id
}

func seedFederationTestFollower(t *testing.T, app *App, collID int64, inbox string) {
	t.Helper()
	res, err := app.db.Exec(`INSERT INTO remoteusers
		(actor_id, inbox, shared_inbox, url, handle)
		VALUES (?, ?, ?, ?, ?)`,
		"https://remote.example/users/alice", inbox, "", "https://remote.example/@alice", "alice@remote.example")
	require.NoError(t, err)
	remoteUserID, err := res.LastInsertId()
	require.NoError(t, err)

	_, err = app.db.Exec(`INSERT INTO remotefollows
		(collection_id, remote_user_id, created) VALUES (?, ?, ?)`,
		collID, remoteUserID, time.Now().UTC())
	require.NoError(t, err)
}
