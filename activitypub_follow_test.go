//go:build sqlite

/*
 * Copyright © 2026 Musing Studio LLC.
 *
 * This file is part of WriteFreely.
 *
 * WriteFreely is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License, included
 * in the LICENSE file in this source code package.
 */

package writefreely

import (
	"bytes"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A Follow must be recorded locally even when delivering the Accept to the
// remote inbox fails at first; the background task retries the Accept, and
// retries must not create duplicate follow records.
func TestFollowRecordedDespiteFailingRemoteInbox(t *testing.T) {
	app := newSignupTestApp(t)
	initActivityPub(app)

	// Allow outbound ActivityPub requests to reach the loopback test
	// server, and speed up the background Accept delivery.
	origDial := apDialContext
	apDialContext = (&net.Dialer{Timeout: 5 * time.Second}).DialContext
	t.Cleanup(func() { apDialContext = origDial })
	origDelay, origAttempts := followAcceptRetryDelay, followAcceptDeliveryAttempts
	followAcceptRetryDelay = 10 * time.Millisecond
	followAcceptDeliveryAttempts = 5
	t.Cleanup(func() {
		followAcceptRetryDelay = origDelay
		followAcceptDeliveryAttempts = origAttempts
	})

	// Remote inbox that fails the first Accept delivery, then accepts.
	var inboxHits int64
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if atomic.AddInt64(&inboxHits, 1) == 1 {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(remote.Close)
	actorID := remote.URL + "/users/bob"

	// Seed the remote follower, so no remote actor fetch is needed.
	_, err := app.db.Exec("INSERT INTO remoteusers (actor_id, inbox, shared_inbox, url) VALUES (?, ?, ?, ?)",
		actorID, remote.URL+"/inbox", remote.URL+"/inbox", actorID)
	require.NoError(t, err)

	// Local user and collection receiving the Follow.
	u := &User{Username: "blog", HashedPass: []byte("not-a-real-password")}
	require.NoError(t, app.db.CreateUser(app.cfg, u, "", ""))

	follow := fmt.Sprintf(`{
		"@context": "https://www.w3.org/ns/activitystreams",
		"type": "Follow",
		"id": "%s/follows/1",
		"actor": "%s",
		"object": "%s"
	}`, remote.URL, actorID, app.cfg.App.Host+"/api/collections/blog")

	req := httptest.NewRequest("POST", "/api/collections/blog/inbox", bytes.NewBufferString(follow))
	req = mux.SetURLVars(req, map[string]string{"alias": "blog"})
	rec := httptest.NewRecorder()
	require.NoError(t, handleFetchCollectionInbox(app, rec, req))
	assert.Equal(t, http.StatusOK, rec.Code)

	// The follow is recorded synchronously, before the Accept is delivered.
	assert.Equal(t, 1, countTableRows(t, app, "remotefollows"))

	// The background task retries the failed Accept delivery.
	require.Eventually(t, func() bool {
		return atomic.LoadInt64(&inboxHits) >= 2
	}, 5*time.Second, 10*time.Millisecond)

	// Retrying the Accept must not create duplicate records.
	assert.Equal(t, 1, countTableRows(t, app, "remotefollows"))
	assert.Equal(t, 1, countTableRows(t, app, "remoteusers"))
}

func countTableRows(t *testing.T, app *App, table string) int {
	t.Helper()
	var n int
	require.NoError(t, app.db.QueryRow("SELECT COUNT(*) FROM "+table).Scan(&n))
	return n
}
