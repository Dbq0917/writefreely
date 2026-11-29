/*
 * Copyright © 2024 Musing Studio LLC.
 *
 * This file is part of WriteFreely.
 *
 * WriteFreely is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License, included
 * in the LICENSE file in this source code package.
 */

package writefreely

import (
	"database/sql"
	"fmt"

	"github.com/writeas/web-core/activitystreams"
	"github.com/writeas/web-core/log"
)

func apAddRemoteUser(app *App, t *sql.Tx, fullActor *activitystreams.Person) (int64, error) {
	// Add remote user locally, since it wasn't found before
	var remoteUserID int64
	res, err := t.Exec("INSERT INTO remoteusers (actor_id, inbox, shared_inbox, url) VALUES (?, ?, ?, ?)", fullActor.ID, fullActor.Inbox, fullActor.Endpoints.SharedInbox, fullActor.URL)
	if err != nil {
		if !app.db.isDuplicateKeyErr(err) {
			t.Rollback()
			return -1, fmt.Errorf("couldn't add new remoteuser in DB: %v", err)
		}

		// Another Follow (or another activity) may have added this actor
		// first. Reuse that row instead of failing the whole activity.
		err = t.QueryRow("SELECT id FROM remoteusers WHERE actor_id = ?", fullActor.ID).Scan(&remoteUserID)
		if err != nil {
			t.Rollback()
			return -1, fmt.Errorf("couldn't get existing remoteuser in DB: %v", err)
		}
	} else {
		remoteUserID, err = res.LastInsertId()
		if err != nil {
			t.Rollback()
			return -1, fmt.Errorf("no lastinsertid for followers, rolling back: %v", err)
		}
	}

	// Add in key
	if fullActor.PublicKey.ID != "" {
		_, err = t.Exec("INSERT INTO remoteuserkeys (id, remote_user_id, public_key) VALUES (?, ?, ?)", fullActor.PublicKey.ID, remoteUserID, fullActor.PublicKey.PublicKeyPEM)
		if err != nil && !app.db.isDuplicateKeyErr(err) {
			t.Rollback()
			log.Error("Couldn't add follower keys in DB: %v\n", err)
			return -1, fmt.Errorf("couldn't add follower keys in DB: %v", err)
		}
	}

	return remoteUserID, nil
}

// apAddPendingFollow stores a Follow locally before its Accept activity has
// been delivered. This makes the new follower visible immediately and leaves a
// durable record that the background Accept worker can retry after failures or
// restarts. A repeated Follow updates the existing row instead of inserting a
// second one.
func apAddPendingFollow(app *App, c *Collection, fullActor *activitystreams.Person, remoteUser *RemoteUser, followID, acceptID string) error {
	t, err := app.db.Begin()
	if err != nil {
		return fmt.Errorf("unable to start transaction: %v", err)
	}
	defer t.Rollback()

	var followerID int64
	if remoteUser != nil {
		followerID = remoteUser.ID
	} else {
		followerID, err = apAddRemoteUser(app, t, fullActor)
		if err != nil {
			return err
		}
	}

	_, err = t.Exec("INSERT INTO remotefollows (collection_id, remote_user_id, created, confirmed, follow_id, accept_id) VALUES (?, ?, "+app.db.now()+", 0, ?, ?)", c.ID, followerID, followID, acceptID)
	if err != nil {
		if !app.db.isDuplicateKeyErr(err) {
			return fmt.Errorf("couldn't add pending follower in DB: %v", err)
		}

		_, err = t.Exec("UPDATE remotefollows SET confirmed = 0, follow_id = ?, accept_id = ? WHERE collection_id = ? AND remote_user_id = ?", followID, acceptID, c.ID, followerID)
		if err != nil {
			return fmt.Errorf("couldn't update pending follower in DB: %v", err)
		}
	}

	if err = t.Commit(); err != nil {
		return fmt.Errorf("rolling back after Commit(): %v", err)
	}
	return nil
}

type APFollowJob struct {
	CollectionID int64
	RemoteUserID int64
	ActorID      string
	Inbox        string
	FollowID     string
	AcceptID     string
}

func (db *datastore) GetPendingAPFollows(limit int) ([]*APFollowJob, error) {
	query := `SELECT f.collection_id, f.remote_user_id, u.actor_id, u.inbox, f.follow_id, f.accept_id
FROM remotefollows f
INNER JOIN remoteusers u
  ON f.remote_user_id = u.id
WHERE f.confirmed = 0
ORDER BY f.created ASC`
	args := []interface{}{}
	if limit > 0 {
		query += " LIMIT ?"
		args = append(args, limit)
	}

	rows, err := db.Query(query, args...)
	if err != nil {
		log.Error("Failed selecting pending ActivityPub follows: %v", err)
		return nil, err
	}
	defer rows.Close()

	jobs := []*APFollowJob{}
	for rows.Next() {
		job := &APFollowJob{}
		var followID, acceptID sql.NullString
		err = rows.Scan(&job.CollectionID, &job.RemoteUserID, &job.ActorID, &job.Inbox, &followID, &acceptID)
		if err != nil {
			log.Error("Failed scanning pending ActivityPub follow: %v", err)
			return nil, err
		}
		job.FollowID = followID.String
		job.AcceptID = acceptID.String
		jobs = append(jobs, job)
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	return jobs, nil
}

func (db *datastore) MarkAPFollowConfirmed(collectionID, remoteUserID int64, acceptID string) error {
	_, err := db.Exec("UPDATE remotefollows SET confirmed = 1 WHERE collection_id = ? AND remote_user_id = ? AND accept_id = ?", collectionID, remoteUserID, acceptID)
	return err
}
