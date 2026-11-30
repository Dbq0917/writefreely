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
	"time"

	"github.com/writeas/web-core/activitystreams"
	"github.com/writeas/web-core/log"
)

func apAddRemoteUser(app *App, t *sql.Tx, fullActor *activitystreams.Person) (int64, error) {
	// Add remote user locally, since it wasn't found before
	res, err := t.Exec("INSERT INTO remoteusers (actor_id, inbox, shared_inbox, url) VALUES (?, ?, ?, ?)", fullActor.ID, fullActor.Inbox, fullActor.Endpoints.SharedInbox, fullActor.URL)
	if err != nil {
		t.Rollback()
		return -1, fmt.Errorf("couldn't add new remoteuser in DB: %v", err)
	}

	remoteUserID, err := res.LastInsertId()
	if err != nil {
		t.Rollback()
		return -1, fmt.Errorf("no lastinsertid for followers, rolling back: %v", err)
	}

	// Add in key
	_, err = t.Exec("INSERT INTO remoteuserkeys (id, remote_user_id, public_key) VALUES (?, ?, ?)", fullActor.PublicKey.ID, remoteUserID, fullActor.PublicKey.PublicKeyPEM)
	if err != nil {
		if !app.db.isDuplicateKeyErr(err) {
			t.Rollback()
			log.Error("Couldn't add follower keys in DB: %v\n", err)
			return -1, fmt.Errorf("couldn't add follower keys in DB: %v", err)
		} else {
			t.Rollback()
			log.Error("Couldn't add follower keys in DB: %v\n", err)
			return -1, fmt.Errorf("couldn't add follower keys in DB: %v", err)
		}
	}

	return remoteUserID, nil
}

func (db *datastore) InsertAPDelivery(d *APDelivery) error {
	res, err := db.Exec("INSERT INTO apdeliveries (post_id, collection_id, inbox, activity, attempts, next_attempt, created) VALUES (?, ?, ?, ?, ?, ?, ?)", d.PostID, d.CollectionID, d.Inbox, d.Activity, d.Attempts, d.NextAttempt, d.Created)
	if err != nil {
		return err
	}
	jobID, err := res.LastInsertId()
	if err != nil {
		log.Error("[apdeliver] Couldn't get last insert ID! %s", err)
	}
	log.Info("[apdeliver] Queued job #%d for post %s to %s", jobID, d.PostID, d.Inbox)
	return nil
}

func (db *datastore) GetDueAPDeliveries(now time.Time, limit int) ([]*APDelivery, error) {
	rows, err := db.Query("SELECT id, post_id, collection_id, inbox, activity, attempts, next_attempt, last_error, created FROM apdeliveries WHERE next_attempt <= ? ORDER BY next_attempt ASC LIMIT ?", now, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	deliveries := []*APDelivery{}
	for rows.Next() {
		d := &APDelivery{}
		var lastErr sql.NullString
		err = rows.Scan(&d.ID, &d.PostID, &d.CollectionID, &d.Inbox, &d.Activity, &d.Attempts, &d.NextAttempt, &lastErr, &d.Created)
		if err != nil {
			log.Error("[apdeliver] Couldn't scan delivery row: %v", err)
			continue
		}
		d.LastError = lastErr.String
		deliveries = append(deliveries, d)
	}
	return deliveries, nil
}

func (db *datastore) RescheduleAPDelivery(id int64, attempts int, nextAttempt time.Time, lastErr string) error {
	_, err := db.Exec("UPDATE apdeliveries SET attempts = ?, next_attempt = ?, last_error = ? WHERE id = ?", attempts, nextAttempt, lastErr, id)
	return err
}

func (db *datastore) DeleteAPDelivery(id int64) error {
	_, err := db.Exec("DELETE FROM apdeliveries WHERE id = ?", id)
	return err
}

func (db *datastore) DeleteAPDeliveriesForPost(postID string) error {
	_, err := db.Exec("DELETE FROM apdeliveries WHERE post_id = ?", postID)
	return err
}
