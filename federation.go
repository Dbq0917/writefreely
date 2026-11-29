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
	"database/sql"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/writeas/web-core/log"
)

const (
	federationDeliveryBatchSize = 50
	federationQueueInterval     = time.Second
)

var federationQueueMutex sync.Mutex

type federationDelivery struct {
	ID         int64
	KeyID      string
	PrivateKey []byte
	Inbox      string
	Payload    []byte
	Attempts   int
}

func (db *datastore) InsertFederationDelivery(t *sql.Tx, keyID string, privateKey []byte, inbox string, payload []byte) error {
	_, err := t.Exec("INSERT INTO federationdeliveries (key_id, private_key, inbox, payload, attempts, next_attempt, created) VALUES (?, ?, ?, ?, 0, "+db.now()+", "+db.now()+")",
		keyID, privateKey, inbox, payload)
	return err
}

func (db *datastore) GetDueFederationDeliveries(limit int) ([]*federationDelivery, error) {
	rows, err := db.Query("SELECT id, key_id, private_key, inbox, payload, attempts FROM federationdeliveries WHERE next_attempt <= "+db.now()+" ORDER BY id ASC LIMIT ?", limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	jobs := []*federationDelivery{}
	for rows.Next() {
		j := &federationDelivery{}
		err = rows.Scan(&j.ID, &j.KeyID, &j.PrivateKey, &j.Inbox, &j.Payload, &j.Attempts)
		if err != nil {
			return nil, err
		}
		jobs = append(jobs, j)
	}
	return jobs, rows.Err()
}

func (db *datastore) RetryFederationDelivery(id int64, attempts int, lastErr error) error {
	delay := int(federationRetryDelay(attempts).Seconds())
	_, err := db.Exec("UPDATE federationdeliveries SET attempts = ?, next_attempt = "+db.dateAdd(delay, "SECOND")+", last_error = ? WHERE id = ?",
		attempts, lastErr.Error(), id)
	return err
}

func (db *datastore) DeleteFederationDelivery(id int64) error {
	_, err := db.Exec("DELETE FROM federationdeliveries WHERE id = ?", id)
	return err
}

func (db *datastore) HasFederationDeliveries() (bool, error) {
	var one int
	err := db.QueryRow("SELECT 1 FROM federationdeliveries LIMIT 1").Scan(&one)
	switch {
	case err == sql.ErrNoRows:
		return false, nil
	case err != nil:
		return false, err
	}
	return true, nil
}

func federationRetryDelay(attempts int) time.Duration {
	switch {
	case attempts <= 1:
		return time.Second
	case attempts == 2:
		return 5 * time.Second
	case attempts == 3:
		return 15 * time.Second
	case attempts == 4:
		return time.Minute
	case attempts == 5:
		return 5 * time.Minute
	case attempts == 6:
		return 30 * time.Minute
	case attempts == 7:
		return 2 * time.Hour
	default:
		return 6 * time.Hour
	}
}

// startFederationDeliveryQueue periodically retries any queued ActivityPub
// deliveries. Jobs are persisted before the local deletion commits, so they
// survive restarts and can be retried without the original account data.
func startFederationDeliveryQueue(app *App) {
	go func() {
		for {
			processDueFederationDeliveries(app)
			time.Sleep(federationQueueInterval)
		}
	}()
}

// kickFederationDeliveryQueue makes a best effort to deliver queued activities
// immediately without delaying the caller.
func kickFederationDeliveryQueue(app *App) {
	if app == nil {
		return
	}
	go drainFederationDeliveryQueue(app)
}

func drainFederationDeliveryQueue(app *App) {
	for {
		processDueFederationDeliveries(app)
		queued, err := app.db.HasFederationDeliveries()
		if err != nil {
			log.Error("[federation] Unable to check queued deliveries: %v", err)
			return
		}
		if !queued {
			return
		}
		time.Sleep(federationQueueInterval)
	}
}

func processDueFederationDeliveries(app *App) {
	if app == nil || app.db == nil {
		return
	}
	hostName := ""
	if app.cfg != nil {
		hostName = app.cfg.App.Host
	}

	federationQueueMutex.Lock()
	defer federationQueueMutex.Unlock()

	for {
		jobs, err := app.db.GetDueFederationDeliveries(federationDeliveryBatchSize)
		if err != nil {
			log.Error("[federation] Unable to get queued deliveries: %v", err)
			return
		}
		if len(jobs) == 0 {
			return
		}

		for _, j := range jobs {
			err = makeActivityPostSigned(hostName, j.KeyID, j.PrivateKey, j.Inbox, json.RawMessage(j.Payload))
			if err != nil {
				log.Error("[federation] Delivery to %s failed (attempt %d): %v", j.Inbox, j.Attempts+1, err)
				if retryErr := app.db.RetryFederationDelivery(j.ID, j.Attempts+1, err); retryErr != nil {
					log.Error("[federation] Unable to reschedule delivery %d: %v", j.ID, retryErr)
					return
				}
				continue
			}
			if err := app.db.DeleteFederationDelivery(j.ID); err != nil {
				log.Error("[federation] Unable to delete completed delivery %d: %v", j.ID, err)
				return
			}
		}

		if len(jobs) < federationDeliveryBatchSize {
			return
		}
	}
}

func federationJobPayload(v interface{}) ([]byte, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("marshal activity: %v", err)
	}
	return b, nil
}
