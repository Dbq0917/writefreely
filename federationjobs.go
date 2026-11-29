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
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"

	"github.com/writeas/web-core/activitystreams"
	"github.com/writeas/web-core/log"
)

const (
	federationWorkerCount   = 4
	federationBatchSize     = 16
	federationClaimLease    = 30 * time.Second
	federationPollInterval  = time.Second
	federationErrorMaxBytes = 1024
)

var federationRetryDelays = []time.Duration{
	30 * time.Second,
	time.Minute,
	5 * time.Minute,
	15 * time.Minute,
	30 * time.Minute,
	time.Hour,
}

type FederationJob struct {
	ID           int64
	CollectionID int64
	PostID       string
	Inbox        string
	ActivityID   string
	Payload      []byte
	Attempts     int
	NextAttempt  time.Time
	LastError    sql.NullString
}

type federationDelivery struct {
	inbox    string
	activity *activitystreams.Activity
}

func startFederationQueue(app *App) {
	sem := make(chan struct{}, federationWorkerCount)
	ticker := time.NewTicker(federationPollInterval)
	defer ticker.Stop()

	for {
		runFederationQueueOnce(app, sem)
		<-ticker.C
	}
}

func runFederationQueueOnce(app *App, sem chan struct{}) {
	available := cap(sem) - len(sem)
	if available <= 0 {
		return
	}
	if available > federationBatchSize {
		available = federationBatchSize
	}

	jobs, err := getDueFederationJobs(app, available)
	if err != nil {
		log.Error("[federation] Unable to fetch delivery jobs: %v", err)
		return
	}

	for _, job := range jobs {
		select {
		case sem <- struct{}{}:
			go func(job *FederationJob) {
				defer func() { <-sem }()
				deliverFederationJob(app, job)
			}(job)
		default:
			return
		}
	}
}

func getDueFederationJobs(app *App, limit int) ([]*FederationJob, error) {
	now := time.Now().UTC()
	rows, err := app.db.Query(`SELECT j.id, j.collection_id, j.post_id, j.inbox, j.activity_id,
			j.payload, j.attempts, j.next_attempt, j.last_error
		FROM federationjobs j
		WHERE j.next_attempt <= ?
		  AND NOT EXISTS (
			SELECT 1 FROM federationjobs earlier
			WHERE earlier.post_id = j.post_id
			  AND earlier.inbox = j.inbox
			  AND earlier.id < j.id
		  )
		ORDER BY j.id ASC
		LIMIT ?`, now, limit)
	if err != nil {
		return nil, err
	}

	candidates := []*FederationJob{}
	for rows.Next() {
		job := &FederationJob{}
		if err := rows.Scan(&job.ID, &job.CollectionID, &job.PostID, &job.Inbox,
			&job.ActivityID, &job.Payload, &job.Attempts, &job.NextAttempt,
			&job.LastError); err != nil {
			rows.Close()
			return nil, err
		}
		candidates = append(candidates, job)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}

	jobs := []*FederationJob{}
	for _, job := range candidates {
		if claimFederationJob(app, job, now) {
			jobs = append(jobs, job)
		}
	}
	return jobs, nil
}

func claimFederationJob(app *App, job *FederationJob, now time.Time) bool {
	res, err := app.db.Exec(`UPDATE federationjobs
		SET attempts = attempts + 1, next_attempt = ?
		WHERE id = ? AND next_attempt <= ?`,
		now.Add(federationClaimLease), job.ID, now)
	if err != nil {
		log.Error("[federation] Unable to claim job #%d: %v", job.ID, err)
		return false
	}
	affected, err := res.RowsAffected()
	if err != nil {
		log.Error("[federation] Unable to read claim result for job #%d: %v", job.ID, err)
		return false
	}
	if affected == 0 {
		return false
	}
	job.Attempts++
	return true
}

func deliverFederationJob(app *App, job *FederationJob) {
	coll, err := app.db.GetCollectionByID(job.CollectionID)
	if err == nil {
		coll.hostName = app.cfg.App.Host
		actor := coll.PersonObject(job.CollectionID)
		err = makeActivityPost(app.cfg.App.Host, actor, job.Inbox, json.RawMessage(job.Payload))
	}
	if err != nil {
		failFederationJob(app, job, err)
		return
	}

	if err := deleteFederationJob(app, job.ID); err != nil {
		log.Error("[federation] Delivered %s to %s, but couldn't delete job #%d: %v",
			job.ActivityID, job.Inbox, job.ID, err)
		return
	}
	if job.Attempts > 1 {
		log.Info("[federation] Delivered %s to %s after %d attempts",
			job.ActivityID, job.Inbox, job.Attempts)
	}
}

func failFederationJob(app *App, job *FederationJob, deliveryErr error) {
	delay := federationRetryDelay(job.Attempts)
	nextAttempt := time.Now().UTC().Add(delay)
	lastError := truncateFederationError(deliveryErr.Error())
	_, err := app.db.Exec(`UPDATE federationjobs
		SET next_attempt = ?, last_error = ?
		WHERE id = ?`, nextAttempt, lastError, job.ID)
	if err != nil {
		log.Error("[federation] Delivery of %s to %s failed (attempt %d): %v; "+
			"additionally, couldn't schedule retry: %v",
			job.ActivityID, job.Inbox, job.Attempts, deliveryErr, err)
		return
	}

	log.Error("[federation] Delivery of %s to %s failed (attempt %d): %v; retrying in %s",
		job.ActivityID, job.Inbox, job.Attempts, deliveryErr, delay)
}

func federationRetryDelay(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	idx := attempt - 1
	if idx >= len(federationRetryDelays) {
		idx = len(federationRetryDelays) - 1
	}
	return federationRetryDelays[idx]
}

func truncateFederationError(msg string) string {
	if len(msg) <= federationErrorMaxBytes {
		return msg
	}
	return msg[:federationErrorMaxBytes]
}

func deleteFederationJob(app *App, id int64) error {
	_, err := app.db.Exec("DELETE FROM federationjobs WHERE id = ?", id)
	return err
}

func enqueueFederationDeliveries(app *App, postID string, collID int64, deliveries []*federationDelivery) error {
	if len(deliveries) == 0 {
		return nil
	}

	t, err := app.db.Begin()
	if err != nil {
		return err
	}

	now := time.Now().UTC()
	for _, delivery := range deliveries {
		payload, err := json.Marshal(delivery.activity)
		if err != nil {
			t.Rollback()
			return err
		}
		_, err = t.Exec(`INSERT INTO federationjobs
			(collection_id, post_id, inbox, activity_id, payload, attempts, next_attempt)
			VALUES (?, ?, ?, ?, ?, 0, ?)`,
			collID, postID, delivery.inbox, delivery.activity.ID, payload, now)
		if err != nil {
			t.Rollback()
			return err
		}
	}

	if err := t.Commit(); err != nil {
		t.Rollback()
		return err
	}
	log.Info("[federation] Queued %d deliveries for post %s", len(deliveries), postID)
	return nil
}

func federationActivity(app *App, p *PublicPost, isUpdate bool, recipients []string) *activitystreams.Activity {
	na := p.ActivityObject(app)
	activityID := na.ID + "#Create"
	if isUpdate {
		na.Updated = &p.Updated
		activityID = federationUpdateActivityID(na)
	}
	na.CC = append([]string(nil), recipients...)

	var activity *activitystreams.Activity
	if isUpdate {
		activity = activitystreams.NewUpdateActivity(na)
	} else {
		activity = activitystreams.NewCreateActivity(na)
		activity.To = na.To
		activity.CC = na.CC
	}
	activity.ID = activityID
	return activity
}

func federationUpdateActivityID(na *activitystreams.Object) string {
	b, _ := json.Marshal(na)
	sum := sha256.Sum256(b)
	return fmt.Sprintf("%s#Update-%x", na.ID, sum[:12])
}

func federationDeleteActivity(app *App, p *PublicPost, recipients []string) *activitystreams.Activity {
	na := p.ActivityObject(app)
	na.CC = append([]string(nil), recipients...)
	activity := activitystreams.NewDeleteActivity(na)
	activity.ID = na.ID + "#Delete"
	return activity
}
