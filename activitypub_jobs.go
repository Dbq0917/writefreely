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
	"time"

	"github.com/writeas/web-core/activitystreams"
	"github.com/writeas/web-core/id"
	"github.com/writeas/web-core/log"
)

const (
	apFollowJobsBatchSize = 100
)

var apFollowRetryInterval = 30 * time.Second

// runActivityPubFollowJobs delivers Accept activities for follows that were
// persisted locally before their Accept was sent. Failed deliveries remain
// pending and are retried by the next run.
func runActivityPubFollowJobs(app *App) error {
	jobs, err := app.db.GetPendingAPFollows(apFollowJobsBatchSize)
	if err != nil {
		return err
	}

	for _, job := range jobs {
		if job.Inbox == "" {
			log.Error("[follows] No inbox for remote user %s; leaving follow pending.", job.ActorID)
			continue
		}

		c, err := app.db.GetCollectionByID(job.CollectionID)
		if err != nil {
			log.Error("[follows] Unable to get collection %d: %v", job.CollectionID, err)
			continue
		}
		c.hostName = app.cfg.App.Host

		acceptID := job.AcceptID
		if acceptID == "" {
			acceptID = c.FederatedAccount() + "#accept-" + id.GenerateFriendlyRandomString(20)
			_, err = app.db.Exec("UPDATE remotefollows SET accept_id = ? WHERE collection_id = ? AND remote_user_id = ?", acceptID, job.CollectionID, job.RemoteUserID)
			if err != nil {
				log.Error("[follows] Unable to save Accept ID for %s: %v", job.ActorID, err)
				continue
			}
		}

		followObject := map[string]interface{}{
			"type":   "Follow",
			"actor":  job.ActorID,
			"object": c.FederatedAccount(),
		}
		if job.FollowID != "" {
			followObject["id"] = job.FollowID
		}
		accept := map[string]interface{}{
			"@context": []string{activitystreams.Namespace},
			"id":       acceptID,
			"type":     "Accept",
			"actor":    c.FederatedAccount(),
			"object":   followObject,
		}

		err = makeActivityPost(app.cfg.App.Host, c.PersonObject(), job.Inbox, accept)
		if err != nil {
			log.Error("[follows] Unable to deliver Accept to %s: %v", job.Inbox, err)
			continue
		}

		err = app.db.MarkAPFollowConfirmed(job.CollectionID, job.RemoteUserID, acceptID)
		if err != nil {
			log.Error("[follows] Unable to confirm follow from %s: %v", job.ActorID, err)
		}
	}

	return nil
}

func startActivityPubFollowJobsQueue(app *App) {
	log.Info("Starting ActivityPub follow acceptance queue...")
	if err := runActivityPubFollowJobs(app); err != nil {
		log.Error("[follows] %s", err)
	}

	t := time.NewTicker(apFollowRetryInterval)
	for range t.C {
		if err := runActivityPubFollowJobs(app); err != nil {
			log.Error("[follows] %s", err)
		}
	}
}
