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
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"github.com/writeas/web-core/log"
)

const (
	// deliveryQueueInterval is how often the queue is checked for due deliveries.
	deliveryQueueInterval = 30 * time.Second
	// deliveryBatchSize limits how many due deliveries are processed per run.
	deliveryBatchSize = 100
	// deliveryConcurrency limits how many remote instances are contacted at once.
	deliveryConcurrency = 8
	// maxDeliveryAttempts is how many times a delivery is retried before giving up.
	maxDeliveryAttempts = 12
	// maxDeliveryBackoff caps the exponential backoff between retries.
	maxDeliveryBackoff = 6 * time.Hour
)

// APDelivery is a single queued ActivityPub activity, destined for one remote
// inbox. Activities are persisted before being sent, so a slow or unreachable
// instance never blocks publishing and failed deliveries can be retried.
type APDelivery struct {
	ID           int64
	PostID       string
	CollectionID int64
	Inbox        string
	Activity     []byte
	Attempts     int
	NextAttempt  time.Time
	LastError    string
	Created      time.Time
}

// enqueueFederatedActivity persists an activity for asynchronous delivery to
// the given inbox. The activity is serialized now and re-sent verbatim on
// retries, so its ID stays stable and remote instances can deduplicate
// redeliveries instead of creating duplicate posts.
func enqueueFederatedActivity(app *App, postID string, collID int64, inbox string, activity interface{}) {
	if inbox == "" {
		log.Error("[apdeliver] Not queueing activity for post %s: target inbox is empty", postID)
		return
	}
	b, err := json.Marshal(activity)
	if err != nil {
		log.Error("[apdeliver] Not queueing activity for post %s: couldn't serialize: %v", postID, err)
		return
	}
	err = app.db.InsertAPDelivery(&APDelivery{
		PostID:       postID,
		CollectionID: collID,
		Inbox:        inbox,
		Activity:     b,
		NextAttempt:  time.Now().UTC(),
		Created:      time.Now().UTC(),
	})
	if err != nil {
		log.Error("[apdeliver] Couldn't queue activity for post %s to %s: %v", postID, inbox, err)
	}
}

// startFederationDeliveryQueue continuously delivers queued ActivityPub
// activities, retrying failed deliveries with exponential backoff.
func startFederationDeliveryQueue(app *App) {
	t := time.NewTicker(deliveryQueueInterval)
	for {
		runDueFederationDeliveries(app)
		<-t.C
	}
}

func runDueFederationDeliveries(app *App) {
	deliveries, err := app.db.GetDueAPDeliveries(time.Now().UTC(), deliveryBatchSize)
	if err != nil {
		log.Error("[apdeliver] Couldn't fetch due deliveries: %v", err)
		return
	}
	if len(deliveries) == 0 {
		return
	}
	log.Info("[apdeliver] Delivering %d queued activities...", len(deliveries))

	sem := make(chan struct{}, deliveryConcurrency)
	var wg sync.WaitGroup
	for _, d := range deliveries {
		wg.Add(1)
		sem <- struct{}{}
		go func(d *APDelivery) {
			defer wg.Done()
			defer func() { <-sem }()
			deliverFederatedActivity(app, d)
		}(d)
	}
	wg.Wait()
}

func deliverFederatedActivity(app *App, d *APDelivery) {
	coll, err := app.db.GetCollectionByID(d.CollectionID)
	if err != nil {
		// The blog is gone, so the activity can never be signed or sent.
		log.Error("[apdeliver] Job #%d (post %s) dropped: unable to get collection %d: %v", d.ID, d.PostID, d.CollectionID, err)
		app.db.DeleteAPDelivery(d.ID)
		return
	}
	coll.hostName = app.cfg.App.Host
	actor := coll.PersonObject(d.CollectionID)

	if len(actor.GetPrivKey()) == 0 {
		err = fmt.Errorf("no signing key for collection %d", d.CollectionID)
	} else {
		err = makeActivityPost(app.cfg.App.Host, actor, d.Inbox, json.RawMessage(d.Activity))
	}
	if err == nil {
		if d.Attempts > 0 {
			log.Info("[apdeliver] Job #%d (post %s) to %s succeeded after %d attempts", d.ID, d.PostID, d.Inbox, d.Attempts+1)
		}
		app.db.DeleteAPDelivery(d.ID)
		return
	}

	d.Attempts++
	if d.Attempts >= maxDeliveryAttempts {
		log.Error("[apdeliver] Job #%d (post %s) to %s FAILED permanently after %d attempts; giving up. Last error: %v", d.ID, d.PostID, d.Inbox, d.Attempts, err)
		app.db.DeleteAPDelivery(d.ID)
		return
	}

	backoff := time.Minute << (d.Attempts - 1)
	if backoff > maxDeliveryBackoff {
		backoff = maxDeliveryBackoff
	}
	nextAttempt := time.Now().UTC().Add(backoff)
	log.Error("[apdeliver] Job #%d (post %s) to %s failed (attempt %d of %d): %v. Retrying in %s.", d.ID, d.PostID, d.Inbox, d.Attempts, maxDeliveryAttempts, err, backoff)
	if err := app.db.RescheduleAPDelivery(d.ID, d.Attempts, nextAttempt, err.Error()); err != nil {
		log.Error("[apdeliver] Couldn't reschedule job #%d: %v", d.ID, err)
	}
}
