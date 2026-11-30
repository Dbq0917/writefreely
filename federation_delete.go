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
	"sort"

	"github.com/writeas/web-core/activitystreams"
	"github.com/writeas/web-core/log"
)

// federationDeleteJobs builds the Delete activities that need to go out after
// an account is removed locally. It must run before the account's rows are
// deleted, since the activities contain the collection and post data that
// remote servers need in order to remove their copies.
func (db *datastore) federationDeleteJobs(userID int64) ([]*federationDelivery, error) {
	if db.app == nil || db.app.cfg == nil {
		return nil, nil
	}

	rows, err := db.Query("SELECT id FROM collections WHERE owner_id = ? ORDER BY id ASC", userID)
	if err != nil {
		return nil, err
	}
	collIDs := []int64{}
	for rows.Next() {
		var id int64
		if err = rows.Scan(&id); err != nil {
			rows.Close()
			return nil, err
		}
		collIDs = append(collIDs, id)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return nil, err
	}

	jobs := []*federationDelivery{}
	for _, collID := range collIDs {
		c, err := db.GetCollectionByID(collID)
		if err != nil {
			return nil, err
		}
		c.hostName = db.app.cfg.App.Host

		followers, err := db.GetAPFollowers(c)
		if err != nil {
			return nil, err
		}
		if len(*followers) == 0 {
			continue
		}

		actor := c.PersonObject(c.ID)
		if actor.PublicKey.ID == "" || len(actor.GetPrivKey()) == 0 {
			log.Error("[federation] No keys for collection %s; skipping delete delivery", c.Alias)
			continue
		}

		posts, err := db.collectionPostsForFederationDelete(c)
		if err != nil {
			return nil, err
		}

		for _, inbox := range sortedInboxKeys(*followers) {
			recipients := inboxRecipients(*followers, inbox)

			collectionObj := actorDeleteObject(actor, recipients)
			collectionDelete := activitystreams.NewDeleteActivity(collectionObj)
			collectionDelete.ID += "#DeleteCollection"
			collectionDelete.To = collectionObj.To
			collectionDelete.CC = collectionObj.CC
			if err := appendFederationDeleteJob(&jobs, actor, inbox, collectionDelete); err != nil {
				return nil, err
			}

			for _, p := range posts {
				postObj := p.ActivityObject(db.app)
				postObj.CC = append([]string{}, recipients...)
				postDelete := activitystreams.NewDeleteActivity(postObj)
				postDelete.ID += "#Delete"
				postDelete.To = postObj.To
				postDelete.CC = postObj.CC
				if err := appendFederationDeleteJob(&jobs, actor, inbox, postDelete); err != nil {
					return nil, err
				}
			}

			actorObj := actorDeleteObject(actor, recipients)
			actorDelete := activitystreams.NewDeleteActivity(actorObj)
			actorDelete.ID += "#DeleteActor"
			actorDelete.To = actorObj.To
			actorDelete.CC = actorObj.CC
			if err := appendFederationDeleteJob(&jobs, actor, inbox, actorDelete); err != nil {
				return nil, err
			}
		}
	}

	return jobs, nil
}

func (db *datastore) collectionPostsForFederationDelete(c *Collection) ([]*PublicPost, error) {
	rows, err := db.Query("SELECT "+postCols+" FROM posts WHERE collection_id = ? AND (content != '' OR title != '') ORDER BY created ASC", c.ID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	posts := []*PublicPost{}
	for rows.Next() {
		p := &Post{}
		err = rows.Scan(&p.ID, &p.Slug, &p.Font, &p.Language, &p.RTL, &p.Privacy, &p.OwnerID, &p.CollectionID, &p.PinnedPosition, &p.Created, &p.Updated, &p.ViewCount, &p.Title, &p.Content)
		if err == sql.ErrNoRows {
			continue
		}
		if err != nil {
			return nil, err
		}
		res := p.processPost()
		res.Collection = &CollectionObj{Collection: *c}
		posts = append(posts, &res)
	}
	return posts, rows.Err()
}

func sortedInboxKeys(followers []RemoteUser) []string {
	seen := map[string]bool{}
	inboxes := []string{}
	for _, f := range followers {
		inbox := f.SharedInbox
		if inbox == "" {
			inbox = f.Inbox
		}
		if inbox == "" || seen[inbox] {
			continue
		}
		seen[inbox] = true
		inboxes = append(inboxes, inbox)
	}
	sort.Strings(inboxes)
	return inboxes
}

func inboxRecipients(followers []RemoteUser, inbox string) []string {
	recipients := []string{}
	for _, f := range followers {
		fInbox := f.SharedInbox
		if fInbox == "" {
			fInbox = f.Inbox
		}
		if fInbox == inbox {
			recipients = append(recipients, f.ActorID)
		}
	}
	return recipients
}

func actorDeleteObject(actor *activitystreams.Person, recipients []string) *activitystreams.Object {
	obj := activitystreams.NewPersonObject()
	obj.ID = actor.ID
	obj.URL = actor.URL
	obj.AttributedTo = actor.ID
	obj.To = []string{activitystreams.ToPublic}
	obj.CC = append([]string{}, recipients...)
	return obj
}

func appendFederationDeleteJob(jobs *[]*federationDelivery, actor *activitystreams.Person, inbox string, activity *activitystreams.Activity) error {
	payload, err := federationJobPayload(activity)
	if err != nil {
		return err
	}
	*jobs = append(*jobs, &federationDelivery{
		KeyID:      actor.PublicKey.ID,
		PrivateKey: actor.GetPrivKey(),
		Inbox:      inbox,
		Payload:    payload,
	})
	return nil
}
