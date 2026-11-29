package writefreely

import (
	"database/sql"
	"time"

	"github.com/writeas/web-core/log"
)

const (
	publishJobStatusPending    = "pending"
	publishJobRecipientPending = "pending"
	publishJobRecipientSent    = "sent"
	publishJobRecipientSkipped = "skipped"
	publishJobMaxAttempts      = 5
	publishJobErrorMaxBytes    = 1024
)

var publishJobRetryDelays = []time.Duration{
	time.Minute,
	5 * time.Minute,
	15 * time.Minute,
	30 * time.Minute,
}

type PostJob struct {
	ID       int64
	PostID   string
	Action   string
	Delay    int64
	Attempts int
}

type PublishJobRecipient struct {
	JobID        int64
	SubscriberID string
	Status       string
	Attempts     int
	LastError    sql.NullString
}

func addJob(app *App, p *PublicPost, action string, delay int64) error {
	j := &PostJob{
		PostID: p.ID,
		Action: action,
		Delay:  delay,
	}
	return app.db.InsertJob(j)
}

func startPublishJobsQueue(app *App) {
	t := time.NewTicker(62 * time.Second)
	for {
		log.Info("[jobs] Done.")
		<-t.C
		log.Info("[jobs] Fetching email publish jobs...")
		jobs, err := app.db.GetJobsToRun("email")
		if err != nil {
			log.Error("[jobs] %s - Skipping.", err)
			continue
		}
		log.Info("[jobs] Running %d email publish jobs...", len(jobs))
		err = runJobs(app, jobs, true)
		if err != nil {
			log.Error("[jobs] Failed: %s", err)
		}
	}
}

func runJobs(app *App, jobs []*PostJob, reqColl bool) error {
	for _, j := range jobs {
		p, err := app.db.GetPost(j.PostID, 0)
		if err != nil {
			if err == ErrPostNotFound || err == ErrPostUnpublished || err == ErrPostBanned {
				log.Error("[job #%d] Unable to get post: %s; removing job.", j.ID, err)
				if err = app.db.DeleteJob(j.ID); err != nil {
					log.Error("[job #%d] Unable to remove invalid job: %s", j.ID, err)
				}
			} else {
				log.Error("[job #%d] Unable to get post: %s", j.ID, err)
				failPublishJob(app, j, err)
			}
			continue
		}
		if !p.CollectionID.Valid && reqColl {
			log.Info("[job #%d] Post %s not part of a collection", j.ID, p.ID)
			if err = app.db.DeleteJob(j.ID); err != nil {
				log.Error("[job #%d] Unable to remove invalid job: %s", j.ID, err)
			}
			continue
		}
		coll, err := app.db.GetCollectionByID(p.CollectionID.Int64)
		if err != nil {
			log.Info("[job #%d] Unable to get collection: %s", j.ID, err)
			failPublishJob(app, j, err)
			continue
		}
		coll.hostName = app.cfg.App.Host
		coll.ForPublic()
		p.Collection = &CollectionObj{Collection: *coll}
		err = emailPostForJob(app, p, p.Collection.ID, j.ID)
		if err != nil {
			log.Error("[job #%d] Failed to email post %s", j.ID, p.ID)
			failPublishJob(app, j, err)
			continue
		}
		log.Info("[job #%d] Success for post %s.", j.ID, p.ID)
		if err = app.db.DeleteJob(j.ID); err != nil {
			log.Error("[job #%d] Delivered, but unable to remove job: %s", j.ID, err)
			failPublishJob(app, j, err)
		}
	}
	return nil
}

func failPublishJob(app *App, j *PostJob, deliveryErr error) {
	attempt := j.Attempts + 1
	delay := publishJobRetryDelay(attempt)
	retry, err := app.db.FailJob(j.ID, deliveryErr.Error(), int(delay/time.Second), publishJobMaxAttempts)
	if err != nil {
		log.Error("[job #%d] Delivery failed and retry couldn't be scheduled: %s", j.ID, err)
		return
	}
	if retry {
		log.Error("[job #%d] Delivery failed (attempt %d): %s; retrying in %s",
			j.ID, attempt, deliveryErr, delay)
	} else {
		log.Error("[job #%d] Delivery failed (attempt %d): %s; giving up after %d attempts",
			j.ID, attempt, deliveryErr, publishJobMaxAttempts)
	}
}

func publishJobRetryDelay(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	idx := attempt - 1
	if idx >= len(publishJobRetryDelays) {
		idx = len(publishJobRetryDelays) - 1
	}
	return publishJobRetryDelays[idx]
}

func truncatePublishJobError(msg string) string {
	if len(msg) <= publishJobErrorMaxBytes {
		return msg
	}
	return msg[:publishJobErrorMaxBytes]
}
