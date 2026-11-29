/*
 * Copyright © 2026 Musing Studio LLC.
 *
 * This file is part of WriteFreely.
 *
 * WriteFreely is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License, included
 * in the LICENSE file in this source code package.
 */

package migrations

func supportPublishJobRetries(db *datastore) error {
	t, err := db.Begin()
	if err != nil {
		t.Rollback()
		return err
	}

	_, err = t.Exec(`ALTER TABLE publishjobs ADD COLUMN status ` + db.typeVarChar(16) + ` not null default 'pending'`)
	if err != nil {
		t.Rollback()
		return err
	}

	_, err = t.Exec(`ALTER TABLE publishjobs ADD COLUMN attempts ` + db.typeInt() + ` not null default 0`)
	if err != nil {
		t.Rollback()
		return err
	}

	_, err = t.Exec(`ALTER TABLE publishjobs ADD COLUMN next_attempt ` + db.typeDateTime() + ` null`)
	if err != nil {
		t.Rollback()
		return err
	}

	_, err = t.Exec(`ALTER TABLE publishjobs ADD COLUMN last_error ` + db.typeText() + ` null`)
	if err != nil {
		t.Rollback()
		return err
	}

	_, err = t.Exec(`CREATE TABLE publishjobrecipients (
    id            ` + db.typeIntPrimaryKey() + `,
    job_id        ` + db.typeInt() + ` not null,
    subscriber_id ` + db.typeChar(8) + ` not null,
    status        ` + db.typeVarChar(16) + ` not null default 'pending',
    attempts      ` + db.typeInt() + ` not null default 0,
    sent_at       ` + db.typeDateTime() + ` null,
    last_error    ` + db.typeText() + ` null,
    constraint publishjobrecipients_job_subscriber
        unique (job_id, subscriber_id)
)`)
	if err != nil {
		t.Rollback()
		return err
	}

	_, err = t.Exec("CREATE INDEX publishjobs_due_index ON publishjobs (`action`, `status`, `next_attempt`)")
	if err != nil {
		t.Rollback()
		return err
	}

	_, err = t.Exec("CREATE INDEX publishjobrecipients_job_index ON publishjobrecipients (`job_id`, `status`)")
	if err != nil {
		t.Rollback()
		return err
	}

	err = t.Commit()
	if err != nil {
		t.Rollback()
		return err
	}

	return nil
}
