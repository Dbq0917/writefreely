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

func supportFederationRetries(db *datastore) error {
	t, err := db.Begin()
	if err != nil {
		t.Rollback()
		return err
	}

	_, err = t.Exec(`CREATE TABLE federationjobs (
    id            ` + db.typeIntPrimaryKey() + `,
    collection_id ` + db.typeInt() + ` not null,
    post_id       ` + db.typeChar(16) + ` not null,
    inbox         ` + db.typeVarChar(255) + ` not null,
    activity_id   ` + db.typeVarChar(255) + ` not null,
    payload       ` + db.typeText() + ` not null,
    attempts      ` + db.typeInt() + ` not null default 0,
    next_attempt  ` + db.typeDateTime() + ` not null,
    last_error    ` + db.typeText() + ` null,
    created       ` + db.typeDateTime() + ` not null default CURRENT_TIMESTAMP
)`)
	if err != nil {
		t.Rollback()
		return err
	}

	_, err = t.Exec("CREATE INDEX federationjobs_due_index ON federationjobs (`next_attempt`)")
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
