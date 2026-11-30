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

func supportFederationDeliveries(db *datastore) error {
	t, err := db.Begin()
	if err != nil {
		t.Rollback()
		return err
	}

	_, err = t.Exec(`CREATE TABLE federationdeliveries (
    id           ` + db.typeIntPrimaryKey() + `,
    key_id       ` + db.typeText() + ` not null,
    private_key  ` + db.typeText() + ` not null,
    inbox        ` + db.typeText() + ` not null,
    payload      ` + db.typeLongText() + ` not null,
    attempts     ` + db.typeInt() + ` not null default 0,
    next_attempt ` + db.typeDateTime() + ` not null,
    created      ` + db.typeDateTime() + ` not null,
    last_error   ` + db.typeText() + ` null
)` + db.engine())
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
