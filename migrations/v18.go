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

func supportPendingFollows(db *datastore) error {
	t, err := db.Begin()
	if err != nil {
		return err
	}
	defer t.Rollback()

	// Existing follows were accepted before this migration, so default them
	// to confirmed. New follows are inserted with confirmed = 0.
	_, err = t.Exec(`ALTER TABLE remotefollows ADD COLUMN confirmed ` + db.typeBool() + ` NOT NULL DEFAULT 1`)
	if err != nil {
		return err
	}

	_, err = t.Exec(`ALTER TABLE remotefollows ADD COLUMN follow_id ` + db.typeVarChar(255) + ` NULL`)
	if err != nil {
		return err
	}

	_, err = t.Exec(`ALTER TABLE remotefollows ADD COLUMN accept_id ` + db.typeVarChar(255) + ` NULL`)
	if err != nil {
		return err
	}

	return t.Commit()
}
