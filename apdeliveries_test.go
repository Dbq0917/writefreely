package writefreely

import (
	"database/sql"
	"os"
	"strings"
	"testing"
	"time"

	_ "github.com/mattn/go-sqlite3"
	"github.com/writefreely/writefreely/config"
	"github.com/writefreely/writefreely/migrations"
)

func newTestAppWithFullSchema(t *testing.T) *App {
	t.Helper()
	sqlDB, err := sql.Open("sqlite3", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	// In-memory SQLite databases are per-connection; keep a single one.
	sqlDB.SetMaxOpenConns(1)
	schema, err := os.ReadFile("sqlite.sql")
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range strings.Split(string(schema), ";") {
		var lines []string
		for _, l := range strings.Split(stmt, "\n") {
			if !strings.HasPrefix(strings.TrimSpace(l), "--") {
				lines = append(lines, l)
			}
		}
		stmt = strings.TrimSpace(strings.Join(lines, "\n"))
		if stmt == "" {
			continue
		}
		if _, err := sqlDB.Exec(stmt); err != nil {
			t.Fatalf("schema stmt failed: %v\n%s", err, stmt)
		}
	}
	mds := migrations.NewDatastore(sqlDB, "sqlite3")
	if err := migrations.SetInitialMigrations(mds); err != nil {
		t.Fatal(err)
	}
	if err := migrations.Migrate(mds); err != nil {
		t.Fatal(err)
	}
	ds := &datastore{DB: sqlDB, driverName: "sqlite3"}
	return &App{
		db:  ds,
		cfg: &config.Config{App: config.AppCfg{Host: "http://localhost:8080"}},
	}
}

func TestAPDeliveryWorkerVerify(t *testing.T) {
	app := newTestAppWithFullSchema(t)

	// A collection to sign with
	res, err := app.db.Exec("INSERT INTO collections (alias, title, description, privacy, owner_id, view_count) VALUES ('blog', 'Blog', '', 1, 1, 0)")
	if err != nil {
		t.Fatal(err)
	}
	collID, _ := res.LastInsertId()

	now := time.Now().UTC()
	mkDelivery := func(postID, inbox string, attempts int) {
		t.Helper()
		err := app.db.InsertAPDelivery(&APDelivery{
			PostID:       postID,
			CollectionID: collID,
			Inbox:        inbox,
			Activity:     []byte(`{"id":"http://localhost:8080/blog/post","type":"Create"}`),
			Attempts:     attempts,
			NextAttempt:  now,
			Created:      now,
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	// 1. Unreachable inbox (loopback is refused by safeDialContext) -> rescheduled
	mkDelivery("postfail1234", "http://127.0.0.1:1/inbox", 0)
	// 2. Already at final attempt -> permanently dropped
	mkDelivery("postgiveup12", "http://127.0.0.1:1/inbox", maxDeliveryAttempts-1)
	// 3. Unknown collection -> dropped
	err = app.db.InsertAPDelivery(&APDelivery{
		PostID:       "postnocol123",
		CollectionID: 9999,
		Inbox:        "http://127.0.0.1:1/inbox",
		Activity:     []byte(`{}`),
		NextAttempt:  now,
		Created:      now,
	})
	if err != nil {
		t.Fatal(err)
	}

	runDueFederationDeliveries(app)

	// 1: rescheduled with attempts=1, future next_attempt, last_error recorded
	var attempts int
	var nextAttempt time.Time
	var lastErr string
	err = app.db.QueryRow("SELECT attempts, next_attempt, last_error FROM apdeliveries WHERE post_id = 'postfail1234'").Scan(&attempts, &nextAttempt, &lastErr)
	if err != nil {
		t.Fatalf("failed delivery should still be queued: %v", err)
	}
	if attempts != 1 {
		t.Fatalf("expected attempts=1, got %d", attempts)
	}
	if !nextAttempt.After(now) {
		t.Fatalf("expected next_attempt in the future, got %v", nextAttempt)
	}
	if lastErr == "" {
		t.Fatal("expected last_error to be recorded")
	}

	// 2 & 3: gone
	var n int
	if err := app.db.QueryRow("SELECT COUNT(*) FROM apdeliveries WHERE post_id IN ('postgiveup12', 'postnocol123')").Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("expected dropped deliveries to be deleted, found %d", n)
	}
}

func TestAPDeliveryStoreVerify(t *testing.T) {
	app := newTestAppWithFullSchema(t)

	now := time.Now().UTC()
	d := &APDelivery{
		PostID:       "testpost1234",
		CollectionID: 1,
		Inbox:        "https://slow.example/inbox",
		Activity:     []byte(`{"id":"https://me.example/post/1","type":"Create"}`),
		NextAttempt:  now,
		Created:      now,
	}
	if err := app.db.InsertAPDelivery(d); err != nil {
		t.Fatalf("insert: %v", err)
	}

	// Due now -> returned
	due, err := app.db.GetDueAPDeliveries(now, 100)
	if err != nil {
		t.Fatalf("get due: %v", err)
	}
	if len(due) != 1 {
		t.Fatalf("expected 1 due delivery, got %d", len(due))
	}
	got := due[0]
	if got.PostID != d.PostID || got.Inbox != d.Inbox || string(got.Activity) != string(d.Activity) || got.Attempts != 0 {
		t.Fatalf("round trip mismatch: %+v", got)
	}

	// Reschedule into the future -> not due
	future := now.Add(5 * time.Minute)
	if err := app.db.RescheduleAPDelivery(got.ID, 1, future, "connection refused"); err != nil {
		t.Fatalf("reschedule: %v", err)
	}
	due, err = app.db.GetDueAPDeliveries(now, 100)
	if err != nil {
		t.Fatalf("get due 2: %v", err)
	}
	if len(due) != 0 {
		t.Fatalf("expected 0 due deliveries, got %d", len(due))
	}

	// After the retry time passes -> due again, with attempts + last_error
	due, err = app.db.GetDueAPDeliveries(future, 100)
	if err != nil {
		t.Fatalf("get due 3: %v", err)
	}
	if len(due) != 1 || due[0].Attempts != 1 || due[0].LastError != "connection refused" {
		t.Fatalf("expected rescheduled delivery, got %+v", due)
	}

	// Delete by post ID
	if err := app.db.DeleteAPDeliveriesForPost(d.PostID); err != nil {
		t.Fatalf("delete by post: %v", err)
	}
	due, _ = app.db.GetDueAPDeliveries(future, 100)
	if len(due) != 0 {
		t.Fatalf("expected 0 after delete, got %d", len(due))
	}
}
