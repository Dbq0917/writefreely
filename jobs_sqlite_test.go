//go:build sqlite

package writefreely

import (
	"bufio"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/guregu/null"
	"github.com/guregu/null/zero"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/writefreely/writefreely/config"
)

func TestPublishJobRetriesPersistUntilTerminal(t *testing.T) {
	app, _ := newTemplateTestApp(t, nil)

	err := app.db.InsertJob(&PostJob{
		PostID: "no-post-row",
		Action: "email",
		Delay:  0,
	})
	require.NoError(t, err)

	jobs, err := app.db.GetJobsToRun("email")
	require.NoError(t, err)
	require.Len(t, jobs, 1)
	assert.Equal(t, "no-post-row", jobs[0].PostID)

	_, err = app.db.Exec("UPDATE publishjobs SET next_attempt = DATETIME('now', '-1 HOUR') WHERE id = ?", jobs[0].ID)
	require.NoError(t, err)

	jobs, err = app.db.GetJobsToRun("email")
	require.NoError(t, err)
	require.Len(t, jobs, 1)
	assert.Equal(t, "no-post-row", jobs[0].PostID)

	retry, err := app.db.FailJob(jobs[0].ID, "smtp timeout", 0, publishJobMaxAttempts)
	require.NoError(t, err)
	assert.True(t, retry)

	jobs, err = app.db.GetJobsToRun("email")
	require.NoError(t, err)
	require.Len(t, jobs, 1)
	assert.Equal(t, 1, jobs[0].Attempts)

	for i := 2; i <= publishJobMaxAttempts; i++ {
		retry, err = app.db.FailJob(jobs[0].ID, "smtp timeout", 0, publishJobMaxAttempts)
		require.NoError(t, err)
		assert.Equal(t, i < publishJobMaxAttempts, retry)
	}

	var jobCount int
	err = app.db.QueryRow("SELECT COUNT(*) FROM publishjobs").Scan(&jobCount)
	require.NoError(t, err)
	assert.Zero(t, jobCount)
}

func TestPublishJobRecipientsAreOnlySentOnce(t *testing.T) {
	app, _ := newTemplateTestApp(t, nil)

	first, err := app.db.AddEmailSubscription(1, 0, "first@example.com", true)
	require.NoError(t, err)
	second, err := app.db.AddEmailSubscription(1, 0, "second@example.com", true)
	require.NoError(t, err)

	err = app.db.InsertJob(&PostJob{
		PostID: "no-post-row",
		Action: "email",
		Delay:  0,
	})
	require.NoError(t, err)
	jobs, err := app.db.GetJobsToRun("email")
	require.NoError(t, err)
	require.Len(t, jobs, 1)

	err = app.db.InitializeJobRecipients(jobs[0].ID, []*EmailSubscriber{first, second})
	require.NoError(t, err)

	extra, err := app.db.AddEmailSubscription(1, 0, "late@example.com", true)
	require.NoError(t, err)
	err = app.db.InitializeJobRecipients(jobs[0].ID, []*EmailSubscriber{first, second, extra})
	require.NoError(t, err)

	recipients, err := app.db.GetJobRecipients(jobs[0].ID)
	require.NoError(t, err)
	require.Len(t, recipients, 2)

	err = app.db.MarkJobRecipientSent(jobs[0].ID, first.ID)
	require.NoError(t, err)

	recipients, err = app.db.GetJobRecipients(jobs[0].ID)
	require.NoError(t, err)
	assert.Equal(t, publishJobRecipientSent, recipients[0].Status)
	assert.Equal(t, publishJobRecipientPending, recipients[1].Status)
	assert.Zero(t, recipients[1].Attempts)

	retry, err := app.db.FailJob(jobs[0].ID, "smtp timeout", 0, publishJobMaxAttempts)
	require.NoError(t, err)
	assert.True(t, retry)

	recipients, err = app.db.GetJobRecipients(jobs[0].ID)
	require.NoError(t, err)
	assert.Equal(t, publishJobRecipientSent, recipients[0].Status)
	assert.Equal(t, publishJobRecipientPending, recipients[1].Status)

	err = app.db.DeleteJob(jobs[0].ID)
	require.NoError(t, err)
	var recipientCount int
	err = app.db.QueryRow("SELECT COUNT(*) FROM publishjobrecipients").Scan(&recipientCount)
	require.NoError(t, err)
	assert.Zero(t, recipientCount)
}

func TestLegacyPublishJobWithoutNextAttemptIsDue(t *testing.T) {
	app, _ := newTemplateTestApp(t, nil)

	_, err := app.db.Exec("INSERT INTO publishjobs (post_id, action, delay) VALUES (?, ?, ?)", "legacy-post", "email", 15)
	require.NoError(t, err)

	jobs, err := app.db.GetJobsToRun("email")
	require.NoError(t, err)
	require.Len(t, jobs, 1)
	assert.Equal(t, "legacy-post", jobs[0].PostID)
}

func TestEmailPostRetryOnlySendsToPendingRecipients(t *testing.T) {
	var (
		mu         sync.Mutex
		deliveries = map[string]int{}
		shouldFail = true
	)

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer listener.Close()

	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				reader := bufio.NewReader(conn)
				writer := bufio.NewWriter(conn)
				fmt.Fprintf(writer, "220 localhost ESMTP\r\n")
				writer.Flush()

				var (
					recipient string
					inData    bool
				)
				for {
					line, err := reader.ReadString('\n')
					if err != nil {
						return
					}
					line = strings.TrimRight(line, "\r\n")
					if inData {
						if line == "." {
							inData = false
							mu.Lock()
							deliveries[recipient]++
							mu.Unlock()
							fmt.Fprintf(writer, "250 queued\r\n")
						}
						writer.Flush()
						continue
					}

					upper := strings.ToUpper(line)
					switch {
					case strings.HasPrefix(upper, "EHLO"), strings.HasPrefix(upper, "HELO"):
						fmt.Fprintf(writer, "250 localhost\r\n")
					case strings.HasPrefix(upper, "MAIL FROM"):
						fmt.Fprintf(writer, "250 OK\r\n")
					case strings.HasPrefix(upper, "RCPT TO"):
						recipient = strings.Trim(strings.TrimPrefix(line, "RCPT TO:"), "<>")
						mu.Lock()
						fail := shouldFail && recipient == "second@example.com"
						mu.Unlock()
						if fail {
							fmt.Fprintf(writer, "451 temporarily unavailable\r\n")
						} else {
							fmt.Fprintf(writer, "250 OK\r\n")
						}
					case upper == "DATA":
						inData = true
						fmt.Fprintf(writer, "354 End data with <CR><LF>.<CR><LF>\r\n")
					case upper == "QUIT":
						fmt.Fprintf(writer, "221 bye\r\n")
						writer.Flush()
						return
					default:
						fmt.Fprintf(writer, "250 OK\r\n")
					}
					writer.Flush()
				}
			}()
		}
	}()

	app, _ := newTemplateTestApp(t, func(cfg *config.Config) {
		cfg.Email.Domain = "example.com"
		cfg.Email.Host = "127.0.0.1"
		cfg.Email.Port = listener.Addr().(*net.TCPAddr).Port
		cfg.Email.Username = "user"
		cfg.Email.Password = "password"
	})

	collID := int64(1)
	first, err := app.db.AddEmailSubscription(collID, 0, "first@example.com", true)
	require.NoError(t, err)
	second, err := app.db.AddEmailSubscription(collID, 0, "second@example.com", true)
	require.NoError(t, err)

	err = app.db.InsertJob(&PostJob{
		PostID: "email-post",
		Action: "email",
		Delay:  0,
	})
	require.NoError(t, err)
	jobs, err := app.db.GetJobsToRun("email")
	require.NoError(t, err)
	require.Len(t, jobs, 1)

	now := time.Now().UTC().Truncate(time.Second)
	post := &PublicPost{Post: &Post{
		ID:           "email-post",
		Slug:         null.StringFrom("email-post"),
		Font:         "norm",
		Privacy:      1,
		CollectionID: null.IntFrom(collID),
		Created:      now,
		Updated:      now,
		Title:        zero.StringFrom("Email post"),
		Content:      "A post sent through the email queue.",
	}}
	post.Collection = &CollectionObj{Collection: Collection{
		ID:         collID,
		Alias:      "email-test",
		Title:      "Email test",
		Visibility: CollPublic,
		hostName:   app.cfg.App.Host,
		db:         app.db,
	}}

	err = emailPostForJob(app, post, collID, jobs[0].ID)
	require.Error(t, err)

	mu.Lock()
	assert.Equal(t, 1, deliveries["first@example.com"])
	assert.Zero(t, deliveries["second@example.com"])
	shouldFail = false
	mu.Unlock()

	recipients, err := app.db.GetJobRecipients(jobs[0].ID)
	require.NoError(t, err)
	require.Len(t, recipients, 2)
	sentByID := map[string]string{}
	for _, recipient := range recipients {
		sentByID[recipient.SubscriberID] = recipient.Status
	}
	assert.Equal(t, publishJobRecipientSent, sentByID[first.ID])
	assert.Equal(t, publishJobRecipientPending, sentByID[second.ID])

	err = emailPostForJob(app, post, collID, jobs[0].ID)
	require.NoError(t, err)

	mu.Lock()
	assert.Equal(t, 1, deliveries["first@example.com"])
	assert.Equal(t, 1, deliveries["second@example.com"])
	mu.Unlock()

	recipients, err = app.db.GetJobRecipients(jobs[0].ID)
	require.NoError(t, err)
	for _, recipient := range recipients {
		assert.Equal(t, publishJobRecipientSent, recipient.Status)
	}
}
