package writefreely

import (
	"testing"
	"time"

	"github.com/guregu/null"
	"github.com/guregu/null/zero"
	"github.com/stretchr/testify/assert"
	"github.com/writefreely/writefreely/config"
)

func TestFederationActivityIDsAreStableAcrossRetries(t *testing.T) {
	app, post := federationActivityTestPost()

	createA := federationActivity(app, post, false, []string{"https://remote.example/followers"})
	createB := federationActivity(app, post, false, []string{"https://remote.example/followers"})
	assert.Equal(t, createA.ID, createB.ID)

	updateA := federationActivity(app, post, true, []string{"https://remote.example/followers"})
	updateB := federationActivity(app, post, true, []string{"https://remote.example/followers"})
	assert.Equal(t, updateA.ID, updateB.ID)
	assert.NotEqual(t, createA.ID, updateA.ID)

	post.Updated = post.Updated.Add(time.Second)
	nextUpdate := federationActivity(app, post, true, []string{"https://remote.example/followers"})
	assert.NotEqual(t, updateA.ID, nextUpdate.ID)

	deleteA := federationDeleteActivity(app, post, []string{"https://remote.example/followers"})
	deleteB := federationDeleteActivity(app, post, []string{"https://remote.example/followers"})
	assert.Equal(t, deleteA.ID, deleteB.ID)
}

func TestFederationRetryDelayCaps(t *testing.T) {
	assert.Equal(t, federationRetryDelays[0], federationRetryDelay(0))
	assert.Equal(t, federationRetryDelays[0], federationRetryDelay(1))
	assert.Equal(t, federationRetryDelays[1], federationRetryDelay(2))
	assert.Equal(t, federationRetryDelays[len(federationRetryDelays)-1], federationRetryDelay(100))
}

func federationActivityTestPost() (*App, *PublicPost) {
	cfg := config.New()
	cfg.App.Host = "https://write.example"

	now := time.Date(2026, 11, 30, 1, 2, 3, 0, time.UTC)
	post := &PublicPost{
		Post: &Post{
			ID:        "abcdefghij",
			Slug:      null.StringFrom("hello"),
			Font:      "norm",
			Privacy:   1,
			Created:   now,
			Updated:   now,
			Title:     zero.StringFrom("Hello"),
			Content:   "Hello, fediverse.",
			ViewCount: 0,
		},
	}
	post.Collection = &CollectionObj{Collection: Collection{
		ID:         1,
		Alias:      "blog",
		Title:      "Blog",
		Visibility: CollPublic,
		hostName:   cfg.App.Host,
		db:         &datastore{},
	}}
	return &App{cfg: cfg}, post
}
