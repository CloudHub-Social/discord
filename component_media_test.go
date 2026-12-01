// mautrix-discord - A Matrix-Discord puppeting bridge.
// Copyright (C) 2026
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.

package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/bwmarrin/discordgo"
	"github.com/stretchr/testify/require"
	"go.mau.fi/mautrix-discord/database"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

func TestTrustedComponentMediaURL(t *testing.T) {
	for _, tt := range []struct {
		url  string
		want bool
	}{
		{"https://cdn.discordapp.com/attachments/1/a.png?x=1", true},
		{"https://media.discordapp.net/a.png", true},
		{"http://cdn.discordapp.com/a", false},
		{"https://cdn.discordapp.com.evil.invalid/a", false},
		{"https://user@cdn.discordapp.com/a", false},
		{"https://cdn.discordapp.com:443/a", false},
		{"https://127.0.0.1/a", false},
		{"attachment://file.png", false},
	} {
		require.Equal(t, tt.want, trustedComponentMediaURL(tt.url), tt.url)
	}
}
func TestCollectComponentMediaNestedAndSpoiler(t *testing.T) {
	description := "description"
	components := []discordgo.MessageComponent{&discordgo.Container{Spoiler: true, Components: []discordgo.MessageComponent{&discordgo.MediaGallery{Items: []discordgo.MediaGalleryItem{
		{Media: discordgo.UnfurledMediaItem{URL: "https://cdn.discordapp.com/a.png?signature=one"}, Description: &description},
		{Media: discordgo.UnfurledMediaItem{URL: "https://cdn.discordapp.com/a.png?signature=two"}, Description: &description},
		{Media: discordgo.UnfurledMediaItem{URL: "https://evil.invalid/a.png"}},
	}}}}}
	got := collectComponentMedia(components)
	require.Len(t, got, 1)
	require.True(t, got[0].spoiler)
	require.Equal(t, description, got[0].description)
	require.Contains(t, got[0].id, "component_")
}

func TestComponentSpoilersForAttachments(t *testing.T) {
	got := componentSpoilers([]discordgo.MessageComponent{&discordgo.Container{Spoiler: true, Components: []discordgo.MessageComponent{&discordgo.MediaGallery{Items: []discordgo.MediaGalleryItem{{Media: discordgo.UnfurledMediaItem{URL: "attachment://private.png"}}}}}}})
	require.True(t, got["attachment://private.png"])
}

func TestComponentMediaRedirect(t *testing.T) {
	good, _ := http.NewRequest("GET", "https://media.discordapp.net/a", nil)
	bad, _ := http.NewRequest("GET", "http://127.0.0.1/private", nil)
	require.NoError(t, checkComponentMediaRedirect(good, nil))
	require.Error(t, checkComponentMediaRedirect(bad, nil))
	require.Error(t, checkComponentMediaRedirect(good, make([]*http.Request, 5)))
}

func TestEncryptedNewContentFailsClosedWithoutCrypto(t *testing.T) {
	_, _, portal, _ := newRecoveryTest(t)
	msg := &discordgo.Message{ID: "123", Poll: &discordgo.Poll{Question: discordgo.PollMedia{Text: "private"}}}
	require.Empty(t, portal.convertDiscordMessage(context.Background(), nil, nil, msg))
}

func TestAttachmentSpoilerMatchesRotatingSignedURL(t *testing.T) {
	att := &discordgo.MessageAttachment{Filename: "a.png", URL: "https://cdn.discordapp.com/attachments/1/a.png?token=old"}
	require.True(t, attachmentHasComponentSpoiler(att, map[string]bool{"https://media.discordapp.net/attachments/1/a.png?token=new": true}))
	require.True(t, attachmentHasComponentSpoiler(att, map[string]bool{"attachment://a.png": true}))
	require.False(t, attachmentHasComponentSpoiler(att, map[string]bool{"https://evil.invalid/attachments/1/a.png": true}))
}

func TestComponentMediaDeduplicatesAttachment(t *testing.T) {
	media := componentMedia{url: "https://media.discordapp.net/attachments/1/a.png?new=1"}
	require.True(t, componentMediaAlreadyAttached(media, []*discordgo.MessageAttachment{{URL: "https://cdn.discordapp.com/attachments/1/a.png?old=1"}}))
	require.False(t, componentMediaAlreadyAttached(media, []*discordgo.MessageAttachment{{URL: "https://evil.invalid/attachments/1/a.png"}}))
}

func TestNewComponentMediaOnEdit(t *testing.T) {
	old := &discordgo.MediaGallery{Items: []discordgo.MediaGalleryItem{{Media: discordgo.UnfurledMediaItem{URL: "https://cdn.discordapp.com/old.png"}}}}
	next := &discordgo.MediaGallery{Items: []discordgo.MediaGalleryItem{{Media: discordgo.UnfurledMediaItem{URL: "https://cdn.discordapp.com/new.png"}}}}
	oldMedia := collectComponentMedia([]discordgo.MessageComponent{old})
	require.Len(t, oldMedia, 1)
	known := map[string]bool{oldMedia[0].id: true}
	require.Empty(t, newComponentMedia([]discordgo.MessageComponent{old}, nil, known))
	add := newComponentMedia([]discordgo.MessageComponent{next}, nil, known)
	require.Len(t, add, 1)
	require.NotEqual(t, oldMedia[0].id, add[0].id)
	require.Empty(t, newComponentMedia([]discordgo.MessageComponent{next}, []*discordgo.MessageAttachment{{URL: "https://media.discordapp.net/new.png?token=1"}}, known))
}

func TestComponentMediaMetadataChangesIdentity(t *testing.T) {
	url := "https://cdn.discordapp.com/attachments/1/a.png"
	before := collectComponentMedia([]discordgo.MessageComponent{&discordgo.Thumbnail{Media: discordgo.UnfurledMediaItem{URL: url}}})
	after := collectComponentMedia([]discordgo.MessageComponent{&discordgo.Thumbnail{Media: discordgo.UnfurledMediaItem{URL: url}, Spoiler: true}})
	require.Len(t, before, 1)
	require.Len(t, after, 1)
	require.NotEqual(t, before[0].id, after[0].id)
}

func TestComponentMediaDescriptionAndSpoilerEditsChangeIdentity(t *testing.T) {
	first := "first"
	second := "second"
	makeItem := func(desc *string, spoiler bool) []componentMedia {
		return collectComponentMedia([]discordgo.MessageComponent{&discordgo.Thumbnail{Media: discordgo.UnfurledMediaItem{URL: "https://cdn.discordapp.com/a"}, Description: desc, Spoiler: spoiler}})
	}
	before, afterDesc, afterSpoiler := makeItem(&first, false), makeItem(&second, false), makeItem(&first, true)
	require.NotEqual(t, before[0].id, afterDesc[0].id)
	require.NotEqual(t, before[0].id, afterSpoiler[0].id)
}

func TestHasSeparateForwardMedia(t *testing.T) {
	msg := &discordgo.Message{MessageReference: &discordgo.MessageReference{Type: discordgo.MessageReferenceTypeForward}, MessageSnapshots: []discordgo.MessageSnapshot{{Message: &discordgo.Message{Attachments: []*discordgo.MessageAttachment{{ID: "1"}}}}}}
	require.True(t, hasSeparateForwardMedia(msg))
	msg.MessageSnapshots[0].Message.Attachments = nil
	require.False(t, hasSeparateForwardMedia(msg))
}

func TestCanAggregateGalleryAvoidsSeparateMedia(t *testing.T) {
	msg := &discordgo.Message{Attachments: []*discordgo.MessageAttachment{{ID: "1"}, {ID: "2"}}}
	require.True(t, canAggregateDiscordGallery(msg, false, true))
	msg.Components = []discordgo.MessageComponent{&discordgo.Thumbnail{Media: discordgo.UnfurledMediaItem{URL: "https://cdn.discordapp.com/new.png"}}}
	require.False(t, canAggregateDiscordGallery(msg, false, true))
	require.True(t, canAggregateDiscordGallery(msg, true, true))
}

func TestPrepareAttachmentPresentationEdit(t *testing.T) {
	part := &ConvertedMessage{Content: &event.MessageEventContent{MsgType: event.MsgImage, Body: "image.png", URL: "mxc://example.org/image"}, Extra: map[string]any{"other": "value"}}
	prepareAttachmentPresentationEdit(part, "$old", true)
	require.Equal(t, event.RelReplace, part.Content.RelatesTo.Type)
	require.Equal(t, id.EventID("$old"), part.Content.RelatesTo.EventID)
	require.Equal(t, true, part.Extra[gallerySpoilerKey])
	nested, ok := part.Extra["m.new_content"].(map[string]any)
	require.True(t, ok)
	require.Equal(t, true, nested[gallerySpoilerKey])
	require.Equal(t, "value", nested["other"])
	encoded, err := json.Marshal(&event.Content{Parsed: part.Content, Raw: part.Extra})
	require.NoError(t, err)
	var payload map[string]any
	require.NoError(t, json.Unmarshal(encoded, &payload))
	require.Equal(t, true, payload["m.new_content"].(map[string]any)[gallerySpoilerKey])
}

func TestAttachmentPresentationEditCanClearSpoiler(t *testing.T) {
	part := &ConvertedMessage{Content: &event.MessageEventContent{MsgType: event.MsgImage, Body: "image.png", URL: "mxc://example.org/image"}, Extra: map[string]any{gallerySpoilerKey: true}}
	prepareAttachmentPresentationEdit(part, "$old", false)
	data, err := json.Marshal(&event.Content{Parsed: part.Content, Raw: part.Extra})
	require.NoError(t, err)
	var payload map[string]any
	require.NoError(t, json.Unmarshal(data, &payload))
	require.Equal(t, false, payload["m.new_content"].(map[string]any)[gallerySpoilerKey])
}

func TestMergePartialDiscordMessage(t *testing.T) {
	original := &discordgo.Message{Content: "old", Attachments: []*discordgo.MessageAttachment{{ID: "1"}}, Components: []discordgo.MessageComponent{&discordgo.Button{Label: "old"}}}
	updated := &discordgo.Message{Content: "new", Components: []discordgo.MessageComponent{}, Poll: &discordgo.Poll{Question: discordgo.PollMedia{Text: "updated question"}}}
	mergePartialDiscordMessage(original, updated)
	require.Equal(t, "new", original.Content)
	require.Len(t, original.Attachments, 1)
	require.NotNil(t, original.Components)
	require.Empty(t, original.Components)
	require.Equal(t, "updated question", original.Poll.Question.Text)
}

func TestForwardSnapshotRetainsFailedMediaNotice(t *testing.T) {
	components := []discordgo.MessageComponent{&discordgo.Thumbnail{Media: discordgo.UnfurledMediaItem{URL: "https://cdn.discordapp.com/a.png"}}}
	media := collectComponentMedia(components)
	require.Len(t, media, 1)
	id := "forward_" + failedComponentMediaID(media[0].id)
	pending := map[string]*database.Message{id: nil, "forward_unrelated": nil}
	retainForwardSnapshotAttachments(pending, []discordgo.MessageSnapshot{{Message: &discordgo.Message{Components: components}}})
	require.NotContains(t, pending, id)
	require.Contains(t, pending, "forward_unrelated")
}

func TestComponentRemovalRequiresEncryption(t *testing.T) {
	require.True(t, discordUpdateNeedsEncryption(&discordgo.Message{Components: []discordgo.MessageComponent{}, Attachments: []*discordgo.MessageAttachment{{ID: "1"}}}))
	require.False(t, discordUpdateNeedsEncryption(&discordgo.Message{}))
}

func TestPreserveComponentMediaOnFailure(t *testing.T) {
	previous := []componentMedia{{id: "component_a", url: "https://cdn.discordapp.com/a.png"}, {id: "component_b", url: "https://cdn.discordapp.com/b.png"}, {id: "component_c", url: "https://cdn.discordapp.com/c.png"}}
	pending := map[string]*database.Message{"component_a": nil, "component_b": nil, "component_c": nil}
	failed := []componentMedia{{url: "https://media.discordapp.net/a.png?new=1"}, {url: "https://cdn.discordapp.com/b.png", spoiler: true}}
	preserveComponentMediaOnFailure(pending, previous, failed)
	require.NotContains(t, pending, "component_a")
	require.Contains(t, pending, "component_b")
	require.Contains(t, pending, "component_c")
}

func TestFailedComponentMediaDoesNotClaimSuccessfulIdentity(t *testing.T) {
	media := componentMedia{id: "component_123"}
	failed := failedComponentMediaID(media.id)
	require.NotEqual(t, media.id, failed)
	require.True(t, strings.HasPrefix(failed, "component_"))
	known := map[string]bool{failed: true}
	component := &discordgo.Thumbnail{Media: discordgo.UnfurledMediaItem{URL: "https://cdn.discordapp.com/a.png"}}
	actual := collectComponentMedia([]discordgo.MessageComponent{component})
	require.Len(t, actual, 1)
	known = map[string]bool{failedComponentMediaID(actual[0].id): true}
	require.Len(t, newComponentMedia([]discordgo.MessageComponent{component}, nil, known), 1)
}

func TestComponentRefreshIsAsynchronousAndQueuesFullMessage(t *testing.T) {
	br, user, portal, _ := newRecoveryTest(t)
	existing := br.DB.Message.GetFirstByDiscordID(portal.Key, recoveryTestMessageID)
	user.Session.IsUser = true
	entered := make(chan struct{})
	release := make(chan struct{})
	user.Session.Client.Transport = presenceTestTransport(func(req *http.Request) (*http.Response, error) {
		close(entered)
		<-release
		return recoverySourceResponse(t, &discordgo.Message{ID: recoveryTestMessageID, ChannelID: portal.Key.ChannelID, Author: &discordgo.User{ID: "2"}, Content: "updated"}), nil
	})
	update := &discordgo.Message{ID: recoveryTestMessageID, Components: []discordgo.MessageComponent{&discordgo.Button{Label: "x"}}}
	require.True(t, portal.queueComponentRefresh(user, update, existing))
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("lookup did not begin")
	}
	close(release)
	select {
	case queued := <-portal.discordMessages:
		result, ok := queued.msg.(*componentRefreshResult)
		require.True(t, ok)
		require.False(t, result.failed)
		require.Equal(t, "updated", result.message.Content)
		require.NotNil(t, result.message.Attachments)
		require.NotNil(t, result.message.Components)
	case <-time.After(2 * time.Second):
		t.Fatal("refreshed update not queued")
	}
}

func TestComponentRefreshSaturationDoesNotBlock(t *testing.T) {
	_, user, portal, _ := newRecoveryTest(t)
	portal.componentRefreshOnce.Do(func() { portal.componentRefreshSlots = make(chan struct{}, 8) })
	for i := 0; i < 8; i++ {
		portal.componentRefreshSlots <- struct{}{}
	}
	require.False(t, portal.queueComponentRefresh(user, &discordgo.Message{ID: "1"}, &database.Message{}))
}

func TestComponentRefreshRetriesRateLimit(t *testing.T) {
	br, user, portal, _ := newRecoveryTest(t)
	existing := br.DB.Message.GetFirstByDiscordID(portal.Key, recoveryTestMessageID)
	user.Session.IsUser = true
	attempts := 0
	user.Session.Client.Transport = presenceTestTransport(func(req *http.Request) (*http.Response, error) {
		attempts++
		if attempts == 1 {
			return &http.Response{StatusCode: http.StatusTooManyRequests, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(`{"retry_after":0.01,"message":"rate limited"}`)), Request: req}, nil
		}
		return recoverySourceResponse(t, &discordgo.Message{ID: recoveryTestMessageID, ChannelID: portal.Key.ChannelID, Author: &discordgo.User{ID: "2"}}), nil
	})
	require.True(t, portal.queueComponentRefresh(user, &discordgo.Message{ID: recoveryTestMessageID}, existing))
	select {
	case queued := <-portal.discordMessages:
		result, ok := queued.msg.(*componentRefreshResult)
		require.True(t, ok)
		require.False(t, result.failed)
		require.Equal(t, 2, attempts)
	case <-time.After(2 * time.Second):
		t.Fatal("rate-limited update not retried")
	}
}

func TestComponentRefreshRecoversAfterDiscordServerError(t *testing.T) {
	br, user, portal, _ := newRecoveryTest(t)
	existing := br.DB.Message.GetFirstByDiscordID(portal.Key, recoveryTestMessageID)
	user.Session.IsUser = true
	attempts := 0
	user.Session.Client.Transport = presenceTestTransport(func(req *http.Request) (*http.Response, error) {
		attempts++
		if attempts == 1 {
			return &http.Response{StatusCode: http.StatusServiceUnavailable, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(`{"message":"unavailable"}`)), Request: req}, nil
		}
		return recoverySourceResponse(t, &discordgo.Message{ID: recoveryTestMessageID, ChannelID: portal.Key.ChannelID, Author: &discordgo.User{ID: "2"}}), nil
	})
	require.True(t, portal.queueComponentRefresh(user, &discordgo.Message{ID: recoveryTestMessageID}, existing))
	select {
	case queued := <-portal.discordMessages:
		result, ok := queued.msg.(*componentRefreshResult)
		require.True(t, ok)
		require.False(t, result.failed)
		require.Equal(t, 2, attempts)
	case <-time.After(3 * time.Second):
		t.Fatal("server error was not retried")
	}
}

func TestComponentRefreshDoesNotRetryPermissionErrors(t *testing.T) {
	err := &discordgo.RESTError{Response: &http.Response{StatusCode: http.StatusForbidden}}
	require.Zero(t, componentRefreshRetryDelay(err, 0))
}

func TestComponentRefreshRetriesStaleSnapshot(t *testing.T) {
	br, user, portal, _ := newRecoveryTest(t)
	existing := br.DB.Message.GetFirstByDiscordID(portal.Key, recoveryTestMessageID)
	user.Session.IsUser = true
	older, edited := time.Unix(100, 0), time.Unix(200, 0)
	attempts := 0
	user.Session.Client.Transport = presenceTestTransport(func(req *http.Request) (*http.Response, error) {
		attempts++
		timestamp := &edited
		if attempts == 1 {
			timestamp = &older
		}
		return recoverySourceResponse(t, &discordgo.Message{ID: recoveryTestMessageID, ChannelID: portal.Key.ChannelID, Author: &discordgo.User{ID: "2"}, EditedTimestamp: timestamp}), nil
	})
	require.True(t, portal.queueComponentRefresh(user, &discordgo.Message{ID: recoveryTestMessageID, EditedTimestamp: &edited}, existing))
	select {
	case queued := <-portal.discordMessages:
		result, ok := queued.msg.(*componentRefreshResult)
		require.True(t, ok)
		require.False(t, result.failed)
		require.Equal(t, 2, attempts)
	case <-time.After(3 * time.Second):
		t.Fatal("stale snapshot was not retried")
	}
}

func TestExplicitSpoilerAttachmentIDsRequireTrustedExactChannelAndAttachment(t *testing.T) {
	urls := map[string]bool{
		"https://cdn.discordapp.com/attachments/12/34/image.png?ex=abc": true,
		"https://media.discordapp.net/attachments/12/35/name.png":       true,
		"https://cdn.discordapp.com/attachments/99/36/image.png":        true,
		"https://elsewhere.invalid/attachments/12/37/image.png":         true,
		"https://cdn.discordapp.com/attachments/12/38/":                 true,
		"https://cdn.discordapp.com/attachments/12/nope/image.png":      true,
		"https://cdn.discordapp.com/attachments/12//file.png":           true,
		"attachment://name.png":                                         true,
	}
	require.Equal(t, map[string]bool{"34": true, "35": true}, explicitSpoilerAttachmentIDs(urls, "12"))
}
