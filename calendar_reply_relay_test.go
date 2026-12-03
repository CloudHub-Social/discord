package main

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

func TestCalendarRelayInvocation(t *testing.T) {
	now := time.Now().Truncate(time.Millisecond)
	owner := id.UserID("@owner:example.org")
	bot := id.UserID("@calendar:example.org")
	request := &event.Event{
		Type: event.EventMessage, Sender: owner, Timestamp: now.UnixMilli(),
		Content: event.Content{
			Raw:    map[string]any{"org.matrix.msc4391.command": map[string]any{"command": "calendar", "arguments": map[string]any{}}},
			Parsed: &event.MessageEventContent{MsgType: event.MsgText, Mentions: &event.Mentions{UserIDs: []id.UserID{bot}}},
		},
	}
	require.True(t, isCalendarRelayInvocation(request, owner, []string{bot.String()}, now))
	require.False(t, isCalendarRelayInvocation(request, "@other:example.org", []string{bot.String()}, now))
	require.False(t, isCalendarRelayInvocation(request, owner, []string{"@otherbot:example.org"}, now))
	require.False(t, isCalendarRelayInvocation(request, owner, []string{bot.String()}, now.Add(6*time.Minute)))
	command := request.Content.Raw["org.matrix.msc4391.command"].(map[string]any)
	command["command"] = "calendar-new"
	require.False(t, isCalendarRelayInvocation(request, owner, []string{bot.String()}, now))
	args := command["arguments"].(map[string]any)
	args["share_updated_calendar_in_discord"] = false
	require.False(t, isCalendarRelayInvocation(request, owner, []string{bot.String()}, now))
	args["share_updated_calendar_in_discord"] = "true"
	require.False(t, isCalendarRelayInvocation(request, owner, []string{bot.String()}, now))
	args["share_updated_calendar_in_discord"] = true
	require.True(t, isCalendarRelayInvocation(request, owner, []string{bot.String()}, now))
	require.False(t, isCalendarRelayInvocation(request, "@other:example.org", []string{bot.String()}, now))
}
