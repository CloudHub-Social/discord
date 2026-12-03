package main

import (
	"testing"

	"github.com/stretchr/testify/require"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

func TestLocalMatrixBotCommands(t *testing.T) {
	bot := id.UserID("@calendar:example.org")
	allowed := []string{bot.String()}
	message := &event.MessageEventContent{
		MsgType: event.MsgText, Body: "/calendar",
		Mentions: &event.Mentions{UserIDs: []id.UserID{bot}},
	}
	evt := &event.Event{}
	require.False(t, isLocalMatrixBotCommand(evt, message, allowed))
	evt.Content.Raw = map[string]any{
		"org.matrix.msc4391.command": map[string]any{"command": "calendar", "arguments": map[string]any{}},
	}
	require.True(t, isLocalMatrixBotCommand(evt, message, allowed))
	require.False(t, isLocalMatrixBotCommand(evt, message, nil))
	require.False(t, isLocalMatrixBotCommand(evt, message, []string{"@other:example.org"}))
	message.Mentions.UserIDs = append(message.Mentions.UserIDs, "@person:example.org")
	require.False(t, isLocalMatrixBotCommand(evt, message, allowed))
}
