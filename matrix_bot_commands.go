package main

import (
	"slices"

	"maunium.net/go/mautrix/event"
)

// Ordinary slash-like chat, multi-recipient messages, and commands to any other
// bot still follow the normal Matrix-to-Discord path.
func isLocalMatrixBotCommand(evt *event.Event, content *event.MessageEventContent, localBots []string) bool {
	if len(localBots) == 0 || content.MsgType != event.MsgText || content.Mentions == nil ||
		content.Mentions.Room || len(content.Mentions.UserIDs) != 1 ||
		!slices.Contains(localBots, content.Mentions.UserIDs[0].String()) {
		return false
	}
	invocation, ok := evt.Content.Raw["org.matrix.msc4391.command"].(map[string]any)
	if !ok {
		return false
	}
	name, _ := invocation["command"].(string)
	_, argsOK := invocation["arguments"].(map[string]any)
	return name != "" && argsOK
}
