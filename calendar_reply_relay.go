package main

import (
	"slices"
	"strings"
	"time"

	"github.com/bwmarrin/discordgo"
	"maunium.net/go/mautrix/bridge/bridgeconfig"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

const calendarFilename = "eepyteam-calendar.png"

var calendarPNGSignature = []byte{137, 80, 78, 71, 13, 10, 26, 10}

func (portal *Portal) calendarRelaySource(evt *event.Event) id.EventID {
	config := &portal.bridge.Config.Bridge
	if (portal.Type != discordgo.ChannelTypeDM && portal.Type != discordgo.ChannelTypeGroupDM) ||
		!portal.Encrypted || !evt.Mautrix.WasEncrypted || evt.Type != event.EventMessage ||
		config.MatrixCalendarRelayUser == "" || config.MatrixCalendarRelayDiscordID == "" ||
		!slices.Contains(config.LocalMatrixBotCommands[portal.MXID.String()], evt.Sender.String()) {
		return ""
	}
	source, _ := evt.Content.Raw["social.cloudhub.eepyteam.calendar_request"].(string)
	if len(source) > 255 || !strings.HasPrefix(source, "$") {
		return ""
	}
	return id.EventID(source)
}

func isCalendarRelayInvocation(evt *event.Event, owner id.UserID, bots []string, now time.Time) bool {
	if evt.Sender != owner || evt.Type != event.EventMessage || evt.Timestamp <= 0 {
		return false
	}
	age := now.Sub(time.UnixMilli(evt.Timestamp))
	if age < 0 || age > 5*time.Minute {
		return false
	}
	content := evt.Content.AsMessage()
	if !isLocalMatrixBotCommand(evt, content, bots) {
		return false
	}
	invocation := evt.Content.Raw["org.matrix.msc4391.command"].(map[string]any)
	if invocation["command"] == "calendar" {
		return true
	}
	args := invocation["arguments"].(map[string]any)
	share, _ := args["share_updated_calendar_in_discord"].(bool)
	return invocation["command"] == "calendar-new" && share
}

func (portal *Portal) calendarRelayAccount(evt *event.Event, content *event.MessageEventContent, source id.EventID) *User {
	if content.MsgType != event.MsgImage || content.File == nil || content.FileName != calendarFilename ||
		content.Info == nil || content.Info.MimeType != "image/png" || content.Info.Size < 24 || content.Info.Size > 4_000_000 ||
		portal.bridge.Crypto == nil {
		return nil
	}
	config := &portal.bridge.Config.Bridge
	owner := id.UserID(config.MatrixCalendarRelayUser)
	request, err := portal.getEvent(source)
	if err != nil || !isCalendarRelayInvocation(request, owner, []string{evt.Sender.String()}, time.Now()) {
		return nil
	}
	account := portal.bridge.GetUserByMXID(owner)
	if account == nil || account.Session == nil || !account.Session.IsUser ||
		account.DiscordID != config.MatrixCalendarRelayDiscordID || account.GetPermissionLevel() < bridgeconfig.PermissionLevelUser {
		return nil
	}
	return account
}
