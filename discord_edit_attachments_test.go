package main

import (
	"testing"

	"github.com/bwmarrin/discordgo"
	"github.com/stretchr/testify/require"
)

func TestNewDiscordEditAttachments(t *testing.T) {
	old := &discordgo.MessageAttachment{ID: "1"}
	image := &discordgo.MessageAttachment{ID: "2", ContentType: "image/png"}
	known := map[string]bool{old.ID: true}
	require.Empty(t, newDiscordEditAttachments(nil, known))
	require.Equal(t, []*discordgo.MessageAttachment{image}, newDiscordEditAttachments(
		[]*discordgo.MessageAttachment{old, image, nil, image}, known,
	))
	known[image.ID] = true
	require.Empty(t, newDiscordEditAttachments([]*discordgo.MessageAttachment{image}, known))
}
