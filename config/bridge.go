// mautrix-discord - A Matrix-Discord puppeting bridge.
// Copyright (C) 2022 Tulir Asokan
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.

package config

import (
	"errors"
	"fmt"
	"strings"
	"text/template"

	"github.com/bwmarrin/discordgo"

	"maunium.net/go/mautrix/bridge/bridgeconfig"
)

type BridgeConfig struct {
	UsernameTemplate          string `yaml:"username_template"`
	DisplaynameTemplate       string `yaml:"displayname_template"`
	ChannelNameTemplate       string `yaml:"channel_name_template"`
	GuildNameTemplate         string `yaml:"guild_name_template"`
	PrivateChatPortalMeta     string `yaml:"private_chat_portal_meta"`
	PrivateChannelCreateLimit int    `yaml:"startup_private_channel_create_limit"`

	PortalMessageBuffer int `yaml:"portal_message_buffer"`

	PublicAddress  string `yaml:"public_address"`
	AvatarProxyKey string `yaml:"avatar_proxy_key"`

	DeliveryReceipts            bool  `yaml:"delivery_receipts"`
	MessageStatusEvents         bool  `yaml:"message_status_events"`
	MessageErrorNotices         bool  `yaml:"message_error_notices"`
	TokenInvalidationNotices    bool  `yaml:"token_invalidation_notices"`
	RestrictedRooms             bool  `yaml:"restricted_rooms"`
	AutojoinThreadOnOpen        bool  `yaml:"autojoin_thread_on_open"`
	EmbedFieldsAsTables         bool  `yaml:"embed_fields_as_tables"`
	MuteChannelsOnCreate        bool  `yaml:"mute_channels_on_create"`
	SyncDirectChatList          bool  `yaml:"sync_direct_chat_list"`
	ResendBridgeInfo            bool  `yaml:"resend_bridge_info"`
	CustomEmojiReactions        bool  `yaml:"custom_emoji_reactions"`
	DeletePortalOnChannelDelete bool  `yaml:"delete_portal_on_channel_delete"`
	DeleteGuildOnLeave          bool  `yaml:"delete_guild_on_leave"`
	FederateRooms               bool  `yaml:"federate_rooms"`
	PrefixWebhookMessages       bool  `yaml:"prefix_webhook_messages"`
	DiscordAttachmentGalleries  *bool `yaml:"discord_attachment_galleries"`
	EnableWebhookAvatars        bool  `yaml:"enable_webhook_avatars"`
	UseDiscordCDNUpload         bool  `yaml:"use_discord_cdn_upload"`
	// Keep structured MSC4391 invocations local when they target one configured bot.
	LocalMatrixBotCommands       map[string][]string `yaml:"local_matrix_bot_commands"`
	MatrixCalendarRelayUser      string              `yaml:"matrix_calendar_relay_user"`
	MatrixCalendarRelayDiscordID string              `yaml:"matrix_calendar_relay_discord_id"`
	ForbidDMingStrangers         bool                `yaml:"forbid_dming_strangers"`

	// Presence vs status. Throughout the config "presence" means the online
	// state (online/idle/dnd/offline) and "status" means the custom status
	// text. User custom status uses REST independently of gateway presence;
	// bot activities require a presence update. See HandleMatrixPresence.

	// SyncMatrixPresenceToDiscord controls whether Matrix presence STATE is
	// forwarded to Discord (opcode 3). This defaults to off. When enabled,
	// updates are deduplicated and rate-limited. The bridge user session sends
	// an empty activities list and never replays other clients' activities.
	SyncMatrixPresenceToDiscord bool `yaml:"sync_matrix_presence_to_discord"`

	// SyncMatrixStatusToDiscord controls whether the Matrix status message (the
	// custom status TEXT) is forwarded to Discord. User text-only updates use
	// REST without changing gateway state, AFK, or activities. When this flag is
	// off, the user's REST custom status is left unchanged. Bots have no such
	// REST endpoint, so forwarding their status activity also requires presence
	// sync; a bot presence update sends the requested activity or an empty list.
	SyncMatrixStatusToDiscord bool `yaml:"sync_matrix_status_to_discord"`

	// SyncDiscordPresenceToMatrix controls whether Discord presence/status is
	// reflected onto Matrix. Receiving presence requires sending gateway opcode
	// 14 (guild member-list/activity subscriptions) for every bridged guild,
	// which upstream never does and which Discord's anti-abuse heuristics flag on
	// user tokens (close code 4004). It defaults to off; when off the bridge
	// behaves like upstream and sends no guild subscriptions. Note that disabling
	// it also disables Discord→Matrix typing notifications for large guilds, since
	// both ride the same opcode-14 subscription.
	SyncDiscordPresenceToMatrix bool `yaml:"sync_discord_presence_to_matrix"`
	DiscordVoiceStatus          bool `yaml:"discord_voice_status"`
	DiscordVoiceActivity        bool `yaml:"discord_voice_activity"`

	// DiscordCallAlerts posts a link when Discord reports that this account is ringing.
	DiscordCallAlerts bool `yaml:"discord_call_alerts"`

	// SyncDiscordStatusToMatrix controls whether the Discord custom status TEXT is
	// reflected onto Matrix (as the puppet's status message). Like the presence
	// read, it needs the opcode-14 guild subscription, so enabling either this or
	// SyncDiscordPresenceToMatrix drives subscriptions. With presence read off but
	// status read on, the puppet's state is written as "online" to carry the text.
	SyncDiscordStatusToMatrix bool `yaml:"sync_discord_status_to_matrix"`

	// DiscordPresenceSubscribeAll, when SyncDiscordPresenceToMatrix is enabled,
	// controls how guilds are subscribed for presence. When false (default), the
	// bridge subscribes on demand: it only sends an opcode-14 subscription for a
	// guild when a Matrix client shows activity in one of its rooms (a read
	// receipt or an outgoing message), keeping at most DiscordPresenceActiveLimit
	// guilds subscribed and releasing idle ones — mirroring how the official
	// client only watches the channels you're looking at. When true, the bridge
	// reverts to subscribing every bridged guild on connect, which is more
	// complete but a stronger self-bot signal on user tokens.
	DiscordPresenceSubscribeAll bool `yaml:"discord_presence_subscribe_all"`

	// DiscordPresenceActiveLimit caps how many guilds are kept subscribed at once
	// in on-demand mode (least-recently-active guilds are released first). Values
	// <= 0 fall back to the built-in default.
	DiscordPresenceActiveLimit int `yaml:"discord_presence_active_limit"`

	Proxy string `yaml:"proxy"`

	CacheMedia  string      `yaml:"cache_media"`
	DirectMedia DirectMedia `yaml:"direct_media"`

	AnimatedSticker struct {
		Target string `yaml:"target"`
		Args   struct {
			Width  int `yaml:"width"`
			Height int `yaml:"height"`
			FPS    int `yaml:"fps"`
		} `yaml:"args"`
	} `yaml:"animated_sticker"`

	DoublePuppetConfig bridgeconfig.DoublePuppetConfig `yaml:",inline"`

	CommandPrefix      string                           `yaml:"command_prefix"`
	ManagementRoomText bridgeconfig.ManagementRoomTexts `yaml:"management_room_text"`

	Backfill struct {
		Limits struct {
			Initial BackfillLimitPart `yaml:"initial"`
			Missed  BackfillLimitPart `yaml:"missed"`
		} `yaml:"forward_limits"`
		MaxGuildMembers int `yaml:"max_guild_members"`
	} `yaml:"backfill"`

	Encryption bridgeconfig.EncryptionConfig `yaml:"encryption"`

	Provisioning struct {
		Prefix         string `yaml:"prefix"`
		SharedSecret   string `yaml:"shared_secret"`
		DebugEndpoints bool   `yaml:"debug_endpoints"`
	} `yaml:"provisioning"`

	Permissions bridgeconfig.PermissionConfig `yaml:"permissions"`

	usernameTemplate    *template.Template `yaml:"-"`
	displaynameTemplate *template.Template `yaml:"-"`
	channelNameTemplate *template.Template `yaml:"-"`
	guildNameTemplate   *template.Template `yaml:"-"`
}

type DirectMedia struct {
	Enabled           bool   `yaml:"enabled"`
	ServerName        string `yaml:"server_name"`
	WellKnownResponse string `yaml:"well_known_response"`
	AllowProxy        bool   `yaml:"allow_proxy"`
	ServerKey         string `yaml:"server_key"`
}

type BackfillLimitPart struct {
	DM      int `yaml:"dm"`
	Channel int `yaml:"channel"`
	Thread  int `yaml:"thread"`
}

func (bc *BridgeConfig) GetResendBridgeInfo() bool {
	return bc.ResendBridgeInfo
}

func (bc *BridgeConfig) EnableMessageStatusEvents() bool {
	return bc.MessageStatusEvents
}

func (bc *BridgeConfig) EnableMessageErrorNotices() bool {
	return bc.MessageErrorNotices
}

func boolToInt(val bool) int {
	if val {
		return 1
	}
	return 0
}

func (bc *BridgeConfig) Validate() error {
	_, hasWildcard := bc.Permissions["*"]
	_, hasExampleDomain := bc.Permissions["example.com"]
	_, hasExampleUser := bc.Permissions["@admin:example.com"]
	exampleLen := boolToInt(hasWildcard) + boolToInt(hasExampleUser) + boolToInt(hasExampleDomain)
	if len(bc.Permissions) <= exampleLen {
		return errors.New("bridge.permissions not configured")
	}
	return nil
}

type umBridgeConfig BridgeConfig

func (bc *BridgeConfig) UnmarshalYAML(unmarshal func(interface{}) error) error {
	err := unmarshal((*umBridgeConfig)(bc))
	if err != nil {
		return err
	}

	bc.usernameTemplate, err = template.New("username").Parse(bc.UsernameTemplate)
	if err != nil {
		return err
	} else if !strings.Contains(bc.FormatUsername("1234567890"), "1234567890") {
		return fmt.Errorf("username template is missing user ID placeholder")
	}
	bc.displaynameTemplate, err = template.New("displayname").Parse(bc.DisplaynameTemplate)
	if err != nil {
		return err
	}
	bc.channelNameTemplate, err = template.New("channel_name").Parse(bc.ChannelNameTemplate)
	if err != nil {
		return err
	}
	bc.guildNameTemplate, err = template.New("guild_name").Parse(bc.GuildNameTemplate)
	if err != nil {
		return err
	}

	return nil
}

var _ bridgeconfig.BridgeConfig = (*BridgeConfig)(nil)

func (bc BridgeConfig) GetDoublePuppetConfig() bridgeconfig.DoublePuppetConfig {
	return bc.DoublePuppetConfig
}

func (bc BridgeConfig) GetEncryptionConfig() bridgeconfig.EncryptionConfig {
	return bc.Encryption
}

func (bc BridgeConfig) GetCommandPrefix() string {
	return bc.CommandPrefix
}

func (bc BridgeConfig) GetManagementRoomTexts() bridgeconfig.ManagementRoomTexts {
	return bc.ManagementRoomText
}

func (bc BridgeConfig) FormatUsername(userID string) string {
	var buffer strings.Builder
	_ = bc.usernameTemplate.Execute(&buffer, userID)
	return buffer.String()
}

type DisplaynameParams struct {
	*discordgo.User
	Webhook     bool
	Application bool
}

func (bc BridgeConfig) FormatDisplayname(user *discordgo.User, webhook, application bool) string {
	var buffer strings.Builder
	_ = bc.displaynameTemplate.Execute(&buffer, &DisplaynameParams{
		User:        user,
		Webhook:     webhook,
		Application: application,
	})
	return buffer.String()
}

type ChannelNameParams struct {
	Name       string
	ParentName string
	GuildName  string
	NSFW       bool
	Type       discordgo.ChannelType
}

func (bc BridgeConfig) FormatChannelName(params ChannelNameParams) string {
	var buffer strings.Builder
	_ = bc.channelNameTemplate.Execute(&buffer, params)
	return buffer.String()
}

type GuildNameParams struct {
	Name string
}

func (bc BridgeConfig) FormatGuildName(params GuildNameParams) string {
	var buffer strings.Builder
	_ = bc.guildNameTemplate.Execute(&buffer, params)
	return buffer.String()
}

// Attachment galleries default to enabled when an older configuration omits the option.
func (bc *BridgeConfig) AttachmentGalleriesEnabled() bool {
	return bc.DiscordAttachmentGalleries == nil || *bc.DiscordAttachmentGalleries
}
