-- Name the Lark bot, its conversations and their messages.
local bcn = require "bcn"
local errors = require "errors"
local values = require "values"

local identity = {}

local function validate_identity_text(value, field_name)
	if not values.str(value) or value == "" then
		errors.raise("ValueError", field_name .. " must be non-empty text")
	end
	if value:find("[\r\n]") then
		errors.raise("ValueError", field_name .. " must not contain line breaks")
	end
end

local function encode_segment(value)
	return bcn.url.quote(value)
end

local function decode_segment(value)
	local ok, decoded = pcall(bcn.url.unquote, value)
	if not ok then
		errors.raise("ValueError", "Lark provider_thread_id contains a non-canonical segment")
	end
	if not utf8.len(decoded) then
		errors.raise("ValueError", "Lark provider_thread_id contains invalid UTF-8")
	end
	if decoded == "" or encode_segment(decoded) ~= value then
		errors.raise("ValueError", "Lark provider_thread_id contains a non-canonical segment")
	end
	return decoded
end

local BotIdentity = {}
BotIdentity.__index = BotIdentity

function identity.bot(open_id, app_name)
	validate_identity_text(open_id, "bot open_id")
	if app_name ~= nil then
		validate_identity_text(app_name, "bot app_name")
	end
	return setmetatable({ open_id = open_id, app_name = app_name }, BotIdentity)
end

function BotIdentity:as_channel_identity()
	return { id = self.open_id, name = self.app_name }
end

local ThreadIdentity = {}
ThreadIdentity.__index = ThreadIdentity

local function new_thread(bot_open_id, chat_id, thread_id, provider_id)
	return setmetatable({
		bot_open_id = bot_open_id,
		chat_id = chat_id,
		thread_id = thread_id,
		_provider_id = provider_id,
	}, ThreadIdentity)
end

function identity.thread(bot_open_id, chat_id, thread_id)
	thread_id = thread_id or "0"
	validate_identity_text(bot_open_id, "Lark bot open_id")
	validate_identity_text(chat_id, "Lark chat_id")
	validate_identity_text(thread_id, "Lark thread_id")
	return new_thread(bot_open_id, chat_id, thread_id, nil)
end

function ThreadIdentity:provider_thread_id()
	local pid = self._provider_id
	if pid == nil then
		pid = string.format("lark:bot:%s:chat:%s:thread:%s",
			encode_segment(self.bot_open_id),
			encode_segment(self.chat_id),
			encode_segment(self.thread_id))
		self._provider_id = pid
	end
	return pid
end

function ThreadIdentity:channel_session_id()
	return bcn.uuid.v5(bcn.uuid.url, self:provider_thread_id())
end

function ThreadIdentity:session_id()
	return bcn.uuid.v5(bcn.uuid.url, "bcn:" .. self:provider_thread_id())
end

function ThreadIdentity:main()
	return identity.thread(self.bot_open_id, self.chat_id, "0")
end

function ThreadIdentity:message_id(provider_message_id)
	validate_identity_text(provider_message_id, "Lark message_id")
	return bcn.uuid.v5(bcn.uuid.url, string.format("lark:bot:%s:message:%s",
		encode_segment(self.bot_open_id),
		encode_segment(provider_message_id)))
end

function identity.parse_provider_thread_id(value, bot_open_id)
	validate_identity_text(value, "Lark provider_thread_id")
	local raw_bot, raw_chat, raw_thread = value:match("^lark:bot:([^:]+):chat:([^:]+):thread:([^:]+)$")
	if raw_bot == nil then
		errors.raise("ValueError", "Lark provider_thread_id has invalid format")
	end
	local bot = decode_segment(raw_bot)
	local chat = decode_segment(raw_chat)
	local thread = decode_segment(raw_thread)
	if bot_open_id ~= nil and bot ~= bot_open_id then
		errors.raise("ValueError", "Lark provider_thread_id belongs to another bot")
	end
	validate_identity_text(bot, "Lark bot open_id")
	validate_identity_text(chat, "Lark chat_id")
	validate_identity_text(thread, "Lark thread_id")
	return new_thread(bot, chat, thread, value)
end

function identity.parse_bot_info(payload)
	if not values.map(payload) then
		errors.raise("TypeError", "Lark bot info must be an object")
	end
	local bot = payload.bot
	if not values.map(bot) then
		local data = payload.data
		bot = values.map(data) and data.bot or nil
	end
	if not values.map(bot) then
		if payload.open_id ~= nil then
			bot = payload
		else
			errors.raise("ValueError", "Lark bot info is missing bot data")
		end
	end
	local open_id = bot.open_id
	if not values.str(open_id) or open_id == "" then
		errors.raise("ValueError", "Lark bot info is missing open_id")
	end
	local app_name = bot.app_name
	if values.null(app_name) then
		app_name = bot.name
	end
	if values.null(app_name) then
		app_name = nil
	elseif not values.str(app_name) or app_name == "" then
		errors.raise("ValueError", "Lark bot info contains an invalid display name")
	end
	return identity.bot(open_id, app_name)
end

function identity.conversation_key(target, configs)
	if target.kind ~= "group" or configs == nil then
		return nil
	end
	local region
	for i = 1, #configs do
		local cfg <const> = configs[i]
		if not values.str(cfg.app_id) or cfg.app_id == "" then
			return nil
		end
		local r = cfg.region
		if values.null(r) or r == "" then
			r = "feishu"
		elseif r ~= "feishu" and r ~= "lark" then
			return nil
		end
		if region == nil then
			region = r
		elseif region ~= r then
			return nil
		end
	end
	if region == nil then
		return nil
	end
	local address <const> = identity.parse_provider_thread_id(target.thread_id)
	return string.format('["%s", %s, %s]', region, bcn.json.encode(address.chat_id), bcn.json.encode(address.thread_id))
end

return identity
