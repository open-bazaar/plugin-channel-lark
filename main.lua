-- Lark / Feishu as an agent's channel.
local bcn = require "bcn"
local attachments = require "attachments"
local channel_mod = require "channel"
local errors = require "errors"
local identity = require "identity"
local values = require "values"

local REGION_BASE_URLS = {
	feishu = "https://open.feishu.cn",
	lark = "https://open.larksuite.com",
}

local instance
-- send_id -> { parts = ..., prepared = ... }
local sends = {}

local function current()
	if instance == nil then
		errors.raise("RuntimeError", "Lark bot identity is not initialized")
	end
	return instance
end

local function unwrap_guard(ok, ...)
	if not ok then
		error(errors.message((...)), 0)
	end
	return ...
end

local function guard(fn)
	return function(...)
		return unwrap_guard(pcall(fn, ...))
	end
end

local function prepare_send_call(request)
	return current():prepare_send(request)
end

local function release_send(send_id)
	local entry = sends[send_id]
	if entry == nil then
		return
	end
	sends[send_id] = nil
	attachments.release_stamps(entry.prepared)
end

local quit = bcn.quit
bcn.quit = function()
	local pending = sends
	sends = {}
	local ch = instance
	instance = nil
	for _, entry in pairs(pending) do
		attachments.release_stamps(entry.prepared)
	end
	if ch ~= nil then
		ch:stop(5)
	end
	quit()
end

bcn.start {
	connect = guard(function(input, options)
		options = options or values.EMPTY
		local app_id = options.app_id
		if not values.str(app_id) or bcn.text.is_blank(app_id) then
			errors.raise("ValueError", "lark app_id is required")
		end
		-- app_secret_env is resolved by the node, which hands the value over as app_secret
		local secret = options.app_secret
		if not values.str(secret) or bcn.text.is_blank(secret) then
			errors.raise("ValueError", "lark credential is missing: configure app_secret or app_secret_env")
		end
		local region = options.region
		if values.null(region) or region == "" then
			region = "feishu"
		end
		local base_url = REGION_BASE_URLS[region]
		if base_url == nil then
			errors.raise("ValueError", "unsupported lark region: " .. tostring(region))
		end
		if instance == nil or not instance.running then
			instance = channel_mod.new(input, app_id, secret, base_url)
			instance:start(60)
		end
		return instance:get_identity()
	end),
	identity = guard(function()
		return current():get_identity()
	end),
	conversation_key = guard(identity.conversation_key),
	dm_address = guard(function(request)
		return current():dm_address(request)
	end),
	backfill_provider_thread_id = guard(function(provider_thread_id, kind, channel_identity)
		return current():backfill_provider_thread_id(provider_thread_id, kind, channel_identity)
	end),
	prepare_send = function(request)
		local ok, descriptors, state = pcall(prepare_send_call, request)
		if not ok then
			return nil, errors.detail(descriptors, "prepare", "not_sent")
		end
		local send_id = bcn.uuid.v7()
		sends[send_id] = state
		return send_id, descriptors
	end,
	send_part = function(send_id, index, attempt)
		local entry = sends[send_id]
		local op = entry and entry.ops[index]
		if op == nil then
			return nil, errors.channel("ChannelError", "Lark send part is not prepared",
				{ phase = "send", delivery = "not_sent" }).detail
		end
		local upload = op.kind == "upload"
		local ch = instance
		if ch == nil then
			return nil, errors.channel("ChannelUnavailableError", "Lark channel is not connected",
				{ phase = upload and "upload" or "send", delivery = "not_sent" }).detail
		end
		local ok, receipt = pcall(ch.send_prepared_part, ch, entry, index, attempt)
		if not ok then
			return nil, errors.detail(receipt, upload and "upload" or "send", upload and "not_sent" or "unknown")
		end
		return receipt
	end,
	release = function(send_id)
		release_send(send_id)
	end,
	request_approval = guard(function(request, timeout_ms)
		return current():request_approval(request, timeout_ms)
	end),
	turn = guard(function(target, event)
		current():mark_read(event, target)
	end),
	reviewed = guard(function(event)
		current():forget_review(event)
	end),
	attachment = function(ref, opts)
		local client = instance and instance.api
		if client == nil then
			return nil, "Lark API client is not initialized"
		end
		return attachments.materialize(client, ref, opts)
	end,
}
