-- Ask the original sender to approve an action with a Lark schema 2.0 interactive card.
-- Matches 0.3 bazaar_contrib_lark.approval.
local bcn = require "bcn"
local content = require "content"
local errors = require "errors"
local identity = require "identity"
local values = require "values"

local approval = {}

local CARD_UPDATE_TIMEOUT_MS = 10000

local TEXT = {
	["approval.action.command_execution"] = "command execution",
	["approval.action.file_change"] = "file change",
	["approval.action.permissions"] = "permissions",
	["approval.button.approve"] = "✅ Approve",
	["approval.button.reject"] = "❎ Reject",
	["approval.callback.approved"] = "Approved",
	["approval.callback.invalid"] = "Approval is no longer valid",
	["approval.callback.rejected"] = "Rejected",
	["approval.callback.sender_mismatch"] = "This approval belongs to another user",
	["approval.callback.unknown_action"] = "Unknown approval action",
	["approval.card.status.approved"] = "Approved",
	["approval.card.status.rejected"] = "Rejected",
	["approval.feedback.cancelled"] = "Action rejected: the approval request was cancelled",
	["approval.feedback.channel_stopped"] = "Action rejected: the Lark channel stopped",
	["approval.prompt.title"] = "Approval required",
}

local DETAILS = {
	{ "reason", "" },
	{ "command", "Command: " },
	{ "grant_root", "Grant root: " },
	{ "cwd", "Working directory: " },
	{ "tool_name", "Tool: " },
	{ "tool_input", "Input: " },
	{ "permissions", "Permissions: " },
}

local function make_button(kind, label, action, token)
	return {
		tag = "column",
		elements = {
			{
				tag = "button",
				type = kind,
				text = { tag = "plain_text", content = label },
				behaviors = {
					{ type = "callback", value = { action = action, token = token } },
				},
			},
		},
	}
end

local function build_card(request, token, status)
	local appr = request.approval
	local action = TEXT["approval.action." .. appr.action] or appr.action:gsub("_", " ")
	local details = appr.details or values.EMPTY
	local lines = {}
	for _, spec in ipairs(DETAILS) do
		local key, label = spec[1], spec[2]
		if values.truthy(details[key]) then
			lines[#lines + 1] = label .. values.str_of(details[key])
		end
	end
	local description = values.strip(table.concat(lines, "\n"))
	if values.length(description) > 4000 then
		description = values.prefix(description, 3999) .. "…"
	end
	local md = "**Action:** " .. action
	if description ~= "" then
		md = md .. "\n\n" .. description
	end
	local elements = { { tag = "markdown", content = md } }
	if status == nil then
		elements[#elements + 1] = {
			tag = "column_set",
			columns = {
				make_button("primary", TEXT["approval.button.approve"], "approve", token),
				make_button("danger", TEXT["approval.button.reject"], "reject", token),
			},
		}
	else
		elements[#elements + 1] = { tag = "markdown", content = status }
	end
	return {
		schema = "2.0",
		config = { update_multi = true },
		header = {
			template = "blue",
			title = { tag = "plain_text", content = TEXT["approval.prompt.title"] },
		},
		body = { elements = elements },
	}
end

local BASE64URL = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"

-- token_urlsafe_18 matches Python's secrets.token_urlsafe(18): 18 random bytes -> 24 base64url chars.
local function token_urlsafe_18()
	local hex = bcn.sha256(bcn.uuid.v7() .. bcn.uuid.v7())
	local out = {}
	for i = 1, 36, 6 do
		local n = tonumber(hex:sub(i, i + 5), 16)
		for shift = 18, 0, -6 do
			local index = (n >> shift) & 63
			out[#out + 1] = BASE64URL:sub(index + 1, index + 1)
		end
	end
	return table.concat(out)
end

local function toast_payload(text, kind)
	local toast = bcn.json.encode({ toast = { type = kind, content = text } })
	return bcn.json.encode({ code = 200, data = values.base64_encode(toast) })
end

local function parse_callback(payload)
	local event = payload.event
	if not values.map(event) then
		return nil
	end
	local operator = event.operator
	local context = event.context
	local action = event.action
	if not values.map(operator) or not values.map(context) or not values.map(action) or action.tag ~= "button" then
		return nil
	end
	local value = action.value
	if not values.map(value) then
		return nil
	end
	local operator_id = content.provider_text(operator.open_id)
	local chat_id = content.provider_text(context.open_chat_id)
	local message_id = content.provider_text(context.open_message_id)
	local action_name = content.provider_text(value.action)
	local token = content.provider_text(value.token)
	local update_token = content.provider_text(event.token)
	if not operator_id or not chat_id or not message_id or not action_name or not token or not update_token then
		return nil
	end
	return operator_id, chat_id, message_id, action_name, token, update_token
end

local function resolve(pending, result)
	if pending.result ~= nil then
		return
	end
	pending.result = result
	local waiter = pending.waiter
	if waiter ~= nil then
		pending.waiter = nil
		bcn.wakeup(waiter)
	end
end

local function await_decision(pending, deadline_ms)
	if pending.result ~= nil then
		return pending.result
	end
	local remaining = deadline_ms - bcn.monotonic_ms()
	if remaining <= 0 then
		return nil
	end
	local waiter = {}
	pending.waiter = waiter
	local timer = bcn.timeout(remaining, function()
		if pending.waiter == waiter then
			pending.waiter = nil
			bcn.wakeup(waiter)
		end
	end)
	bcn.wait(waiter)
	timer.cancel()
	return pending.result
end

local Approvals = {}
Approvals.__index = Approvals

function approval.new(client, bot_open_id, publish)
	return setmetatable({
		api = client,
		bot_open_id = bot_open_id,
		publish = publish,
		pending = {},
		tasks = { n = 0 },
	}, Approvals)
end

function Approvals:spawn(fn)
	local tasks = self.tasks
	tasks.n = tasks.n + 1
	bcn.fork(function()
		local ok, err = pcall(fn)
		tasks.n = tasks.n - 1
		if tasks.n == 0 and tasks.waiter ~= nil then
			local waiter = tasks.waiter
			tasks.waiter = nil
			bcn.wakeup(waiter)
		end
		if not ok then
			bcn.log.error("Lark approval card task failed: %s", errors.message(err))
		end
	end)
end

function Approvals:join(ms)
	local tasks = self.tasks
	if tasks.n == 0 or ms <= 0 then
		return
	end
	local waiter = {}
	tasks.waiter = waiter
	local timer = bcn.timeout(ms, function()
		if tasks.waiter == waiter then
			tasks.waiter = nil
			bcn.wakeup(waiter)
		end
	end)
	bcn.wait(waiter)
	timer.cancel()
end

function Approvals:request(req, anchor, timeout_ms)
	if not values.number(timeout_ms) or timeout_ms <= 0 then
		errors.raise("TimeoutError", "Lark approval card delivery timed out")
	end
	local request_id = req.approval.request_id
	for _, item in pairs(self.pending) do
		if item.request.approval.request_id == request_id then
			errors.raise("ValueError", "Lark approval request is already pending")
		end
	end
	local thread = identity.parse_provider_thread_id(req.target.thread_id, self.bot_open_id)
	if thread.thread_id ~= "0" and anchor == nil then
		errors.raise("ValueError", "Lark approval requires a topic reply anchor")
	end
	local started_ms = bcn.monotonic_ms()
	local deadline_ms = started_ms + math.ceil(timeout_ms)
	local token = token_urlsafe_18()
	local pending = {
		request = req,
		token = token,
		thread = thread,
		chat_id = thread.chat_id,
		message_id = nil,
		result = nil,
		waiter = nil,
	}
	self.pending[token] = pending

	local ok, result = pcall(function()
		local card_json = bcn.json.encode(build_card(req, token, nil))
		local send_timeout = math.max(1, deadline_ms - bcn.monotonic_ms())
		local sent
		if anchor ~= nil then
			sent = self.api:reply_message(anchor, "interactive", card_json, thread.thread_id ~= "0", token, send_timeout)
		else
			local receive_id_type = values.starts(pending.chat_id, "ou_") and "open_id" or "chat_id"
			sent = self.api:send_message(pending.chat_id, receive_id_type, "interactive", card_json, token, send_timeout)
		end
		if sent.chat_id ~= nil then
			pending.chat_id = sent.chat_id
		end
		pending.message_id = sent.message_id
		return await_decision(pending, deadline_ms)
	end)
	if self.pending[token] == pending then
		self.pending[token] = nil
	end
	if not ok then
		error(result, 0)
	end
	if result == nil then
		self:close_card(pending, TEXT["approval.feedback.cancelled"])
		return {
			request_id = request_id,
			decision = "rejected",
			scope = "once",
			decided_at_ms = bcn.now(),
			reason = "timeout",
		}
	end
	return result
end

function Approvals:answer(payload)
	local operator_id, chat_id, message_id, action, token, update_token = parse_callback(payload)
	if operator_id == nil then
		return self:reject("invalid_callback", "approval.callback.invalid")
	end
	local pending = self.pending[token]
	if pending == nil or pending.result ~= nil then
		return self:reject("not_pending", "approval.callback.invalid")
	end
	if operator_id ~= pending.request.sender_id then
		return self:reject("sender_mismatch", "approval.callback.sender_mismatch")
	end
	if chat_id ~= pending.chat_id or (pending.message_id ~= nil and message_id ~= pending.message_id) then
		return self:reject("route_mismatch", "approval.callback.invalid")
	end
	if action ~= "approve" and action ~= "reject" then
		return self:reject("unknown_action", "approval.callback.unknown_action")
	end
	pending.message_id = message_id
	local decision = action == "approve" and "approved" or "rejected"
	resolve(pending, {
		request_id = pending.request.approval.request_id,
		decision = decision,
		scope = "once",
		decided_at_ms = bcn.now(),
	})
	local card = build_card(pending.request, pending.token, TEXT["approval.card.status." .. decision])
	return {
		payload = toast_payload(TEXT["approval.callback." .. decision], "success"),
		after = function()
			self:redraw(update_token, card)
		end,
	}
end

function Approvals:stop(timeout_ms)
	local now = bcn.now()
	for _, pending in pairs(self.pending) do
		if pending.result == nil then
			resolve(pending, {
				request_id = pending.request.approval.request_id,
				decision = "rejected",
				scope = "once",
				decided_at_ms = now,
				reason = "channel_stopped",
			})
			self:close_card(pending, TEXT["approval.feedback.channel_stopped"])
		end
	end
	self.pending = {}
	self:join(math.ceil(math.max(0, timeout_ms or 0)))
end

function Approvals:reject(reason, text_key)
	self.publish("channel.approval.callback_rejected", { reason = reason })
	return { payload = toast_payload(TEXT[text_key], "warning") }
end

function Approvals:redraw(update_token, card)
	local ok, err = pcall(self.api.update_card, self.api, update_token, card, CARD_UPDATE_TIMEOUT_MS)
	if not ok then
		self:edit_failed(err)
	end
end

function Approvals:close_card(pending, feedback)
	if pending.message_id == nil then
		return
	end
	local message_id = pending.message_id
	local card = build_card(pending.request, pending.token, feedback)
	self:spawn(function()
		local ok, err = pcall(self.api.patch_card, self.api, message_id, card, CARD_UPDATE_TIMEOUT_MS)
		if not ok then
			self:edit_failed(err)
		end
	end)
end

function Approvals:edit_failed(err)
	local method = errors.is(err) and err.method or "card_update"
	self.publish("channel.approval.edit_failed", { method = method },
		{ kind = errors.class(err), message = errors.message(err) })
end

return approval
