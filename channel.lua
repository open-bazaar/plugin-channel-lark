-- Connect a Lark bot over its long connection.
-- Matches 0.3 bazaar_contrib_lark.channel.
local bcn = require "bcn"
local api = require "api"
local approval = require "approval"
local attachments = require "attachments"
local content = require "content"
local errors = require "errors"
local identity = require "identity"
local markdown = require "markdown"
local outbound = require "outbound"
local transport = require "transport"
local values = require "values"

local channel = {}

local MESSAGE_EVENT <const> = "im.message.receive_v1"
local GROUP_MESSAGE_ID <const> = "group"
local GROUP_MESSAGE_PREFIX <const> = GROUP_MESSAGE_ID .. ":"
local CALL_TIMEOUT_MS <const> = 10000
local NAME_EXPIRY_MS <const> = 24 * 60 * 60 * 1000
local FAILED_NAME_EXPIRY_MS <const> = 5 * 60 * 1000
local READ_MARKER <const> = "Get"

local CHAT_TYPES = { p2p = true, group = true, topic = true }
local AGENT_SENDER_TYPES = { app = true, bot = true, system = true }
local TERMINAL_TURN_TYPES = { completed = true, failed = true, cancelled = true }
local INVALID_ATTACHMENT = { OSError = true, TypeError = true, ValueError = true }
local USER_NAME_FIELDS = { "name", "en_name", "nickname" }
local UNKNOWN_SENDER = { name = "unknown", kind = "unknown" }

local function copy(t)
	local out = {}
	for k, v in pairs(t) do
		out[k] = v
	end
	return out
end

local function sender_open_id(sender)
	if not values.map(sender) then
		return nil
	end
	local sid = sender.sender_id
	return values.map(sid) and content.provider_text(sid.open_id) or nil
end

local function optional_reference(value)
	if values.null(value) or value == "" then
		return nil, true
	end
	local text = content.provider_text(value)
	return text, text ~= nil
end

local function sent_message_id(provider_message_id)
	if not values.str(provider_message_id) or provider_message_id == "" then
		return nil
	end
	if values.starts(provider_message_id, GROUP_MESSAGE_PREFIX) then
		return nil
	end
	return provider_message_id
end

local function read_event(event, bot_identity)
	local message = event.message
	local sender = event.sender
	if not values.map(message) or not values.map(sender) then
		return "invalid_message_event"
	end
	local provider_message_id = content.provider_text(message.message_id)
	local chat_id = content.provider_text(message.chat_id)
	local chat_type = content.provider_text(message.chat_type)
	local open_id = sender_open_id(sender)
	if provider_message_id == nil then
		return "invalid_message_id"
	end
	if chat_id == nil then
		return "invalid_chat_id"
	end
	if not CHAT_TYPES[chat_type] then
		return "unsupported_chat_type"
	end
	if content.provider_text(message.message_type) == nil then
		return "invalid_message_type"
	end
	if open_id == nil then
		return "invalid_sender"
	end
	if open_id == bot_identity.open_id then
		return "current_bot_message"
	end
	return nil, message, sender, provider_message_id, chat_id, chat_type, open_id,
		content.provider_text(sender.sender_type) or "unknown"
end

-- parent_message adapts Lark's GET /im/v1/messages/{id} REST shape to the event message shape.
-- Mutates the freshly decoded REST payload in place.
local function parent_message(raw)
	if content.provider_text(raw.message_type) == nil then
		local mtype = content.provider_text(raw.msg_type)
		if mtype ~= nil then
			raw.message_type = mtype
		end
	end
	if values.null(raw.content) then
		local body = raw.body
		if values.map(body) and body.content ~= nil then
			raw.content = body.content
		end
	end
	local sender = raw.sender
	if values.map(sender) and not values.map(sender.sender_id) then
		local sid = content.provider_text(sender.id)
		local id_type = content.provider_text(sender.id_type) or "open_id"
		if sid ~= nil and id_type == "open_id" then
			sender.sender_id = { open_id = sid }
		end
	end
	return raw
end

local Channel = {}
Channel.__index = Channel

function channel.new(input, app_id, app_secret, base_url)
	local agent = bcn.instance.agent
	return setmetatable({
		input = input,
		app_id = app_id,
		app_secret = app_secret,
		base_url = base_url,
		agent_addr = ".agent." .. agent,
		audit_ctx = { agent_id = agent, channel = "lark" },
		running = false,
		stopping = false,
		api = nil,
		identity = nil,
		transport = nil,
		approvals = nil,
		events = { head = 1, tail = 0 },
		event_waiter = nil,
		sender_names = {},
		group_names = {},
		reviews = {},
		group_threads = {},
		group_messages = {},
		topic_roots = {},
		reading = {},
	}, Channel)
end

function Channel:publish(event_name, payload, err)
	bcn.audit.publish(event_name, self.audit_ctx, payload, nil, err)
end

function Channel:deliver(message)
	bcn.send(self.agent_addr, "inbound", message)
end

function Channel:get_identity()
	if self.identity == nil then
		errors.raise("RuntimeError", "Lark bot identity is not known before the Channel starts")
	end
	return self.identity:as_channel_identity()
end

function Channel:backfill_provider_thread_id(provider_thread_id)
	return provider_thread_id
end

function Channel:dm_address(request)
	if self.identity == nil or not values.str(request.sender_id) or request.sender_id == "" then
		return nil
	end
	local thread = identity.thread(self.identity.open_id, request.sender_id, "0")
	return {
		channel_session_id = thread:channel_session_id(),
		thread_id = thread:session_id(),
		provider_thread_id = thread:provider_thread_id(),
		channel_identity = self.identity.open_id,
	}
end

function Channel:forget_review(event)
	if event.agent_id ~= self.input.agent_id then
		return
	end
	local chat_id = self.group_threads[event.thread_id]
	self.group_threads[event.thread_id] = nil
	if chat_id ~= nil then
		self.reviews[chat_id] = nil
	end
end

function Channel:enqueue_event(payload)
	if self.stopping then
		return
	end
	local q = self.events
	local tail = q.tail + 1
	q.tail = tail
	q[tail] = payload
	local waiter = self.event_waiter
	if waiter ~= nil then
		self.event_waiter = nil
		bcn.wakeup(waiter)
	end
end

function Channel:run_mapper()
	local co = coroutine.running()
	while not self.stopping do
		local q = self.events
		if q.head > q.tail then
			q.head, q.tail = 1, 0
			self.event_waiter = co
			bcn.wait(co)
			if self.event_waiter == co then
				self.event_waiter = nil
			end
		else
			local head = q.head
			local payload = q[head]
			q[head] = nil
			if head == q.tail then
				q.head, q.tail = 1, 0
			else
				q.head = head + 1
			end
			local ok, err = pcall(self.map_event, self, payload)
			if not ok and not self.stopping then
				local kind = errors.class(err)
				self:publish("channel.message.filtered", { reason = "mapping_failed" },
					{ kind = kind, message = kind })
			end
		end
	end
end

function Channel:start(timeout_s)
	if self.running then
		return
	end
	local timeout_ms = math.ceil(math.max(0, timeout_s) * 1000)
	local deadline_ms = bcn.monotonic_ms() + timeout_ms
	self.stopping = false
	self.events = { head = 1, tail = 0 }
	self.reviews = {}
	self.group_threads = {}
	self.group_messages = {}
	self.topic_roots = {}
	self.reading = {}

	local client = api.new(self.app_id, self.app_secret, self.base_url)
	self.api = client
	local publish = function(name, payload, err)
		self:publish(name, payload, err)
	end

	local ok, err = pcall(function()
		local bot_info = client:get_bot_info(timeout_ms)
		local bot_identity = identity.parse_bot_info(bot_info)
		self.identity = bot_identity
		self.approvals = approval.new(client, bot_identity.open_id, publish)
		bcn.fork(function()
			local ran, m_err = pcall(self.run_mapper, self)
			if not ran and not self.stopping then
				bcn.log.error("Lark mapper failed: %s", errors.message(m_err))
			end
		end)
		self.transport = transport.new(
			client,
			bot_identity:as_channel_identity(),
			function(payload)
				self:enqueue_event(payload)
			end,
			function(payload)
				if self.approvals == nil then
					errors.raise("RuntimeError", "Lark card callback arrived before the Channel started")
				end
				return self.approvals:answer(payload)
			end,
			publish
		)
		local remaining = math.max(1, deadline_ms - bcn.monotonic_ms())
		self.transport:start(remaining)
		self.running = true
	end)
	if not ok then
		self:close()
		error(err, 0)
	end
end

function Channel:stop(timeout_s)
	self.stopping = true
	self.running = false
	if self.approvals ~= nil then
		pcall(self.approvals.stop, self.approvals, math.ceil(math.max(0, timeout_s or 0) * 1000))
	end
	self:close()
end

function Channel:close()
	self.stopping = true
	self.running = false
	if self.transport ~= nil then
		local t = self.transport
		self.transport = nil
		pcall(t.stop, t)
	end
	local waiter = self.event_waiter
	if waiter ~= nil then
		self.event_waiter = nil
		bcn.wakeup(waiter)
	end
	self.events = { head = 1, tail = 0 }
	self.api = nil
	self.identity = nil
	self.approvals = nil
	self.reading = {}
end

function Channel:mark_read(item, target)
	local ptype = type(item.payload) == "table" and item.payload.type or nil
	if TERMINAL_TURN_TYPES[ptype] then
		if next(self.reading) ~= nil then
			local key = tostring(item.session_id) .. "\0" .. tostring(item.turn_id) .. "\0" .. tostring(target.thread_id)
			self.reading[key] = nil
		end
		return
	end
	local message_id = sent_message_id(target.reply_to_message_id)
	if message_id == nil then
		return
	end
	local key = tostring(item.session_id) .. "\0" .. tostring(item.turn_id) .. "\0" .. tostring(target.thread_id)
	if self.reading[key] then
		return
	end
	self.reading[key] = true
	bcn.fork(function()
		local client = self.api
		if client == nil or self.stopping then
			return
		end
		local ok, err = pcall(client.create_reaction, client, message_id, READ_MARKER, CALL_TIMEOUT_MS)
		if not ok and not self.stopping then
			self:publish("channel.reaction.failed", { emoji_type = READ_MARKER },
				{ kind = errors.class(err), message = errors.message(err) })
		end
	end)
end

function Channel:anchor(target)
	return sent_message_id(target.reply_to_message_id) or self.topic_roots[target.thread_id]
end

function Channel:request_approval(request, timeout_ms)
	if self.approvals == nil then
		errors.raise("RuntimeError", "Lark channel is not ready for approvals")
	end
	return self.approvals:request(request, self:anchor(request.target), timeout_ms)
end

function Channel:require_api(phase)
	if self.api == nil then
		errors.raise_channel("ChannelUnavailableError", "Lark channel is not connected",
			{ phase = phase, delivery = "not_sent" })
	end
	return self.api
end

function Channel:prepare_send(request)
	if self.identity == nil or self.api == nil then
		errors.raise_channel("ChannelUnavailableError", "Lark channel is not connected",
			{ phase = "prepare", delivery = "not_sent" })
	end
	local ok_thread, thread = pcall(identity.parse_provider_thread_id, request.target.thread_id, self.identity.open_id)
	if not ok_thread then
		errors.raise_channel("ChannelRejectedError", errors.message(thread),
			{ phase = "prepare", code = "invalid_target" })
	end
	local anchor = self:anchor(request.target)
	if thread.thread_id ~= "0" and anchor == nil then
		errors.raise_channel("ChannelRejectedError", "Lark topic delivery requires a reply anchor",
			{ phase = "prepare", code = "missing_thread_anchor" })
	end
	local batches = values.EMPTY
	if values.str(request.body) and not bcn.text.is_blank(request.body) then
		local ok_md, split = pcall(markdown.split, request.body, outbound.MAX_MARKDOWN_CODEPOINTS)
		if not ok_md then
			errors.raise_channel("ChannelRejectedError", errors.message(split),
				{ phase = "prepare", code = "invalid_markdown" })
		end
		batches = split
	end
	local prepared = values.EMPTY
	if request.attachments and #request.attachments > 0 then
		local ok_att, list = pcall(attachments.prepare_outbound, request.attachments)
		if not ok_att then
			errors.raise_channel("ChannelRejectedError", errors.message(list),
				{ phase = "prepare", code = "invalid_attachment" })
		end
		prepared = list
	end
	if #batches == 0 and #prepared == 0 then
		errors.raise_channel("ChannelRejectedError", "Lark outbound message must not be empty",
			{ phase = "prepare", code = "empty_message" })
	end

	local batch_n = #batches
	local prep_n = #prepared
	local total_ops = batch_n + prep_n * 2
	local delivery = {
		anchor = anchor,
		in_thread = thread.thread_id ~= "0",
		keys = prep_n > 0 and table.create(prep_n, 0) or nil,
	}
	local ops = table.create(total_ops, 0)
	local descriptors = table.create(total_ops, 0)
	local pos = 0
	for i = 1, batch_n do
		local batch = batches[i]
		local msg = copy(request)
		msg.body = batch
		msg.attachments = values.EMPTY
		pos = pos + 1
		ops[pos] = {
			kind = "post",
			content = outbound.markdown_post_content(batch),
		}
		descriptors[pos] = {
			kind = "message",
			message = msg,
			idempotent = true,
		}
	end
	for index = 1, prep_n do
		local att = prepared[index]
		pos = pos + 1
		ops[pos] = {
			kind = "upload",
			index = index,
			att = att,
		}
		descriptors[pos] = {
			kind = "upload",
			message = nil,
			idempotent = false,
		}
		local msg = copy(request)
		msg.body = ""
		msg.attachments = { request.attachments[index] }
		pos = pos + 1
		ops[pos] = {
			kind = "attachment",
			index = index,
			att = att,
		}
		descriptors[pos] = {
			kind = "message",
			message = msg,
			idempotent = true,
		}
	end
	return descriptors, {
		delivery = delivery,
		thread = thread,
		ops = ops,
		prepared = prepared,
	}
end

function Channel:send_prepared_part(entry, index, attempt)
	local op = entry.ops[index]
	if op.kind == "post" then
		return self:send_message_part(entry.delivery, entry.thread, "post", op.content, attempt)
	end
	if op.kind == "upload" then
		return self:upload_part(entry.delivery, op.index, op.att, attempt)
	end
	return self:send_attachment_part(entry.delivery, entry.thread, op.index, op.att, attempt)
end

function Channel:send_message_part(delivery, thread, message_type, body_content, attempt)
	local client = self:require_api("send")
	local ok, sent
	if delivery.anchor ~= nil then
		ok, sent = pcall(client.reply_message, client, delivery.anchor, message_type, body_content,
			delivery.in_thread, attempt.id, attempt.timeout_ms)
	else
		local receive_id_type = values.starts(thread.chat_id, "ou_") and "open_id" or "chat_id"
		ok, sent = pcall(client.send_message, client, thread.chat_id, receive_id_type, message_type,
			body_content, attempt.id, attempt.timeout_ms)
	end
	if not ok then
		error(outbound.channel_error(sent, "send"), 0)
	end
	-- A topic chains each part on the last; the main chat replies once.
	delivery.anchor = delivery.in_thread and sent.message_id or nil
	return {
		status = "confirmed",
		provider_message_id = sent.message_id,
		receipt = { message_type = message_type },
	}
end

function Channel:upload_part(delivery, index, att, attempt)
	local client = self:require_api("upload")
	local ok, key
	if att.message_type == "image" then
		ok, key = pcall(client.upload_image, client, att.descriptor.path, att.stamp, att.descriptor.name,
			att.media_type, attempt.timeout_ms)
	else
		ok, key = pcall(client.upload_file, client, att.descriptor.path, att.stamp, att.file_type,
			att.descriptor.name, att.media_type, attempt.timeout_ms)
	end
	if not ok then
		if INVALID_ATTACHMENT[errors.class(key)] then
			errors.raise_channel("ChannelRejectedError", errors.message(key),
				{ phase = "prepare", code = "invalid_attachment" })
		end
		error(outbound.channel_error(key, "upload"), 0)
	end
	delivery.keys[index] = key
	return nil
end

function Channel:send_attachment_part(delivery, thread, index, att, attempt)
	local key_field = att.message_type == "image" and "image_key" or "file_key"
	return self:send_message_part(delivery, thread, att.message_type,
		bcn.json.encode({ [key_field] = delivery.keys[index] }), attempt)
end

function Channel:map_event(payload)
	local header = payload.header
	local event = payload.event
	if payload.schema ~= "2.0" or not values.map(header) or not values.map(event) then
		self:filter("invalid_envelope")
		return
	end
	if header.event_type ~= MESSAGE_EVENT then
		self:filter("unsupported_event_type")
		return
	end
	local bot_identity = self.identity
	if bot_identity == nil then
		return
	end
	local reject_reason, message, sender, provider_message_id, chat_id, chat_type, sender_open, sender_type =
		read_event(event, bot_identity)
	if reject_reason ~= nil then
		self:filter(reject_reason, event.message)
		return
	end
	local thread_id, readable = optional_reference(message.thread_id)
	if not readable then
		self:filter("invalid_thread_id", message)
		return
	end
	local parent_id, parent_ok = optional_reference(message.parent_id)
	if not parent_ok or parent_id == provider_message_id then
		self:filter("invalid_parent_id", message)
		return
	end
	local root_id, root_ok = optional_reference(message.root_id)
	if not root_ok then
		self:filter("invalid_root_id", message)
		return
	end

	local target_kind = chat_type == "p2p" and "dm" or "group"
	local thread = identity.thread(
		bot_identity.open_id,
		target_kind == "dm" and sender_open or chat_id,
		thread_id or "0"
	)
	local presentation = nil
	local metadata = {
		lark_event_type = MESSAGE_EVENT,
		lark_chat_type = chat_type,
		lark_sender_type = sender_type,
		lark_threaded = thread.thread_id ~= "0",
		threaded = thread.thread_id ~= "0",
	}
	local event_id = content.provider_text(header.event_id)
	if event_id ~= nil then
		metadata.lark_event_id = event_id
	end
	if root_id ~= nil then
		metadata.lark_root_id = root_id
	end
	if thread.thread_id ~= "0" then
		self.topic_roots[thread:provider_thread_id()] = root_id or provider_message_id
	end
	if target_kind == "group" then
		local name = self:group_name(chat_id)
		if name ~= nil then
			presentation = { display_name = name }
		end
		if thread.thread_id ~= "0" then
			local main = thread:main()
			local review = self:group_review(main)
			if review == nil then
				self:group_message(main, name or chat_id, sender)
			elseif review == "approved" then
				metadata.review = "approved"
			end
		end
	end

	local received_at_ms = bcn.now()
	if parent_id ~= nil then
		metadata.provider_reply_to_message_id = parent_id
		local quoted = self:quoted_message(parent_id, metadata.review == "approved", chat_id,
			chat_type, thread, target_kind, presentation, received_at_ms)
		if quoted == nil then
			metadata.reply_fetch_failed = true
		else
			self:deliver(quoted)
		end
	end

	self:deliver(self:build_inbound_message(
		message, thread, target_kind, presentation, sender,
		parent_id, target_kind == "group", true, received_at_ms, metadata
	))
end

function Channel:group_message(main, name, sender)
	if self.group_messages[main.chat_id] then
		return
	end
	self.group_messages[main.chat_id] = true
	local sender_identity = self:sender(sender)
	local provider_mid = GROUP_MESSAGE_PREFIX .. main.chat_id
	self:deliver {
		id = main:message_id(provider_mid),
		provider_message_id = provider_mid,
		channel_session_id = main:channel_session_id(),
		thread_id = main:session_id(),
		target = { kind = "group", thread_id = main:provider_thread_id() },
		sender = sender_identity,
		body = name,
		message_type = "text",
		target_presentation = { display_name = name },
		provider_chat_id = main.chat_id,
		received_at_ms = bcn.now(),
		mentions_agent = true,
		notifies_runtime = true,
		attachments = values.EMPTY,
		metadata = {
			lark_event_type = "group",
			sender_kind = sender_identity.kind,
		},
	}
end

function Channel:group_review(main)
	local review = self.reviews[main.chat_id]
	if review ~= nil then
		return review
	end
	local session = bcn.call(self.agent_addr, "channel_session", main:channel_session_id(), main:session_id())
	if session == nil then
		return nil
	end
	self.reviews[main.chat_id] = session.review
	self.group_threads[session.thread_id] = main.chat_id
	return session.review
end

function Channel:quoted_message(parent_id, approved, chat_id, chat_type, thread, target_kind, presentation, received_at_ms)
	local client = self.api
	if client == nil then
		return nil
	end
	local failure
	local ok, response = pcall(client.get_message, client, parent_id, CALL_TIMEOUT_MS)
	if not ok then
		failure = "request_failed:" .. errors.class(response)
	else
		local data = response.data
		local items = values.map(data) and data.items or nil
		local first = values.list(items) and #items > 0 and values.map(items[1]) and parent_message(items[1]) or nil
		if first == nil or content.provider_text(first.message_id) == nil then
			failure = "malformed_response"
		elseif not values.null(first.chat_id) and content.provider_text(first.chat_id) ~= chat_id then
			failure = "parent_chat_mismatch"
		else
			local meta = {
				quoted_backfill = true,
				lark_chat_type = chat_type,
				threaded = thread.thread_id ~= "0",
			}
			if approved then
				meta.review = "approved"
			end
			return self:build_inbound_message(
				first, thread, target_kind, presentation, first.sender,
				nil, false, false, received_at_ms, meta
			)
		end
	end
	self:publish("channel.message.reference_unresolved", {
		provider_message_id = parent_id,
		reason = failure,
	})
	return nil
end

function Channel:build_inbound_message(message, thread, target_kind, presentation, sender, reply_to,
	mentions_agent, notifies_runtime, received_at_ms, metadata)
	local provider_message_id = content.provider_text(message.message_id)
	local message_type = content.provider_text(message.message_type)
	if provider_message_id == nil or message_type == nil then
		errors.raise("ValueError", "Lark message is missing provider identity")
	end
	local projected = content.project_content(
		message_type,
		message.content,
		content.parse_mentions(message.mentions),
		self.identity.open_id
	)
	local inbound_atts = attachments.inbound(provider_message_id, projected.resources)
	local sender_identity = self:sender(sender)
	if metadata.sender_kind == nil then
		metadata.sender_kind = sender_identity.kind
	end
	if projected.content_error then
		metadata.content_parse_failed = true
	end
	return {
		id = thread:message_id(provider_message_id),
		provider_message_id = provider_message_id,
		channel_session_id = thread:channel_session_id(),
		thread_id = thread:session_id(),
		target = {
			kind = target_kind,
			thread_id = thread:provider_thread_id(),
			reply_to_message_id = reply_to,
		},
		sender = sender_identity,
		body = projected.body,
		message_type = projected.message_type,
		target_presentation = presentation,
		received_at_ms = received_at_ms,
		attachments = inbound_atts,
		occurred_at_ms = content.provider_time_ms(message.create_time),
		provider_chat_id = thread.chat_id,
		notifies_runtime = notifies_runtime,
		mentions_agent = mentions_agent,
		metadata = metadata,
	}
end

function Channel:sender(sender)
	local open_id = sender_open_id(sender)
	if open_id == nil or not values.map(sender) then
		return UNKNOWN_SENDER
	end
	local stype = content.provider_text(sender.sender_type)
	if AGENT_SENDER_TYPES[stype] then
		return { id = open_id, kind = "agent" }
	end
	if stype ~= "user" then
		return { id = open_id, kind = "unknown" }
	end
	local cached = self.sender_names[open_id]
	local now = bcn.monotonic_ms()
	if cached == nil or cached.expires_at <= now then
		local name = self:lookup_sender(open_id)
		cached = {
			expires_at = bcn.monotonic_ms() + (name ~= nil and NAME_EXPIRY_MS or FAILED_NAME_EXPIRY_MS),
			name = name,
		}
		self.sender_names[open_id] = cached
	end
	return { id = open_id, kind = "human", display_name = cached.name }
end

function Channel:lookup_sender(open_id)
	local client = self.api
	if client == nil then
		return nil
	end
	local ok, response = pcall(client.get_user, client, open_id, CALL_TIMEOUT_MS)
	if not ok then
		self:directory_failed("contact_user", response)
		return nil
	end
	local data = response.data
	local user = values.map(data) and data.user or nil
	if not values.map(user) then
		return nil
	end
	for i = 1, #USER_NAME_FIELDS do
		local name = content.provider_text(user[USER_NAME_FIELDS[i]])
		if name ~= nil then
			return name
		end
	end
	return nil
end

function Channel:group_name(chat_id)
	local cached = self.group_names[chat_id]
	local now = bcn.monotonic_ms()
	if cached == nil or cached.expires_at <= now then
		local client = self.api
		local name = nil
		if client ~= nil then
			local ok, response = pcall(client.get_chat, client, chat_id, CALL_TIMEOUT_MS)
			if not ok then
				self:directory_failed("chat_get", response)
			else
				local data = response.data
				name = values.map(data) and content.provider_text(data.name) or nil
			end
		end
		cached = {
			expires_at = bcn.monotonic_ms() + (name ~= nil and NAME_EXPIRY_MS or FAILED_NAME_EXPIRY_MS),
			name = name,
		}
		self.group_names[chat_id] = cached
	end
	return cached.name
end

function Channel:directory_failed(method, err)
	self:publish("channel.directory.failed", { method = method },
		{ kind = errors.class(err), message = errors.message(err) })
end

function Channel:filter(reason, message)
	local payload = { reason = reason }
	if values.map(message) then
		local mid = content.provider_text(message.message_id)
		if mid ~= nil then
			payload.provider_message_id = mid
		end
	end
	self:publish("channel.message.filtered", payload)
end

return channel
