-- Hold the Lark long connection: protobuf frames, heartbeats, acknowledgements, reconnection.
-- Matches 0.3 bazaar_contrib_lark.transport.
local bcn = require "bcn"
local websocket = require "bcn.websocket"
local api = require "api"
local errors = require "errors"
local frame = require "frame"
local values = require "values"

local transport = {}

local CONTROL_METHOD = 0
local DATA_METHOD = 1
local HEADER_TYPE = "type"
local HEADER_MESSAGE_ID = "message_id"
local HEADER_SUM = "sum"
local HEADER_SEQ = "seq"
local HEADER_BIZ_RT = "biz_rt"
local MESSAGE_EVENT = "event"
local MESSAGE_CARD = "card"
local MESSAGE_PING = "ping"
local MESSAGE_PONG = "pong"

local FRAGMENT_EXPIRY_MS = 5000
local RECONNECT_ENDPOINT_TIMEOUT_MS = 30000
local STARTUP_RETRY_MS = 250
local CARD_EVENT_TYPES = {
	["card.action.trigger"] = true,
	["p2.card.action.trigger"] = true,
}
local AUTH_CODES = {
	[403] = true,
	[514] = true,
	[1000040344] = true,
	[1000040350] = true,
}

local function delay_ms(seconds)
	return math.ceil(math.max(0, seconds) * 1000)
end

local function required_header(headers, key)
	local vals = frame.header_values(headers, key)
	if #vals ~= 1 or vals[1] == "" then
		errors.raise("FrameDecodeError", "frame is missing a unique " .. key .. " header")
	end
	return vals[1]
end

local function integer_header(headers, key)
	local n = values.integer(required_header(headers, key))
	if n == nil then
		errors.raise("FrameDecodeError", "frame " .. key .. " header is not an integer")
	end
	return n
end

local function event_type(payload)
	local header = payload.header
	return values.map(header) and header.event_type or nil
end

local function status_payload(code)
	return bcn.json.encode({ code = code })
end

local function is_authentication_error(err)
	if not errors.is(err, "LarkApiError") then
		return false
	end
	return err.http_status == 401 or err.http_status == 403 or AUTH_CODES[err.provider_code] == true
end

local function error_kind(err)
	if errors.is(err, "LarkApiError") then
		return "lark_" .. tostring(err.provider_code or err.http_status)
	end
	if errors.is(err, "LarkTransportError") then
		return err.error_kind
	end
	if errors.is(err, "FrameDecodeError") then
		return "frame_decode"
	end
	return errors.class(err)
end

local Transport = {}
Transport.__index = Transport

function transport.new(client, identity, on_event, on_card, publish)
	return setmetatable({
		api = client,
		identity = identity,
		on_event = on_event,
		on_card = on_card,
		publish = publish,
		ws = nil,
		endpoint = nil,
		stopping = false,
		connected_once = false,
		startup_error = nil,
		connect_waiter = nil,
		sleep_waiter = nil,
		sleep_timer = nil,
		hb_waiter = nil,
		hb_timer = nil,
		fragments = {},
	}, Transport)
end

function Transport:config()
	if self.endpoint ~= nil then
		return self.endpoint.client_config
	end
	return api.client_config(nil)
end

function Transport:cancel_sleep()
	local timer = self.sleep_timer
	local waiter = self.sleep_waiter
	self.sleep_timer = nil
	self.sleep_waiter = nil
	if timer ~= nil then
		timer.cancel()
	end
	if waiter ~= nil then
		bcn.wakeup(waiter)
	end
end

function Transport:cancel_heartbeat()
	local timer = self.hb_timer
	local waiter = self.hb_waiter
	self.hb_timer = nil
	self.hb_waiter = nil
	if timer ~= nil then
		timer.cancel()
	end
	if waiter ~= nil then
		bcn.wakeup(waiter)
	end
end

function Transport:sleep_cancelable(ms)
	if ms <= 0 or self.stopping then
		return
	end
	local waiter = {}
	self.sleep_waiter = waiter
	local timer = bcn.timeout(ms, function()
		if self.sleep_waiter == waiter then
			self.sleep_waiter = nil
			self.sleep_timer = nil
			bcn.wakeup(waiter)
		end
	end)
	self.sleep_timer = timer
	bcn.wait(waiter)
	timer.cancel()
	if self.sleep_waiter == waiter then
		self.sleep_waiter = nil
		self.sleep_timer = nil
	end
end

function Transport:signal_connected()
	self.connected_once = true
	local waiter = self.connect_waiter
	if waiter ~= nil then
		self.connect_waiter = nil
		bcn.wakeup(waiter)
	end
end

function Transport:start(timeout_ms)
	local deadline_ms = bcn.monotonic_ms() + math.ceil(math.max(0, timeout_ms))
	self.stopping = false
	self.connected_once = false
	self.startup_error = nil
	local waiter = {}
	self.connect_waiter = waiter
	bcn.fork(function()
		local ok, err = pcall(self.run, self, deadline_ms)
		if not ok and not self.stopping then
			if not self.connected_once and self.startup_error == nil then
				self.startup_error = err
				self:signal_connected()
			else
				bcn.log.error("Lark transport runner failed: %s", errors.message(err))
			end
		end
	end)
	if not self.connected_once then
		local remaining = deadline_ms - bcn.monotonic_ms()
		local timer
		if remaining > 0 then
			timer = bcn.timeout(remaining, function()
				if self.connect_waiter == waiter then
					self.connect_waiter = nil
					self.startup_error = api.transport_error("websocket", "TimeoutError")
					bcn.wakeup(waiter)
				end
			end)
		else
			self.connect_waiter = nil
			self.startup_error = api.transport_error("websocket", "TimeoutError")
		end
		if self.connect_waiter == waiter then
			bcn.wait(waiter)
		end
		if timer ~= nil then
			timer.cancel()
		end
	end
	if self.startup_error ~= nil then
		local err = self.startup_error
		self:stop()
		error(err, 0)
	end
end

function Transport:stop()
	self.stopping = true
	self:cancel_sleep()
	self:cancel_heartbeat()
	local ws = self.ws
	self.ws = nil
	if ws ~= nil then
		pcall(ws.close, ws)
	end
	self.fragments = {}
	if self.connect_waiter ~= nil then
		local waiter = self.connect_waiter
		self.connect_waiter = nil
		bcn.wakeup(waiter)
	end
end

function Transport:run(startup_deadline_ms)
	local attempts = 0
	while not self.stopping do
		local first = not self.connected_once
		local ok, err = pcall(function()
			local endpoint_timeout = first and math.max(1, startup_deadline_ms - bcn.monotonic_ms())
				or RECONNECT_ENDPOINT_TIMEOUT_MS
			local endpoint = self.api:get_endpoint(endpoint_timeout)
			self.endpoint = endpoint
			local ws_timeout = first and math.max(1, startup_deadline_ms - bcn.monotonic_ms())
				or RECONNECT_ENDPOINT_TIMEOUT_MS
			self:serve(endpoint, ws_timeout)
			attempts = 0
			if not self.stopping then
				error(api.transport_error("websocket", "closed"), 0)
			end
		end)
		if ok or self.stopping then
			return
		end
		self.ws = nil
		first = not self.connected_once
		local retry_ms
		if first then
			if not errors.is(err, "LarkApiError") and not errors.is(err, "ValueError")
				and bcn.monotonic_ms() + STARTUP_RETRY_MS < startup_deadline_ms then
				retry_ms = STARTUP_RETRY_MS
			end
		else
			attempts = attempts + 1
			local cfg = self:config()
			if not is_authentication_error(err) and (cfg.reconnect_count < 0 or attempts <= cfg.reconnect_count) then
				local nonce_ms = delay_ms(cfg.reconnect_nonce)
				local jitter = nonce_ms > 0 and bcn.random_int(nonce_ms + 1) or 0
				retry_ms = jitter + delay_ms(cfg.reconnect_interval)
			end
		end
		self.publish("channel.connection.failed",
			{ retry_in_ms = retry_ms ~= nil and retry_ms or bcn.json.null },
			{ kind = error_kind(err), message = errors.message(err) })
		if retry_ms == nil then
			if first then
				self.startup_error = err
				self:signal_connected()
			end
			return
		end
		self:sleep_cancelable(retry_ms)
	end
end

function Transport:serve(endpoint, connect_timeout_ms)
	local ok, ws = pcall(websocket.connect, endpoint.url, { timeout_ms = math.ceil(connect_timeout_ms) })
	if not ok then
		local kind = errors.io_code(ws) == "timeout" and "TimeoutError" or "ClientError"
		error(api.transport_error("websocket", kind), 0)
	end
	self.ws = ws
	local alive = true
	bcn.fork(function()
		self:heartbeat(ws, endpoint, function()
			return alive and not self.stopping and self.ws == ws
		end)
	end)
	local ran, err = pcall(function()
		self.publish("channel.connection.connected", { identity = self.identity })
		self:signal_connected()
		while not self.stopping do
			local data, is_binary = ws:receive()
			if data == nil then
				return
			end
			if self.stopping then
				return
			end
			if is_binary then
				self:handle_binary(ws, data)
			end
		end
	end)
	alive = false
	self:cancel_heartbeat()
	if self.ws == ws then
		self.ws = nil
	end
	pcall(ws.close, ws)
	if not ran then
		error(err, 0)
	end
end

function Transport:heartbeat(ws, endpoint, is_alive)
	while is_alive() do
		local wait_ms = delay_ms(self:config().ping_interval)
		if wait_ms <= 0 then
			wait_ms = 120000
		end
		local waiter = {}
		self.hb_waiter = waiter
		local timer = bcn.timeout(wait_ms, function()
			if self.hb_waiter == waiter then
				self.hb_waiter = nil
				self.hb_timer = nil
				bcn.wakeup(waiter)
			end
		end)
		self.hb_timer = timer
		bcn.wait(waiter)
		timer.cancel()
		if self.hb_waiter == waiter then
			self.hb_waiter = nil
			self.hb_timer = nil
		end
		if not is_alive() then
			return
		end
		local sent = pcall(self.send_frame, self, ws, {
			SeqID = 0,
			LogID = 0,
			service = endpoint.service_id,
			method = CONTROL_METHOD,
			headers = { { key = HEADER_TYPE, value = MESSAGE_PING } },
		})
		if not sent then
			return
		end
	end
end

function Transport:send_frame(ws, f)
	ws:send(frame.encode(f), true)
end

function Transport:handle_binary(ws, raw)
	local f = frame.decode(raw)
	local kind = required_header(f.headers, HEADER_TYPE)
	if f.method == CONTROL_METHOD then
		if kind == MESSAGE_PING then
			self:send_frame(ws, {
				SeqID = f.SeqID,
				LogID = f.LogID,
				service = f.service,
				method = CONTROL_METHOD,
				headers = { { key = HEADER_TYPE, value = MESSAGE_PONG } },
				payload = f.payload,
				LogIDNew = f.LogIDNew,
			})
		elseif kind == MESSAGE_PONG and f.payload ~= nil and f.payload ~= "" then
			self:update_config(f.payload)
		end
		return
	end
	if f.method ~= DATA_METHOD then
		errors.raise("FrameDecodeError", "frame method is unsupported")
	end
	if kind ~= MESSAGE_EVENT and kind ~= MESSAGE_CARD then
		errors.raise("FrameDecodeError", "data frame type is unsupported")
	end
	local started_ms = bcn.now()
	local payload = self:assemble(f)
	if payload == nil then
		return
	end
	local ok, decoded = pcall(bcn.json.decode, payload)
	if not ok or not values.map(decoded) then
		self:ack(ws, f, started_ms, status_payload(500))
		return
	end
	if kind == MESSAGE_CARD or CARD_EVENT_TYPES[event_type(decoded)] then
		bcn.fork(function()
			local ran, err = pcall(self.answer_card, self, ws, f, started_ms, decoded)
			if not ran and not self.stopping then
				bcn.log.error("Lark card callback failed: %s", errors.message(err))
			end
		end)
		return
	end
	self:ack(ws, f, started_ms, status_payload(200))
	self.on_event(decoded)
end

function Transport:answer_card(ws, f, started_ms, decoded)
	local answer = self.on_card(decoded)
	local ack_ok = pcall(self.ack, self, ws, f, started_ms, answer.payload)
	if not ack_ok then
		return
	end
	if answer.after ~= nil then
		answer.after()
	end
end

function Transport:assemble(f)
	local total = integer_header(f.headers, HEADER_SUM)
	local sequence = integer_header(f.headers, HEADER_SEQ)
	if total < 1 or sequence < 0 or sequence >= total then
		errors.raise("FrameDecodeError", "fragment sequence is outside its message")
	end
	local payload = f.payload or ""
	if total == 1 then
		return payload
	end
	local now_ms = bcn.now()
	for key, entry in pairs(self.fragments) do
		if now_ms - entry.updated_ms > FRAGMENT_EXPIRY_MS then
			self.fragments[key] = nil
		end
	end
	local msg_id = required_header(f.headers, HEADER_MESSAGE_ID)
	local entry = self.fragments[msg_id]
	if entry == nil then
		entry = { total = total, updated_ms = now_ms, count = 0, parts = {} }
		self.fragments[msg_id] = entry
	end
	if entry.total ~= total then
		errors.raise("FrameDecodeError", "fragment count changed for a message")
	end
	if entry.parts[sequence] == nil then
		entry.count = entry.count + 1
	end
	entry.parts[sequence] = payload
	entry.updated_ms = now_ms
	if entry.count ~= total then
		return nil
	end
	self.fragments[msg_id] = nil
	local ordered = {}
	for i = 0, total - 1 do
		ordered[i + 1] = entry.parts[i]
	end
	return table.concat(ordered)
end

function Transport:ack(ws, f, started_ms, payload)
	local headers = {}
	for i, h in ipairs(f.headers) do
		headers[i] = { key = h.key, value = h.value }
	end
	headers[#headers + 1] = {
		key = HEADER_BIZ_RT,
		value = tostring(math.max(0, bcn.now() - started_ms)),
	}
	self:send_frame(ws, {
		SeqID = f.SeqID,
		LogID = f.LogID,
		service = f.service,
		method = f.method,
		headers = headers,
		payload_encoding = f.payload_encoding,
		payload_type = f.payload_type,
		payload = payload,
		LogIDNew = f.LogIDNew,
	})
end

function Transport:update_config(payload)
	local ok, decoded = pcall(bcn.json.decode, payload)
	if not ok or not values.map(decoded) then
		errors.raise("FrameDecodeError", "pong contains invalid client configuration")
	end
	if self.endpoint ~= nil then
		self.endpoint.client_config = api.client_config(decoded)
	end
end

return transport
