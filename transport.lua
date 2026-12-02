-- Hold the Lark long connection: protobuf frames, heartbeats, acknowledgements, reconnection.
-- Matches 0.3 bazaar_contrib_lark.transport.
local bcn = require "bcn"
local websocket = require "bcn.websocket"
local api = require "api"
local errors = require "errors"
local frame = require "frame"
local values = require "values"

local transport = {}

local CONTROL_METHOD <const> = 0
local DATA_METHOD <const> = 1
local HEADER_TYPE <const> = "type"
local HEADER_MESSAGE_ID <const> = "message_id"
local HEADER_SUM <const> = "sum"
local HEADER_SEQ <const> = "seq"
local HEADER_BIZ_RT <const> = "biz_rt"
local MESSAGE_EVENT <const> = "event"
local MESSAGE_CARD <const> = "card"
local MESSAGE_PING <const> = "ping"
local MESSAGE_PONG <const> = "pong"

local FRAGMENT_EXPIRY_MS <const> = 5000
local CONNECT_TIMEOUT_MS <const> = 10000
local RECONNECT_ENDPOINT_TIMEOUT_MS <const> = 30000
local STARTUP_RETRY_MS <const> = 250
local STATUS_OK_PAYLOAD <const> = bcn.json.encode({ code = 200 })
local STATUS_ERR_PAYLOAD <const> = bcn.json.encode({ code = 500 })
local PING_HEADERS = { { key = HEADER_TYPE, value = MESSAGE_PING } }
local PONG_HEADERS = { { key = HEADER_TYPE, value = MESSAGE_PONG } }
-- Scratch header appended only across synchronous frame.encode and removed before yielding.
local BIZ_RT_HEADER = { key = HEADER_BIZ_RT, value = "" }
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
	return frame.unique_header(headers, key)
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
		connect_co = nil,
		sleep_co = nil,
		hb_co = nil,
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
	local co = self.sleep_co
	if co ~= nil then
		self.sleep_co = nil
		bcn.wakeup(co)
	end
end

function Transport:cancel_heartbeat()
	local co = self.hb_co
	if co ~= nil then
		self.hb_co = nil
		bcn.wakeup(co)
	end
end

function Transport:sleep_cancelable(ms)
	if ms <= 0 or self.stopping then
		return
	end
	local co = coroutine.running()
	self.sleep_co = co
	bcn.sleep(math.min(ms, bcn.timer_max_delay_ms), co)
	if self.sleep_co == co then
		self.sleep_co = nil
	end
end

function Transport:signal_connected()
	self.connected_once = true
	local co = self.connect_co
	if co ~= nil then
		self.connect_co = nil
		bcn.wakeup(co)
	end
end

function Transport:start(timeout_ms)
	local deadline_ms = bcn.monotonic_ms() + math.ceil(math.max(0, timeout_ms))
	self.stopping = false
	self.connected_once = false
	self.startup_error = nil
	local co = coroutine.running()
	self.connect_co = co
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
		if remaining <= 0 then
			self.connect_co = nil
			self.startup_error = api.transport_error("websocket", "TimeoutError")
		else
			local res = bcn.sleep(math.min(remaining, bcn.timer_max_delay_ms), co)
			if self.connect_co == co then
				self.connect_co = nil
			end
			if res ~= "BREAK" and not self.connected_once and not self.stopping and self.startup_error == nil then
				self.startup_error = api.transport_error("websocket", "TimeoutError")
			end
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
	if next(self.fragments) ~= nil then
		self.fragments = {}
	end
	local co = self.connect_co
	if co ~= nil then
		self.connect_co = nil
		bcn.wakeup(co)
	end
end

function Transport:run(startup_deadline_ms)
	self.reconnect_attempts = 0
	while not self.stopping do
		local first = not self.connected_once
		local ok, err = pcall(function()
			local endpoint_timeout = first and math.max(1, startup_deadline_ms - bcn.monotonic_ms())
				or RECONNECT_ENDPOINT_TIMEOUT_MS
			local endpoint = self.api:get_endpoint(endpoint_timeout)
			self.endpoint = endpoint
			local ws_timeout = first and math.max(1, startup_deadline_ms - bcn.monotonic_ms()) or nil
			self:serve(endpoint, ws_timeout)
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
			self.reconnect_attempts = self.reconnect_attempts + 1
			local cfg = self:config()
			if not is_authentication_error(err) and (cfg.reconnect_count < 0 or self.reconnect_attempts <= cfg.reconnect_count) then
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

function Transport:read_loop(ws)
	self.publish("channel.connection.connected", { identity = self.identity })
	self:signal_connected()
	while not self.stopping do
		local data, is_binary = ws:receive()
		if data == nil or self.stopping then
			return
		end
		if is_binary then
			self:handle_binary(ws, data)
		end
	end
end

function Transport:serve(endpoint, startup_timeout_ms)
	local ws_opts = { connect_timeout_ms = CONNECT_TIMEOUT_MS }
	if startup_timeout_ms ~= nil then
		ws_opts.timeout_ms = math.ceil(startup_timeout_ms)
	end
	local ok, ws = pcall(websocket.connect, endpoint.url, ws_opts)
	if not ok then
		local kind = errors.io_code(ws) == "timeout" and "TimeoutError" or "ClientError"
		error(api.transport_error("websocket", kind), 0)
	end
	self.ws = ws
	self.reconnect_attempts = 0
	bcn.fork(function()
		self:heartbeat(ws, endpoint)
	end)
	local ran, err = pcall(self.read_loop, self, ws)
	if self.ws == ws then
		self.ws = nil
	end
	self:cancel_heartbeat()
	if next(self.fragments) ~= nil then
		self.fragments = {}
	end
	pcall(ws.close, ws)
	if not ran then
		error(err, 0)
	end
end

function Transport:heartbeat(ws, endpoint)
	local ping_raw = frame.encode({
		SeqID = 0,
		LogID = 0,
		service = endpoint.service_id,
		method = CONTROL_METHOD,
		headers = PING_HEADERS,
	})
	local co = coroutine.running()
	while not self.stopping and self.ws == ws do
		local wait_ms = delay_ms(self:config().ping_interval)
		if wait_ms <= 0 then
			wait_ms = 120000
		end
		self.hb_co = co
		bcn.sleep(math.min(wait_ms, bcn.timer_max_delay_ms), co)
		if self.hb_co == co then
			self.hb_co = nil
		end
		if self.stopping or self.ws ~= ws then
			return
		end
		local sent = pcall(ws.send, ws, ping_raw, true)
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
			f.headers = PONG_HEADERS
			f.payload_encoding = nil
			f.payload_type = nil
			self:send_frame(ws, f)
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
	local started_ms = bcn.monotonic_ms()
	local payload = self:assemble(f)
	if payload == nil then
		return
	end
	local ok, decoded = pcall(bcn.json.decode, payload)
	if not ok or not values.map(decoded) then
		self:ack(ws, f, started_ms, STATUS_ERR_PAYLOAD)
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
	self:ack(ws, f, started_ms, STATUS_OK_PAYLOAD)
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
	local now_ms = bcn.monotonic_ms()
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
	local slot = sequence + 1
	if entry.parts[slot] == nil then
		entry.count = entry.count + 1
	end
	entry.parts[slot] = payload
	entry.updated_ms = now_ms
	if entry.count ~= total then
		return nil
	end
	self.fragments[msg_id] = nil
	return table.concat(entry.parts, "", 1, total)
end

function Transport:ack(ws, f, started_ms, payload)
	local headers = f.headers
	local idx = #headers + 1
	BIZ_RT_HEADER.value = tostring(math.max(0, bcn.monotonic_ms() - started_ms))
	headers[idx] = BIZ_RT_HEADER
	f.payload = payload
	local ok, raw = pcall(frame.encode, f)
	headers[idx] = nil
	BIZ_RT_HEADER.value = ""
	if not ok then
		error(raw, 0)
	end
	ws:send(raw, true)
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
