-- Call the Lark OpenAPI with the app's tenant_access_token.
-- Matches 0.3 bazaar_contrib_lark.api.
local bcn = require "bcn"
local http = require "bcn.http"
local attachments = require "bcn.attachments"
local errors = require "errors"
local values = require "values"

local api = {}

local MAX_ERROR_MESSAGE <const> = 256
local TOKEN_REFRESH_MARGIN_MS <const> = 600000
local TOKEN_TIMEOUT_MS <const> = 60000
local CONNECT_TIMEOUT_MS <const> = 10000
local RESOURCE_READ_TIMEOUT_MS <const> = 60000

local DEFAULT_CLIENT_CONFIG = {
	ping_interval = 120,
	reconnect_count = -1,
	reconnect_interval = 120,
	reconnect_nonce = 30,
}
local JSON_HEADERS = { ["Content-Type"] = "application/json" }
local IMAGE_UPLOAD_FIELDS = { image_type = "message" }

function api.api_error(method, http_status, provider_code, message)
	local clipped = values.prefix(message, MAX_ERROR_MESSAGE)
	local code = provider_code ~= nil and provider_code or http_status
	return errors.new("LarkApiError", string.format("Lark %s failed (%s): %s", method, code, clipped), {
		method = method,
		http_status = http_status,
		provider_code = provider_code,
		detail_message = clipped,
	})
end

function api.transport_error(method, error_kind)
	return errors.new("LarkTransportError", string.format("Lark %s transport failed: %s", method, error_kind), {
		method = method,
		error_kind = error_kind,
	})
end

local function transport_kind(err)
	if errors.io_code(err) == "timeout" then
		return "TimeoutError"
	end
	return "ClientError"
end

function api.client_config(payload)
	if not values.map(payload) then
		return DEFAULT_CLIENT_CONFIG
	end
	local cfg = {
		ping_interval = 120,
		reconnect_count = -1,
		reconnect_interval = 120,
		reconnect_nonce = 30,
	}
	if values.int(payload.PingInterval) then
		cfg.ping_interval = payload.PingInterval
	end
	if values.int(payload.ReconnectCount) then
		cfg.reconnect_count = payload.ReconnectCount
	end
	if values.int(payload.ReconnectInterval) then
		cfg.reconnect_interval = payload.ReconnectInterval
	end
	if values.int(payload.ReconnectNonce) then
		cfg.reconnect_nonce = payload.ReconnectNonce
	end
	return cfg
end

local function provider_code(value)
	if values.int(value) then
		return value
	end
	return nil
end

local function optional_response_text(body, field_name)
	local data = body.data
	if not values.map(data) then
		return nil
	end
	local v = data[field_name]
	return values.str(v) and v ~= "" and v or nil
end

local function response_id(body, method, field_name)
	local v = optional_response_text(body, field_name)
	if v == nil then
		error(api.api_error(method, 200, 0, "provider response is missing " .. field_name), 0)
	end
	return v
end

local function query_text(list, field_name)
	if list == nil or #list ~= 1 or list[1] == "" then
		errors.raise("ValueError", "Lark endpoint is missing " .. field_name)
	end
	return list[1]
end

local Api = {}
Api.__index = Api

function api.new(app_id, app_secret, base_url)
	return setmetatable({
		app_id = app_id,
		app_secret = app_secret,
		base_url = (base_url:gsub("/+$", "")),
		token = nil,
		auth_headers = nil,
		json_auth_headers = nil,
		refresh_at_ms = 0,
		refreshing = false,
		refresh_waiters = {},
	}, Api)
end

function Api:safe_message(value)
	local msg = values.str(value) and value ~= "" and value or "provider rejected request"
	if self.app_secret and self.app_secret ~= "" then
		msg = values.replace(msg, self.app_secret, "<redacted>")
	end
	if self.token and self.token ~= "" then
		msg = values.replace(msg, self.token, "<redacted>")
	end
	return values.prefix(msg, MAX_ERROR_MESSAGE)
end

function Api:check_provider_result(body, method)
	local code = provider_code(body.code)
	if code ~= 0 then
		error(api.api_error(method, 200, code, self:safe_message(body.msg)), 0)
	end
end

function Api:request_json(method, http_method, path, timeout_ms, headers, json_body)
	if timeout_ms ~= nil then
		timeout_ms = math.ceil(timeout_ms)
		if timeout_ms <= 0 then
			error(api.transport_error(method, "TimeoutError"), 0)
		end
	end
	local body_str
	if json_body ~= nil then
		body_str = bcn.json.encode(json_body)
		if headers == nil then
			headers = JSON_HEADERS
		end
	end
	local ok, resp = pcall(http.request, {
		method = http_method,
		url = self.base_url .. path,
		headers = headers,
		body = body_str,
		timeout_ms = timeout_ms,
		connect_timeout_ms = CONNECT_TIMEOUT_MS,
	})
	if not ok then
		error(api.transport_error(method, transport_kind(resp)), 0)
	end
	local decoded_ok, decoded = pcall(bcn.json.decode, resp.body)
	if not decoded_ok then
		error(api.api_error(method, resp.status, nil, "provider returned invalid JSON"), 0)
	end
	if not values.map(decoded) then
		error(api.api_error(method, resp.status, nil, "provider response is not an object"), 0)
	end
	if resp.status < 200 or resp.status >= 300 then
		error(api.api_error(method, resp.status, provider_code(decoded.code), self:safe_message(decoded.msg)), 0)
	end
	return decoded
end

function Api:refresh_token()
	local issued_ms = bcn.monotonic_ms()
	local body = self:request_json(
		"tenant_access_token",
		"POST",
		"/open-apis/auth/v3/tenant_access_token/internal",
		TOKEN_TIMEOUT_MS,
		JSON_HEADERS,
		{ app_id = self.app_id, app_secret = self.app_secret }
	)
	self:check_provider_result(body, "tenant_access_token")
	local token = body.tenant_access_token
	local expire = body.expire
	if not values.str(token) or values.is_blank(token) then
		error(api.api_error("tenant_access_token", 200, 0, "provider response is missing tenant_access_token"), 0)
	end
	if not values.int(expire) or expire <= 0 then
		error(api.api_error("tenant_access_token", 200, 0, "provider response contains an invalid expiry"), 0)
	end
	local margin_ms = math.min(TOKEN_REFRESH_MARGIN_MS, math.max(1000, expire * 500))
	local auth = "Bearer " .. token
	self.token = token
	self.auth_headers = { Authorization = auth }
	self.json_auth_headers = { Authorization = auth, ["Content-Type"] = "application/json" }
	self.refresh_at_ms = issued_ms + expire * 1000 - margin_ms
	return token
end

-- tenant_access_token returns the cached token, deduplicating concurrent refreshes.
function Api:tenant_access_token(method, timeout_ms)
	if self.token ~= nil and bcn.monotonic_ms() < self.refresh_at_ms then
		return self.token
	end
	if not self.refreshing then
		self.refreshing = true
		bcn.fork(function()
			local ok, res = pcall(self.refresh_token, self)
			self.refreshing = false
			local waiters = self.refresh_waiters
			self.refresh_waiters = {}
			for i = 1, #waiters do
				local w = waiters[i]
				if not w.done then
					w.done = true
					w.ok = ok
					w.res = res
					bcn.wakeup(w.co)
				end
			end
		end)
	end
	local co = coroutine.running()
	local waiter = { co = co, done = false }
	self.refresh_waiters[#self.refresh_waiters + 1] = waiter
	if not waiter.done then
		if timeout_ms ~= nil then
			local wait_ms = math.ceil(timeout_ms)
			if wait_ms <= 0 then
				waiter.done = true
				error(api.transport_error(method or "tenant_access_token", "TimeoutError"), 0)
			end
			bcn.sleep(math.min(wait_ms, bcn.timer_max_delay_ms), co)
		else
			bcn.wait(co)
		end
	end
	if not waiter.done then
		waiter.done = true
		error(api.transport_error(method or "tenant_access_token", "TimeoutError"), 0)
	end
	if not waiter.ok then
		error(waiter.res, 0)
	end
	return waiter.res
end

function Api:call(method, http_method, path, timeout_ms, json_body)
	local deadline = bcn.monotonic_ms() + timeout_ms
	self:tenant_access_token(method, timeout_ms)
	local headers = json_body ~= nil and self.json_auth_headers or self.auth_headers
	local remaining = deadline - bcn.monotonic_ms()
	if remaining <= 0 then
		error(api.transport_error(method, "TimeoutError"), 0)
	end
	local body = self:request_json(method, http_method, path, remaining, headers, json_body)
	self:check_provider_result(body, method)
	return body
end

function Api:get_endpoint(timeout_ms)
	local body = self:request_json(
		"ws_endpoint",
		"POST",
		"/callback/ws/endpoint",
		timeout_ms,
		JSON_HEADERS,
		{ AppID = self.app_id, AppSecret = self.app_secret }
	)
	self:check_provider_result(body, "ws_endpoint")
	local data = body.data
	if not values.map(data) then
		error(api.api_error("ws_endpoint", 200, 0, "provider response is missing endpoint data"), 0)
	end
	local url = data.URL
	if not values.str(url) or url == "" then
		error(api.api_error("ws_endpoint", 200, 0, "provider response is missing endpoint URL"), 0)
	end
	local ok_url, parsed = pcall(bcn.url.parse, url)
	if not ok_url or parsed.scheme ~= "wss" or parsed.host == "" then
		error(api.api_error("ws_endpoint", 200, 0, "provider endpoint URL is invalid"), 0)
	end
	local ok_query, query = pcall(bcn.url.query_decode, parsed.raw_query)
	if not ok_query then
		error(api.api_error("ws_endpoint", 200, 0, "provider endpoint URL query is invalid"), 0)
	end
	local service_id = values.integer(query_text(query.service_id, "service_id"))
	if service_id == nil then
		errors.raise("ValueError", "Lark endpoint service_id is invalid")
	end
	return {
		url = url,
		service_id = service_id,
		device_id = query_text(query.device_id, "device_id"),
		client_config = api.client_config(data.ClientConfig),
	}
end

function Api:get_bot_info(timeout_ms)
	return self:call("bot_info", "GET", "/open-apis/bot/v3/info", timeout_ms)
end

function Api:get_user(open_id, timeout_ms)
	return self:call("contact_user", "GET",
		"/open-apis/contact/v3/users/" .. bcn.url.quote(open_id) .. "?user_id_type=open_id", timeout_ms)
end

function Api:get_chat(chat_id, timeout_ms)
	return self:call("chat_get", "GET", "/open-apis/im/v1/chats/" .. bcn.url.quote(chat_id), timeout_ms)
end

function Api:get_message(message_id, timeout_ms)
	return self:call("message_get", "GET",
		"/open-apis/im/v1/messages/" .. bcn.url.quote(message_id) .. "?user_id_type=open_id", timeout_ms)
end

function Api:send_message(receive_id, receive_id_type, message_type, content, uuid, timeout_ms)
	local body = self:call("message_create", "POST",
		"/open-apis/im/v1/messages?receive_id_type=" .. bcn.url.quote(receive_id_type), timeout_ms, {
			receive_id = receive_id,
			msg_type = message_type,
			content = content,
			uuid = uuid,
		})
	return {
		message_id = response_id(body, "message_create", "message_id"),
		chat_id = optional_response_text(body, "chat_id"),
	}
end

function Api:reply_message(message_id, message_type, content, reply_in_thread, uuid, timeout_ms)
	local body = self:call("message_reply", "POST",
		"/open-apis/im/v1/messages/" .. bcn.url.quote(message_id) .. "/reply", timeout_ms, {
			msg_type = message_type,
			content = content,
			reply_in_thread = reply_in_thread == true,
			uuid = uuid,
		})
	return {
		message_id = response_id(body, "message_reply", "message_id"),
		chat_id = optional_response_text(body, "chat_id"),
	}
end

function Api:create_reaction(message_id, emoji_type, timeout_ms)
	local body = self:call("message_reaction_create", "POST",
		"/open-apis/im/v1/messages/" .. bcn.url.quote(message_id) .. "/reactions", timeout_ms, {
			reaction_type = { emoji_type = emoji_type },
		})
	return response_id(body, "message_reaction_create", "reaction_id")
end

function Api:update_card(token, card, timeout_ms)
	self:call("card_update", "POST", "/open-apis/interactive/v1/card/update", timeout_ms, {
		token = token,
		card = card,
	})
end

function Api:patch_card(message_id, card, timeout_ms)
	self:call("message_patch", "PATCH", "/open-apis/im/v1/messages/" .. bcn.url.quote(message_id), timeout_ms, {
		content = bcn.json.encode(card),
	})
end

function Api:upload_multipart(method, path, field, fields, file_path, stamp, filename, media_type, timeout_ms)
	local deadline = bcn.monotonic_ms() + timeout_ms
	self:tenant_access_token(method, timeout_ms)
	local headers = self.auth_headers
	local remaining = deadline - bcn.monotonic_ms()
	if remaining <= 0 then
		error(api.transport_error(method, "TimeoutError"), 0)
	end
	local ok, resp = pcall(attachments.upload, {
		path = file_path,
		url = self.base_url .. path,
		method = "POST",
		headers = headers,
		field = field,
		fields = fields,
		name = filename,
		content_type = media_type,
		stamp = stamp,
		timeout_ms = math.ceil(remaining),
		connect_timeout_ms = CONNECT_TIMEOUT_MS,
	})
	if not ok then
		local code = errors.io_code(resp)
		if code == "changed" then
			errors.raise("ValueError", "Lark attachment changed after preflight: " .. filename)
		end
		if code == "timeout" or code == "transport" or code == "grant_denied" then
			error(api.transport_error(method, transport_kind(resp)), 0)
		end
		errors.raise("OSError", self:safe_message(errors.message(resp)))
	end
	local decoded_ok, decoded = pcall(bcn.json.decode, resp.body)
	if not decoded_ok then
		error(api.api_error(method, resp.status, nil, "provider returned invalid JSON"), 0)
	end
	if not values.map(decoded) then
		error(api.api_error(method, resp.status, nil, "provider response is not an object"), 0)
	end
	if resp.status < 200 or resp.status >= 300 then
		error(api.api_error(method, resp.status, provider_code(decoded.code), self:safe_message(decoded.msg)), 0)
	end
	self:check_provider_result(decoded, method)
	return decoded
end

function Api:upload_image(file_path, stamp, filename, media_type, timeout_ms)
	local body = self:upload_multipart("image_upload", "/open-apis/im/v1/images", "image",
		IMAGE_UPLOAD_FIELDS, file_path, stamp, filename, media_type, timeout_ms)
	return response_id(body, "image_upload", "image_key")
end

function Api:upload_file(file_path, stamp, file_type, filename, media_type, timeout_ms)
	local body = self:upload_multipart("file_upload", "/open-apis/im/v1/files", "file",
		{ file_type = file_type, file_name = filename }, file_path, stamp, filename, media_type, timeout_ms)
	return response_id(body, "file_upload", "file_key")
end

function Api:download_resource(message_id, file_key, resource_type, attachment_id, name, kind, media_type)
	self:tenant_access_token("message_resource", TOKEN_TIMEOUT_MS)
	local headers = self.auth_headers
	local url = string.format("%s/open-apis/im/v1/messages/%s/resources/%s?type=%s",
		self.base_url,
		bcn.url.quote(message_id),
		bcn.url.quote(file_key),
		bcn.url.quote(resource_type))
	local ok, result = pcall(attachments.download, {
		url = url,
		headers = headers,
		attachment_id = attachment_id,
		name = name,
		kind = kind,
		media_type = media_type,
		connect_timeout_ms = CONNECT_TIMEOUT_MS,
		read_timeout_ms = RESOURCE_READ_TIMEOUT_MS,
	})
	if not ok then
		if errors.io_code(result) == "http_status" and values.int(result.status) then
			error(api.api_error("message_resource", result.status, nil, "provider rejected message resource"), 0)
		end
		error(api.transport_error("message_resource", transport_kind(result)), 0)
	end
	return result
end

return api
