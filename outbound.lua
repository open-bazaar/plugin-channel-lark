-- Prepare outbound Lark payloads and translate provider errors into ChannelErrorDetail.
-- Matches 0.3 bazaar_contrib_lark.outbound.
local bcn = require "bcn"
local errors = require "errors"

local outbound = {}

outbound.MAX_MARKDOWN_CODEPOINTS = 3500

local AUTHENTICATION_CODES = {
	[403] = true,
	[514] = true,
	[1000040344] = true,
	[1000040350] = true,
}

local RATE_LIMIT_CODES = {
	[99991400] = true,
}

local POST_MD_NODE = { tag = "md", text = "" }
local POST_PAYLOAD = {
	zh_cn = {
		title = "",
		content = { { POST_MD_NODE } },
	},
}

function outbound.markdown_post_content(md)
	POST_MD_NODE.text = md
	local ok, encoded = pcall(bcn.json.encode, POST_PAYLOAD)
	POST_MD_NODE.text = ""
	if not ok then
		error(encoded, 0)
	end
	return encoded
end

function outbound.channel_error(err, phase)
	if errors.is(err) and err.detail ~= nil then
		return err
	end
	local msg = errors.message(err)
	if errors.is(err, "LarkTransportError") then
		local cls = err.error_kind == "TimeoutError" and "ChannelTimeoutError" or "ChannelConnectionError"
		return errors.channel(cls, msg, { phase = phase })
	end
	if errors.class(err) == "TimeoutError" then
		return errors.channel("ChannelTimeoutError", msg ~= "" and msg or "Lark call timed out", { phase = phase })
	end
	if errors.is(err, "LarkApiError") then
		local code = tostring(err.provider_code or err.http_status)
		if err.http_status == 401 or err.http_status == 403 or AUTHENTICATION_CODES[err.provider_code] then
			return errors.channel("ChannelAuthenticationError", msg, { phase = phase, code = code })
		end
		if err.http_status == 429 or RATE_LIMIT_CODES[err.provider_code] then
			return errors.channel("ChannelRateLimitError", msg, { phase = phase, code = code })
		end
		if err.provider_code == 0
			or (err.http_status ~= nil and err.http_status >= 500)
			or (err.provider_code == nil and err.http_status ~= nil and err.http_status >= 200 and err.http_status < 300) then
			return errors.channel("ChannelError", msg, { phase = phase, retryable = true, code = code })
		end
		return errors.channel("ChannelRejectedError", msg, { phase = phase, code = code })
	end
	return errors.channel("ChannelError", msg ~= "" and msg or errors.class(err), { phase = phase })
end

return outbound
