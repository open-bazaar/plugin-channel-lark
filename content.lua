-- Read the body, mentions and resources of a Lark message.
-- Matches 0.3 bazaar_contrib_lark.content.
local bcn = require "bcn"
local values = require "values"

local content = {}

local RESOURCE_TYPES = { image = true, file = true, audio = true, media = true, sticker = true }

function content.provider_text(value)
	if not values.str(value) or value == "" or value:find("[\r\n]") then
		return nil
	end
	return value
end

function content.provider_time_ms(value)
	if values.int(value) and value >= 0 then
		return value
	end
	if values.str(value) and value:match "^%d+$" then
		return math.tointeger(tonumber(value, 10))
	end
	return nil
end

function content.is_safe_filename(value)
	if not values.str(value) or value == "" or values.length(value) > 255 then
		return false
	end
	if value:find("[/\\]") then
		return false
	end
	for i = 1, #value do
		local b = value:byte(i)
		if b < 32 or b == 127 then
			return false
		end
	end
	return true
end

function content.safe_filename(value, fallback)
	if content.is_safe_filename(value) then
		return value
	end
	return fallback
end

function content.parse_mentions(raw)
	if not values.list(raw) then
		return {}
	end
	local mentions = {}
	for _, item in ipairs(raw) do
		if values.map(item) then
			local key = content.provider_text(item.key)
			if key ~= nil then
				local mid = item.id
				local open_id = values.map(mid) and content.provider_text(mid.open_id) or nil
				mentions[key] = {
					key = key,
					open_id = open_id,
					display_name = content.provider_text(item.name) or open_id or key,
				}
			end
		end
	end
	return mentions
end

local function by_longer_key(a, b)
	if #a ~= #b then
		return #a > #b
	end
	return a < b
end

local function replace_mentions(text, mentions, bot_open_id)
	if next(mentions) == nil then
		return text
	end
	local keys = {}
	for k in pairs(mentions) do
		keys[#keys + 1] = k
	end
	table.sort(keys, by_longer_key)
	local rendered = text
	for _, key in ipairs(keys) do
		local mention = mentions[key]
		local rep = mention.open_id == bot_open_id and "" or ("@" .. mention.display_name)
		rendered = values.replace(rendered, key, rep)
	end
	return rendered
end

local function decode_content(raw)
	if values.map(raw) then
		return raw, false
	end
	if not values.str(raw) then
		return {}, true
	end
	local ok, decoded = pcall(bcn.json.decode, raw)
	if not ok then
		return {}, true
	end
	return decoded, not values.map(decoded)
end

local POST_LOCALES = { "zh_cn", "en_us", "ja_jp", "ko_kr" }

local function select_post_locale(value)
	if not values.map(value) then
		return value
	end
	if value.title ~= nil or value.content ~= nil then
		return value
	end
	for _, locale in ipairs(POST_LOCALES) do
		local v = value[locale]
		if values.map(v) or values.list(v) then
			return v
		end
	end
	for _, v in pairs(value) do
		if values.map(v) or values.list(v) then
			return v
		end
	end
	return value
end

local KEY_FIELDS = { "file_key", "image_key", "audio_key", "media_key", "sticker_key", "resource_key", "key" }
local NAME_FIELDS = { "file_name", "name", "filename", "alt", "text" }

local function make_resource(value, resource_type)
	local mapping = values.map(value) and value or values.EMPTY
	local key
	for _, field in ipairs(KEY_FIELDS) do
		local cand = mapping[field]
		if values.str(cand) and cand ~= "" then
			key = cand
			break
		end
	end
	local raw_name
	for _, field in ipairs(NAME_FIELDS) do
		local cand = mapping[field]
		if values.str(cand) and cand ~= "" then
			raw_name = cand
			break
		end
	end
	local explicit_name = content.is_safe_filename(raw_name) and raw_name or nil
	local name = explicit_name or resource_type
	return {
		file_key = key,
		resource_type = resource_type,
		name = name,
		explicit_name = explicit_name,
		media_type = content.provider_text(mapping.mime_type),
		placeholder = "[" .. resource_type .. ": " .. name .. "]",
	}
end

local function resource_type_for_tag(tag)
	if tag == "img" or tag == "image" then
		return "image"
	end
	if tag == "video" then
		return "media"
	end
	return RESOURCE_TYPES[tag] and tag or nil
end

local function render_mention_node(node, mentions, bot_open_id)
	local key = node.key
	local mention = values.str(key) and mentions[key] or nil
	if mention == nil then
		local open_id = values.str(node.user_id) and node.user_id or (values.str(node.open_id) and node.open_id or nil)
		if open_id ~= nil then
			for _, item in pairs(mentions) do
				if item.open_id == open_id then
					mention = item
					break
				end
			end
			if mention == nil then
				return open_id == bot_open_id and "" or ("@" .. open_id)
			end
		end
	end
	if mention ~= nil then
		return mention.open_id == bot_open_id and "" or ("@" .. mention.display_name)
	end
	return values.str(node.text) and node.text or "@user"
end

local TEXT_TAGS = { text = true, code = true, pre = true, del = true, bold = true, underline = true, italic = true }
local BLOCK_TAGS = { title = true, paragraph = true, p = true, li = true, list = true, blockquote = true, quote = true }

local render_post

local function render_tag(node, tag, mentions, bot_open_id, resources)
	if TEXT_TAGS[tag] then
		local text = values.str(node.text) and node.text or ""
		return replace_mentions(text, mentions, bot_open_id)
	end
	if tag == "a" or tag == "link" then
		local label_src = values.truthy(node.text) and node.text or (values.truthy(node.content) and node.content or "")
		local label = render_post(label_src, mentions, bot_open_id, resources)
		local href = values.truthy(node.href) and node.href or node.url
		if values.str(href) and href ~= "" then
			return label ~= "" and (label .. " (" .. href .. ")") or href
		end
		return label
	end
	if tag == "at" then
		return render_mention_node(node, mentions, bot_open_id)
	end
	local rtype = resource_type_for_tag(tag)
	if rtype ~= nil then
		local res = make_resource(node, rtype)
		resources[#resources + 1] = res
		return res.placeholder
	end
	local children = node.content
	if values.null(children) then
		children = node.children
	end
	if values.null(children) then
		children = node.text
	end
	local rendered = render_post(children, mentions, bot_open_id, resources)
	if BLOCK_TAGS[tag] then
		return rendered .. "\n"
	end
	return rendered
end

render_post = function(value, mentions, bot_open_id, resources)
	if values.str(value) then
		return replace_mentions(value, mentions, bot_open_id)
	end
	if values.list(value) then
		local out = {}
		for i, child in ipairs(value) do
			out[i] = render_post(child, mentions, bot_open_id, resources)
		end
		return table.concat(out)
	end
	if not values.map(value) then
		return ""
	end
	local tag = value.tag
	if values.str(tag) then
		return render_tag(value, tag, mentions, bot_open_id, resources)
	end
	local parts = {}
	if not values.null(value.title) then
		parts[#parts + 1] = render_post(value.title, mentions, bot_open_id, resources)
	end
	local body = value.content
	if values.list(body) then
		local rows = {}
		for i, row in ipairs(body) do
			rows[i] = render_post(row, mentions, bot_open_id, resources)
		end
		parts[#parts + 1] = table.concat(rows, "\n")
	elseif not values.null(body) then
		parts[#parts + 1] = render_post(body, mentions, bot_open_id, resources)
	end
	if #parts > 0 then
		return table.concat(parts, "\n")
	end
	if values.str(value.text) then
		return replace_mentions(value.text, mentions, bot_open_id)
	end
	return ""
end

local function unique_resources(resources)
	local unique, seen = {}, {}
	for _, res in ipairs(resources) do
		local k = tostring(res.file_key or "") .. "\0" .. res.resource_type
		if not seen[k] then
			seen[k] = true
			unique[#unique + 1] = res
		end
	end
	return unique
end

function content.project_content(message_type, raw_content, mentions, bot_open_id)
	local value, content_error = decode_content(raw_content)
	if message_type == "text" then
		local text = values.map(value) and value.text or nil
		if not values.str(text) then
			return {
				message_type = "text",
				body = "[invalid lark content: text]",
				resources = {},
				content_error = true,
			}
		end
		return {
			message_type = "text",
			body = values.strip(replace_mentions(text, mentions, bot_open_id)),
			resources = {},
			content_error = content_error,
		}
	end
	if message_type == "post" then
		local resources = {}
		local body = values.strip(render_post(select_post_locale(value), mentions, bot_open_id, resources))
		return {
			message_type = "post",
			body = body ~= "" and body or "[lark post]",
			resources = unique_resources(resources),
			content_error = content_error,
		}
	end
	if RESOURCE_TYPES[message_type] or message_type == "video" then
		local res = make_resource(value, message_type == "video" and "media" or message_type)
		return {
			message_type = message_type,
			body = res.placeholder,
			resources = { res },
			content_error = content_error,
		}
	end
	return {
		message_type = "unsupported:" .. message_type,
		body = "[unsupported lark message type: " .. message_type .. "]",
		resources = {},
		content_error = content_error,
	}
end

return content
