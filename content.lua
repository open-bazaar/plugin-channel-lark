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
	if not values.list(raw) or #raw == 0 then
		return values.EMPTY
	end
	local mentions = nil
	for i = 1, #raw do
		local item = raw[i]
		if values.map(item) then
			local key = content.provider_text(item.key)
			if key ~= nil then
				local mid = item.id
				local open_id = values.map(mid) and content.provider_text(mid.open_id) or nil
				if mentions == nil then
					mentions = {}
				end
				mentions[key] = {
					key = key,
					open_id = open_id,
					display_name = content.provider_text(item.name) or open_id or key,
				}
			end
		end
	end
	return mentions or values.EMPTY
end

local function by_longer_key(a, b)
	if #a ~= #b then
		return #a > #b
	end
	return a < b
end

local function sorted_mention_keys(mentions)
	local k = next(mentions)
	if k == nil or next(mentions, k) == nil then
		return nil
	end
	local keys = {}
	for key in pairs(mentions) do
		keys[#keys + 1] = key
	end
	table.sort(keys, by_longer_key)
	return keys
end

local function replace_mentions(text, mentions, bot_open_id, sorted_keys)
	local k, first = next(mentions)
	if k == nil then
		return text
	end
	if next(mentions, k) == nil then
		local rep = first.open_id == bot_open_id and "" or ("@" .. first.display_name)
		return bcn.text.replace(text, k, rep)
	end
	local keys = sorted_keys or sorted_mention_keys(mentions)
	local rendered = text
	for i = 1, #keys do
		local key = keys[i]
		local mention = mentions[key]
		local rep = mention.open_id == bot_open_id and "" or ("@" .. mention.display_name)
		rendered = bcn.text.replace(rendered, key, rep)
	end
	return rendered
end

local function decode_content(raw)
	if values.map(raw) then
		return raw, false
	end
	if not values.str(raw) then
		return values.EMPTY, true
	end
	local ok, decoded = pcall(bcn.json.decode, raw)
	if not ok then
		return values.EMPTY, true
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

local function render_tag(node, tag, mentions, bot_open_id, resources, sorted_keys)
	if TEXT_TAGS[tag] then
		local text = values.str(node.text) and node.text or ""
		return replace_mentions(text, mentions, bot_open_id, sorted_keys)
	end
	if tag == "a" or tag == "link" then
		local label_src = values.truthy(node.text) and node.text or (values.truthy(node.content) and node.content or "")
		local label = render_post(label_src, mentions, bot_open_id, resources, sorted_keys)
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
	local rendered = render_post(children, mentions, bot_open_id, resources, sorted_keys)
	if BLOCK_TAGS[tag] then
		return rendered .. "\n"
	end
	return rendered
end

render_post = function(value, mentions, bot_open_id, resources, sorted_keys)
	if values.str(value) then
		return replace_mentions(value, mentions, bot_open_id, sorted_keys)
	end
	if values.list(value) then
		local n = #value
		if n == 0 then
			return ""
		end
		if n == 1 then
			return render_post(value[1], mentions, bot_open_id, resources, sorted_keys)
		end
		local out = table.create(n, 0)
		for i = 1, n do
			out[i] = render_post(value[i], mentions, bot_open_id, resources, sorted_keys)
		end
		return table.concat(out)
	end
	if not values.map(value) then
		return ""
	end
	local tag = value.tag
	if values.str(tag) then
		return render_tag(value, tag, mentions, bot_open_id, resources, sorted_keys)
	end
	local title_part
	if not values.null(value.title) then
		title_part = render_post(value.title, mentions, bot_open_id, resources, sorted_keys)
	end
	local body = value.content
	local body_part
	if values.list(body) then
		local n = #body
		if n == 0 then
			body_part = ""
		elseif n == 1 then
			body_part = render_post(body[1], mentions, bot_open_id, resources, sorted_keys)
		else
			local rows = table.create(n, 0)
			for i = 1, n do
				rows[i] = render_post(body[i], mentions, bot_open_id, resources, sorted_keys)
			end
			body_part = table.concat(rows, "\n")
		end
	elseif not values.null(body) then
		body_part = render_post(body, mentions, bot_open_id, resources, sorted_keys)
	end
	if title_part ~= nil and body_part ~= nil then
		return title_part .. "\n" .. body_part
	end
	if title_part ~= nil then
		return title_part
	end
	if body_part ~= nil then
		return body_part
	end
	if values.str(value.text) then
		return replace_mentions(value.text, mentions, bot_open_id, sorted_keys)
	end
	return ""
end

local function unique_resources(resources)
	local n = #resources
	if n == 0 then
		return values.EMPTY
	end
	if n == 1 then
		return resources
	end
	local unique = table.create(n, 0)
	local seen = table.create(0, n)
	for i = 1, n do
		local res = resources[i]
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
				resources = values.EMPTY,
				content_error = true,
			}
		end
		return {
			message_type = "text",
			body = bcn.text.trim(replace_mentions(text, mentions, bot_open_id)),
			resources = values.EMPTY,
			content_error = content_error,
		}
	end
	if message_type == "post" then
		local resources = {}
		local sorted_keys = sorted_mention_keys(mentions)
		local body = bcn.text.trim(render_post(select_post_locale(value), mentions, bot_open_id, resources, sorted_keys))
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
		resources = values.EMPTY,
		content_error = content_error,
	}
end

return content
