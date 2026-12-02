-- JSON type checks, string helpers, URL encoding, and base64 encoding.
local bcn = require "bcn"

local values = {}

values.EMPTY = {}

local ARRAY = getmetatable(bcn.json.array())

function values.null(v)
	return v == nil or v == bcn.json.null
end

function values.int(v)
	return math.type(v) == "integer"
end

function values.number(v)
	return type(v) == "number"
end

function values.str(v)
	return type(v) == "string"
end

function values.list(v)
	return type(v) == "table" and getmetatable(v) == ARRAY
end

function values.map(v)
	return type(v) == "table" and getmetatable(v) ~= ARRAY
end

function values.truthy(v)
	if values.null(v) or v == false or v == "" or v == 0 then
		return false
	end
	if type(v) == "table" then
		return next(v) ~= nil
	end
	return true
end

function values.integer(text)
	if type(text) ~= "string" then
		return nil
	end
	local digits = text:match "^[%s\28-\31]*([+-]?%d+)[%s\28-\31]*$"
	return digits and math.tointeger(tonumber(digits, 10))
end

local function is_space_byte(b)
	return b == 32 or (b >= 9 and b <= 13) or (b >= 28 and b <= 31)
end

function values.is_blank(s)
	return s:find("[^%s\28-\31]") == nil
end

function values.strip(s)
	local n = #s
	if n == 0 then
		return ""
	end
	local i = 1
	while i <= n and is_space_byte(s:byte(i)) do
		i = i + 1
	end
	if i > n then
		return ""
	end
	local j = n
	while j > i and is_space_byte(s:byte(j)) do
		j = j - 1
	end
	if i == 1 and j == n then
		return s
	end
	return s:sub(i, j)
end

function values.starts(s, prefix)
	return s:find(prefix, 1, true) == 1
end

function values.replace(s, old, new)
	if old == "" then
		return s
	end
	local first, last = s:find(old, 1, true)
	if not first then
		return s
	end
	local out, at = {}, 1
	while first do
		out[#out + 1] = s:sub(at, first - 1)
		out[#out + 1] = new
		at = last + 1
		first, last = s:find(old, at, true)
	end
	out[#out + 1] = s:sub(at)
	return table.concat(out)
end

function values.partition(s, sep)
	local first = s:find(sep, 1, true)
	if not first then
		return s, "", ""
	end
	return s:sub(1, first - 1), sep, s:sub(first + #sep)
end

function values.length(s)
	return utf8.len(s) or #s
end

function values.prefix(s, n)
	if not utf8.len(s) then
		return s:sub(1, n)
	end
	local stop = utf8.offset(s, n + 1)
	return stop and s:sub(1, stop - 1) or s
end

-- url_quote matches Python's urllib.parse.quote(s, safe="").
function values.url_quote(s)
	return (s:gsub("([^A-Za-z0-9_.~-])", function(c)
		return string.format("%%%02X", c:byte(1))
	end))
end

-- url_unquote matches Python's urllib.parse.unquote_to_bytes(s).
function values.url_unquote(s)
	return (s:gsub("%%([0-9A-Fa-f][0-9A-Fa-f])", function(hex)
		return string.char(tonumber(hex, 16))
	end))
end

local B64 = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"

function values.base64_encode(data)
	local n = #data
	if n == 0 then
		return ""
	end
	local out = {}
	local i = 1
	while i <= n do
		local a = data:byte(i)
		local b = i + 1 <= n and data:byte(i + 1) or 0
		local c = i + 2 <= n and data:byte(i + 2) or 0
		local triple = (a << 16) | (b << 8) | c
		out[#out + 1] = B64:sub(((triple >> 18) & 63) + 1, ((triple >> 18) & 63) + 1)
		out[#out + 1] = B64:sub(((triple >> 12) & 63) + 1, ((triple >> 12) & 63) + 1)
		out[#out + 1] = i + 1 <= n and B64:sub(((triple >> 6) & 63) + 1, ((triple >> 6) & 63) + 1) or "="
		out[#out + 1] = i + 2 <= n and B64:sub((triple & 63) + 1, (triple & 63) + 1) or "="
		i = i + 3
	end
	return table.concat(out)
end

function values.str_of(v)
	if type(v) == "string" then
		return v
	end
	if values.null(v) then
		return "None"
	end
	if type(v) == "table" then
		return bcn.json.encode(v)
	end
	return tostring(v)
end

return values
