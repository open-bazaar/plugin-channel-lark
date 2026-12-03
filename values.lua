-- JSON type checks and small string helpers.
local bcn = require "bcn"

local values = {}

values.EMPTY = {}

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

values.list = bcn.json.is_array

function values.map(v)
	return type(v) == "table" and not bcn.json.is_array(v)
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

function values.starts(s, prefix)
	local n = #prefix
	if n == 0 then
		return true
	end
	return #s >= n and s:byte(1) == prefix:byte(1) and s:sub(1, n) == prefix
end

function values.length(s)
	return utf8.len(s) or #s
end

function values.prefix(s, n)
	if #s <= n then
		return s
	end
	if not utf8.len(s) then
		return s:sub(1, n)
	end
	local stop = utf8.offset(s, n + 1)
	return stop and s:sub(1, stop - 1) or s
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
