-- Encode and decode the pbbp2 protobuf frames of the Lark long connection.
local errors = require "errors"
local values = require "values"

local frame = {}

local function fail(msg)
	errors.raise("FrameDecodeError", msg)
end

local function encode_varint(buf, v)
	if not values.int(v) then
		fail("varint field must be an integer")
	end
	while v < 0 or v >= 0x80 do
		buf[#buf + 1] = string.char((v & 0x7F) | 0x80)
		v = v >> 7
	end
	buf[#buf + 1] = string.char(v)
end

local function encode_bytes(buf, field_no, data)
	encode_varint(buf, (field_no << 3) | 2)
	encode_varint(buf, #data)
	buf[#buf + 1] = data
end

local function encode_varint_field(buf, field_no, v)
	encode_varint(buf, field_no << 3)
	encode_varint(buf, v)
end

local function decode_varint(raw, pos, limit)
	local result = 0
	local shift = 0
	for _ = 1, 10 do
		if pos > limit then
			fail("truncated varint")
		end
		local b = raw:byte(pos)
		pos = pos + 1
		result = result | ((b & 0x7F) << shift)
		if (b & 0x80) == 0 then
			return result, pos
		end
		shift = shift + 7
	end
	fail("varint overflow")
end

local function as_int32(v)
	local low = v & 0xFFFFFFFF
	if low >= 0x80000000 then
		return low - 0x100000000
	end
	return low
end

local function decode_length_delimited(raw, pos, limit)
	local len
	len, pos = decode_varint(raw, pos, limit)
	if len < 0 or pos + len - 1 > limit then
		fail("truncated length-delimited field")
	end
	return raw:sub(pos, pos + len - 1), pos + len
end

local function skip_field(raw, wire, pos, limit)
	if wire == 0 then
		local _, next_pos = decode_varint(raw, pos, limit)
		return next_pos
	elseif wire == 1 then
		if pos + 7 > limit then
			fail("truncated 64-bit field")
		end
		return pos + 8
	elseif wire == 2 then
		local _, next_pos = decode_length_delimited(raw, pos, limit)
		return next_pos
	elseif wire == 5 then
		if pos + 3 > limit then
			fail("truncated 32-bit field")
		end
		return pos + 4
	end
	fail("unsupported protobuf wire type")
end

local function decode_header(raw)
	local key, value = "", ""
	local pos, limit = 1, #raw
	while pos <= limit do
		local tag
		tag, pos = decode_varint(raw, pos, limit)
		local field_no = tag >> 3
		local wire = tag & 7
		if field_no == 1 and wire == 2 then
			key, pos = decode_length_delimited(raw, pos, limit)
		elseif field_no == 2 and wire == 2 then
			value, pos = decode_length_delimited(raw, pos, limit)
		else
			pos = skip_field(raw, wire, pos, limit)
		end
	end
	return { key = key, value = value }
end

function frame.validate(f)
	if type(f) ~= "table" then
		fail("frame has an invalid type")
	end
	if not values.int(f.SeqID) or not values.int(f.LogID) or not values.int(f.service) or not values.int(f.method) then
		fail("frame is missing required numeric fields")
	end
	if type(f.headers) ~= "table" then
		fail("frame headers have an invalid type")
	end
	for _, h in ipairs(f.headers) do
		if type(h) ~= "table" then
			fail("frame contains an invalid header")
		end
		if not values.str(h.key) or h.key == "" then
			fail("header key must be non-empty text")
		end
		if not values.str(h.value) then
			fail("header value must be text")
		end
	end
end

function frame.encode(f)
	frame.validate(f)
	local buf = {}
	encode_varint_field(buf, 1, f.SeqID)
	encode_varint_field(buf, 2, f.LogID)
	encode_varint_field(buf, 3, f.service)
	encode_varint_field(buf, 4, f.method)
	for _, h in ipairs(f.headers) do
		local hbuf = {}
		encode_bytes(hbuf, 1, h.key)
		encode_bytes(hbuf, 2, h.value)
		encode_bytes(buf, 5, table.concat(hbuf))
	end
	if f.payload_encoding ~= nil then
		encode_bytes(buf, 6, f.payload_encoding)
	end
	if f.payload_type ~= nil then
		encode_bytes(buf, 7, f.payload_type)
	end
	if f.payload ~= nil then
		encode_bytes(buf, 8, f.payload)
	end
	if f.LogIDNew ~= nil then
		encode_bytes(buf, 9, f.LogIDNew)
	end
	return table.concat(buf)
end

function frame.decode(raw)
	if not values.str(raw) then
		fail("frame payload must be bytes")
	end
	if raw == "" then
		fail("frame payload is empty")
	end
	local f = { SeqID = 0, LogID = 0, service = 0, method = 0, headers = {} }
	local pos, limit = 1, #raw
	while pos <= limit do
		local tag
		tag, pos = decode_varint(raw, pos, limit)
		local field_no = tag >> 3
		local wire = tag & 7
		if field_no == 1 and wire == 0 then
			f.SeqID, pos = decode_varint(raw, pos, limit)
		elseif field_no == 2 and wire == 0 then
			f.LogID, pos = decode_varint(raw, pos, limit)
		elseif field_no == 3 and wire == 0 then
			local v
			v, pos = decode_varint(raw, pos, limit)
			f.service = as_int32(v)
		elseif field_no == 4 and wire == 0 then
			local v
			v, pos = decode_varint(raw, pos, limit)
			f.method = as_int32(v)
		elseif field_no == 5 and wire == 2 then
			local hraw
			hraw, pos = decode_length_delimited(raw, pos, limit)
			f.headers[#f.headers + 1] = decode_header(hraw)
		elseif field_no == 6 and wire == 2 then
			f.payload_encoding, pos = decode_length_delimited(raw, pos, limit)
		elseif field_no == 7 and wire == 2 then
			f.payload_type, pos = decode_length_delimited(raw, pos, limit)
		elseif field_no == 8 and wire == 2 then
			f.payload, pos = decode_length_delimited(raw, pos, limit)
		elseif field_no == 9 and wire == 2 then
			f.LogIDNew, pos = decode_length_delimited(raw, pos, limit)
		else
			pos = skip_field(raw, wire, pos, limit)
		end
	end
	frame.validate(f)
	return f
end

function frame.header_values(headers, key)
	local out = {}
	for _, h in ipairs(headers) do
		if h.key == key then
			out[#out + 1] = h.value
		end
	end
	return out
end

return frame
