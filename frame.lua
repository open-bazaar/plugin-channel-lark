-- Encode and decode the pbbp2 protobuf frames of the Lark long connection.
local protobuf = require "bcn.protobuf"
local errors = require "errors"
local values = require "values"

local frame = {}

local PBBP2_SCHEMA <const> = [[
syntax = "proto2";
package pbbp2;

message Header {
  required string key = 1;
  required string value = 2;
}

message Frame {
  required uint64 SeqID = 1;
  required uint64 LogID = 2;
  required int32 service = 3;
  required int32 method = 4;
  repeated Header headers = 5;
  optional string payload_encoding = 6;
  optional string payload_type = 7;
  optional bytes payload = 8;
  optional string LogIDNew = 9;
}
]]

local codec = protobuf.compile({ ["pbbp2.proto"] = PBBP2_SCHEMA }, "pbbp2.proto")

local function fail(msg)
	errors.raise("FrameDecodeError", msg)
end

function frame.validate(f)
	if type(f) ~= "table" then
		fail("frame has an invalid type")
	end
	if type(f.headers) ~= "table" then
		fail("frame headers have an invalid type")
	end
	for i = 1, #f.headers do
		local h = f.headers[i]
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
	local ok, raw = pcall(codec.encode, "pbbp2.Frame", f)
	if not ok then
		fail(errors.message(raw))
	end
	return raw
end

function frame.decode(raw)
	if not values.str(raw) then
		fail("frame payload must be bytes")
	end
	if raw == "" then
		fail("frame payload is empty")
	end
	local ok, f = pcall(codec.decode, "pbbp2.Frame", raw)
	if not ok then
		fail(errors.message(f))
	end
	if f.headers == nil then
		f.headers = {}
	end
	frame.validate(f)
	return f
end

function frame.unique_header(headers, key)
	local found = nil
	for i = 1, #headers do
		local h = headers[i]
		if h.key == key then
			if found ~= nil or h.value == "" then
				fail("frame is missing a unique " .. key .. " header")
			end
			found = h.value
		end
	end
	if found == nil then
		fail("frame is missing a unique " .. key .. " header")
	end
	return found
end

return frame
