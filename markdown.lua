-- Fence-aware Markdown splitter measuring UTF-8 codepoints.
-- Matches 0.3 bazaar_contrib_lark.markdown without intermediate offset/line tables.
local bcn = require "bcn"
local errors = require "errors"
local values = require "values"

local markdown = {}

local function is_crlf(b)
	return b == 10 or b == 13
end

local function line_break_width(text, i, limit)
	local c = text:byte(i)
	if c == 10 or c == 11 or c == 12 or c == 28 or c == 29 or c == 30 then
		return 1
	end
	if c == 13 then
		return (i < limit and text:byte(i + 1) == 10) and 2 or 1
	end
	if c == 0xC2 and i < limit and text:byte(i + 1) == 0x85 then
		return 2
	end
	if c == 0xE2 and i + 2 <= limit and text:byte(i + 1) == 0x80 then
		local third = text:byte(i + 2)
		if third == 0xA8 or third == 0xA9 then
			return 3
		end
	end
	return 0
end

local function advance_fence_slice(fence, text, from_byte, to_byte, initial_line_boundary, terminal_line_complete)
	local line_start = from_byte
	local first_line = true
	while line_start <= to_byte do
		local i = line_start
		local width = 0
		while i <= to_byte do
			width = line_break_width(text, i, to_byte)
			if width > 0 then
				break
			end
			i = i + 1
		end
		local line_end = width > 0 and (i + width - 1) or to_byte
		local last_line = line_end == to_byte
		local ends_crlf = is_crlf(text:byte(line_end))
		local complete = (not first_line or initial_line_boundary)
			and (ends_crlf or (last_line and terminal_line_complete))
		if complete then
			local lead = text:byte(line_start)
			local maybe_fence = lead <= 32 or lead >= 128
				or (fence == nil and (lead == 96 or lead == 126))
				or (fence ~= nil and lead == fence.marker:byte(1))
			if maybe_fence then
				local stripped = bcn.text.trim(text:sub(line_start, line_end))
				local sn = #stripped
				if sn >= 3 then
					local first_byte = stripped:byte(1)
					if fence == nil then
						if first_byte == 96 or first_byte == 126 then -- '`' or '~'
							local marker_end = 1
							while marker_end <= sn and stripped:byte(marker_end) == first_byte do
								marker_end = marker_end + 1
							end
							local marker_len = marker_end - 1
							if marker_len >= 3 then
								local has_backtick = first_byte == 96 and stripped:find("`", marker_end, true)
								if not has_backtick then
									fence = {
										marker = stripped:sub(1, marker_len),
										opening = stripped,
									}
								end
							end
						end
					elseif first_byte == fence.marker:byte(1) then
						local marker_end = 1
						while marker_end <= sn and stripped:byte(marker_end) == first_byte do
							marker_end = marker_end + 1
						end
						if marker_end - 1 >= #fence.marker and marker_end > sn then
							fence = nil
						end
					end
				end
			end
		end
		line_start = line_end + 1
		first_line = false
	end
	return fence
end

function markdown.advance_fence(fence, segment, initial_line_boundary, terminal_line_complete)
	return advance_fence_slice(fence, segment, 1, #segment, initial_line_boundary, terminal_line_complete)
end

local function closing_suffix_for(last_byte, fence)
	if fence == nil then
		return ""
	end
	local sep = (last_byte ~= nil and is_crlf(last_byte)) and "" or "\n"
	return sep .. fence.marker
end

function markdown.closing_suffix(text, fence)
	local n = #text
	return closing_suffix_for(n > 0 and text:byte(n) or nil, fence)
end

local function preferred_boundary_byte(text, valid_utf8, min_byte, end_byte)
	local last_byte = end_byte - 1
	for i = 1, 2 do
		local sep = i == 1 and "\n\n" or "\n"
		local last_at
		local from = min_byte
		while true do
			local first, last = text:find(sep, from, true)
			if not first or last > last_byte then
				break
			end
			last_at = last + 1
			from = first + 1
		end
		if last_at ~= nil then
			return last_at
		end
	end
	if valid_utf8 then
		local pos = end_byte
		while pos > min_byte do
			local prev = utf8.offset(text, -1, pos)
			if prev == nil or prev < min_byte then
				break
			end
			if bcn.text.is_space_at(text, prev) then
				return pos
			end
			pos = prev
		end
		return nil
	end
	for pos = last_byte, min_byte, -1 do
		local b = text:byte(pos)
		if (b < 0x80 or b >= 0xC0) and bcn.text.is_space_at(text, pos) then
			local w = b < 0x80 and 1 or (b < 0xE0 and 2 or (b < 0xF0 and 3 or 4))
			if pos + w <= end_byte then
				return pos + w
			end
		end
	end
	return nil
end

local function slice_cp_len(text, valid_utf8, a, b)
	if b < a then
		return 0
	end
	return valid_utf8 and utf8.len(text, a, b) or (b - a + 1)
end

local function advance_cp(text, valid_utf8, from, count)
	if valid_utf8 then
		return utf8.offset(text, count + 1, from) or (#text + 1)
	end
	return math.min(#text + 1, from + count)
end

local function prev_cp(text, valid_utf8, pos)
	if valid_utf8 then
		return utf8.offset(text, -1, pos)
	end
	return pos - 1
end

function markdown.split(text, limit)
	if not values.int(limit) or limit <= 0 then
		errors.raise("ValueError", "limit must be positive")
	end
	local text_len = #text
	if text_len == 0 then
		return { text }
	end
	local valid_utf8 = utf8.len(text) ~= nil

	local chunks = {}
	local cursor = 1
	local fence = nil

	while cursor <= text_len do
		local prefix = fence ~= nil and (fence.opening .. "\n") or ""
		local prefix_len = values.length(prefix)
		local budget = limit - prefix_len
		if budget <= 0 then
			errors.raise("ValueError", "markdown fence overhead exceeds the provider limit")
		end
		local end_byte = advance_cp(text, valid_utf8, cursor, budget)
		local prev_byte = cursor > 1 and text:byte(cursor - 1) or nil
		local line_start = fence ~= nil or cursor == 1 or is_crlf(prev_byte)

		local next_fence, suffix
		while true do
			local term_byte = end_byte <= text_len and text:byte(end_byte) or nil
			next_fence = advance_fence_slice(fence, text, cursor, end_byte - 1, line_start,
				end_byte > text_len or is_crlf(term_byte))
			local last_byte = end_byte > cursor and text:byte(end_byte - 1) or (#prefix > 0 and prefix:byte(#prefix) or nil)
			suffix = closing_suffix_for(last_byte, next_fence)
			if prefix_len + slice_cp_len(text, valid_utf8, cursor, end_byte - 1) + values.length(suffix) <= limit then
				break
			end
			end_byte = prev_cp(text, valid_utf8, end_byte)
			if end_byte == nil or end_byte <= cursor then
				errors.raise("ValueError", "markdown fence closure exceeds the provider limit")
			end
		end

		if end_byte <= text_len then
			local seg_cp = slice_cp_len(text, valid_utf8, cursor, end_byte - 1)
			local min_byte = advance_cp(text, valid_utf8, cursor, math.max(1, seg_cp // 2))
			local pref = preferred_boundary_byte(text, valid_utf8, min_byte, end_byte)
			if pref ~= nil then
				local pref_term = pref <= text_len and text:byte(pref) or nil
				local pref_fence = advance_fence_slice(fence, text, cursor, pref - 1, line_start,
					pref > text_len or is_crlf(pref_term))
				local pref_last = pref > cursor and text:byte(pref - 1) or (#prefix > 0 and prefix:byte(#prefix) or nil)
				local pref_suffix = closing_suffix_for(pref_last, pref_fence)
				if prefix_len + slice_cp_len(text, valid_utf8, cursor, pref - 1) + values.length(pref_suffix) <= limit then
					end_byte = pref
					next_fence = pref_fence
					suffix = pref_suffix
				end
			end
		end

		if prefix == "" and suffix == "" and cursor == 1 and end_byte > text_len then
			chunks[#chunks + 1] = text
		else
			chunks[#chunks + 1] = prefix .. text:sub(cursor, end_byte - 1) .. suffix
		end
		cursor = end_byte
		fence = next_fence
	end
	return chunks
end

return markdown
