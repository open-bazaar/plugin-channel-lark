-- Fence-aware Markdown splitter measuring UTF-8 codepoints.
-- Matches 0.3 bazaar_contrib_lark.markdown.
local errors = require "errors"
local values = require "values"

local markdown = {}

-- splitlines_keepends matches Python's str.splitlines(keepends=True) on ASCII/UTF-8 line breaks.
local function splitlines_keepends(s)
	local lines, i, start, n = {}, 1, 1, #s
	while i <= n do
		local c, width = s:byte(i), 0
		if c == 10 or c == 11 or c == 12 or c == 28 or c == 29 or c == 30 then
			width = 1
		elseif c == 13 then
			width = s:byte(i + 1) == 10 and 2 or 1
		elseif c == 0xC2 and s:byte(i + 1) == 0x85 then
			width = 2
		elseif c == 0xE2 and s:byte(i + 1) == 0x80 and (s:byte(i + 2) == 0xA8 or s:byte(i + 2) == 0xA9) then
			width = 3
		end
		if width > 0 then
			lines[#lines + 1] = s:sub(start, i + width - 1)
			i = i + width
			start = i
		else
			i = i + 1
		end
	end
	if start <= n then
		lines[#lines + 1] = s:sub(start)
	end
	return lines
end

local function ends_with_line_break(s)
	local n = #s
	if n == 0 then
		return false
	end
	local last = s:byte(n)
	return last == 10 or last == 13
end

local function count_leading_byte(s, b)
	local i, n = 1, #s
	while i <= n and s:byte(i) == b do
		i = i + 1
	end
	return i - 1
end

function markdown.advance_fence(fence, segment, initial_line_boundary, terminal_line_complete)
	local lines = splitlines_keepends(segment)
	local count = #lines
	for idx, line in ipairs(lines) do
		local complete = (idx > 1 or initial_line_boundary)
			and (ends_with_line_break(line) or (idx == count and terminal_line_complete))
		if complete then
			local stripped = values.strip(line)
			if stripped ~= "" then
				if fence == nil then
					local marker_byte = stripped:byte(1)
					if marker_byte == 96 or marker_byte == 126 then -- '`' or '~'
						local marker_len = count_leading_byte(stripped, marker_byte)
						if marker_len >= 3 then
							local info = stripped:sub(marker_len + 1)
							if marker_byte ~= 96 or not info:find("`", 1, true) then
								fence = {
									marker = string.rep(string.char(marker_byte), marker_len),
									opening = stripped,
								}
							end
						end
					end
				elseif stripped:byte(1) == fence.marker:byte(1) then
					local marker_len = count_leading_byte(stripped, fence.marker:byte(1))
					if marker_len >= #fence.marker and values.strip(stripped:sub(marker_len + 1)) == "" then
						fence = nil
					end
				end
			end
		end
	end
	return fence
end

function markdown.closing_suffix(text, fence)
	if fence == nil then
		return ""
	end
	local sep = ends_with_line_break(text) and "" or "\n"
	return sep .. fence.marker
end

local function codepoint_offsets(text)
	local offsets = {}
	if utf8.len(text) then
		for pos in utf8.codes(text) do
			offsets[#offsets + 1] = pos
		end
	else
		for i = 1, #text do
			offsets[i] = i
		end
	end
	offsets[#offsets + 1] = #text + 1
	return offsets
end

local function is_space_cp(text, a, b)
	if a == b then
		local c = text:byte(a)
		return c == 32 or (c >= 9 and c <= 13) or (c >= 28 and c <= 31)
	end
	return false
end

local function preferred_boundary(text, offsets, min_cp, end_cp)
	local min_byte = offsets[min_cp]
	local end_byte = offsets[end_cp] - 1
	-- Search backwards for "\n\n" then "\n" in [min_cp, end_cp)
	for _, sep in ipairs({ "\n\n", "\n" }) do
		local last_at
		local from = min_byte
		while true do
			local first, last = text:find(sep, from, true)
			if not first or last > end_byte then
				break
			end
			last_at = last + 1
			from = first + 1
		end
		if last_at ~= nil then
			-- Binary search for codepoint index whose byte offset == last_at
			local lo, hi = min_cp, end_cp
			while lo < hi do
				local mid = (lo + hi) // 2
				if offsets[mid] < last_at then
					lo = mid + 1
				else
					hi = mid
				end
			end
			if offsets[lo] == last_at then
				return lo
			end
		end
	end
	for cp = end_cp - 1, min_cp, -1 do
		if is_space_cp(text, offsets[cp], offsets[cp + 1] - 1) then
			return cp + 1
		end
	end
	return nil
end

function markdown.split(text, limit)
	if not values.int(limit) or limit <= 0 then
		errors.raise("ValueError", "limit must be positive")
	end
	if text == "" then
		return { text }
	end
	local offsets = codepoint_offsets(text)
	local total_cp = #offsets - 1
	local chunks = {}
	local cursor = 1
	local fence = nil

	while cursor <= total_cp do
		local prefix = fence ~= nil and (fence.opening .. "\n") or ""
		local prefix_len = values.length(prefix)
		local budget = limit - prefix_len
		if budget <= 0 then
			errors.raise("ValueError", "markdown fence overhead exceeds the provider limit")
		end
		-- end_cp is exclusive (1-based index of first codepoint NOT in this chunk)
		local end_cp = math.min(total_cp + 1, cursor + budget)
		local prev_byte = cursor > 1 and text:byte(offsets[cursor] - 1) or nil
		local line_start = fence ~= nil or cursor == 1 or prev_byte == 10 or prev_byte == 13

		local next_fence, suffix
		while true do
			local seg = text:sub(offsets[cursor], offsets[end_cp] - 1)
			local term_byte = end_cp <= total_cp and text:byte(offsets[end_cp]) or nil
			next_fence = markdown.advance_fence(fence, seg, line_start,
				end_cp > total_cp or term_byte == 10 or term_byte == 13)
			suffix = markdown.closing_suffix(prefix .. seg, next_fence)
			if prefix_len + (end_cp - cursor) + values.length(suffix) <= limit then
				break
			end
			end_cp = end_cp - 1
			if end_cp <= cursor then
				errors.raise("ValueError", "markdown fence closure exceeds the provider limit")
			end
		end

		if end_cp <= total_cp then
			local min_cp = cursor + math.max(1, (end_cp - cursor) // 2)
			local pref = preferred_boundary(text, offsets, min_cp, end_cp)
			if pref ~= nil then
				local pref_seg = text:sub(offsets[cursor], offsets[pref] - 1)
				local pref_term = pref <= total_cp and text:byte(offsets[pref]) or nil
				local pref_fence = markdown.advance_fence(fence, pref_seg, line_start,
					pref > total_cp or pref_term == 10 or pref_term == 13)
				local pref_suffix = markdown.closing_suffix(prefix .. pref_seg, pref_fence)
				if prefix_len + (pref - cursor) + values.length(pref_suffix) <= limit then
					end_cp = pref
					next_fence = pref_fence
					suffix = pref_suffix
				end
			end
		end

		chunks[#chunks + 1] = prefix .. text:sub(offsets[cursor], offsets[end_cp] - 1) .. suffix
		cursor = end_cp
		fence = next_fence
	end
	return chunks
end

return markdown
