-- Inbound resource naming/materialization and outbound file preflight checks.
local files = require "bcn.attachments"
local errors = require "errors"
local values = require "values"

local attachments = {}

local MAX_FILENAME_BYTES = 256
local MAX_IMAGE_BYTES = 10 * 1024 * 1024
local MAX_FILE_BYTES = 30 * 1024 * 1024

local DOWNLOAD_TYPES = { image = "image", file = "file", audio = "file", media = "file" }

local DEFAULT_MEDIA_TYPE = {
	image = "image/png",
	audio = "audio/mpeg",
	media = "video/mp4",
}

local MIME_TO_EXT = {
	["image/png"] = ".png",
	["image/jpeg"] = ".jpg",
	["image/gif"] = ".gif",
	["image/webp"] = ".webp",
	["image/bmp"] = ".bmp",
	["image/tiff"] = ".tiff",
	["image/x-icon"] = ".ico",
	["audio/mpeg"] = ".mp3",
	["audio/opus"] = ".opus",
	["audio/ogg"] = ".ogg",
	["audio/wav"] = ".wav",
	["video/mp4"] = ".mp4",
	["application/pdf"] = ".pdf",
	["text/plain"] = ".txt",
}

local EXT_TO_MIME = {
	[".png"] = "image/png",
	[".jpg"] = "image/jpeg",
	[".jpeg"] = "image/jpeg",
	[".gif"] = "image/gif",
	[".webp"] = "image/webp",
	[".bmp"] = "image/bmp",
	[".tif"] = "image/tiff",
	[".tiff"] = "image/tiff",
	[".ico"] = "image/x-icon",
	[".opus"] = "audio/opus",
	[".mp3"] = "audio/mpeg",
	[".mp4"] = "video/mp4",
	[".pdf"] = "application/pdf",
	[".doc"] = "application/msword",
	[".docx"] = "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
	[".ppt"] = "application/vnd.ms-powerpoint",
	[".pptx"] = "application/vnd.openxmlformats-officedocument.presentationml.presentation",
	[".xls"] = "application/vnd.ms-excel",
	[".xlsx"] = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
	[".txt"] = "text/plain",
}

local IMAGE_SUFFIXES = {
	[".bmp"] = true, [".gif"] = true, [".ico"] = true, [".jpeg"] = true,
	[".jpg"] = true, [".png"] = true, [".tif"] = true, [".tiff"] = true, [".webp"] = true,
}

local DOCUMENT_FILE_TYPES = {
	[".doc"] = "doc", [".docx"] = "doc",
	[".pdf"] = "pdf",
	[".ppt"] = "ppt", [".pptx"] = "ppt",
	[".xls"] = "xls", [".xlsx"] = "xls",
}

local function is_suffix(s)
	return #s > 1 and #s <= 11 and s:byte(1) == 46 and s:sub(2):match("^[A-Za-z0-9]+$") ~= nil
end

local function suffix_of(name)
	local dot = name:match(".*()%.")
	if dot and dot > 1 then
		local ext = name:sub(dot)
		if is_suffix(ext) then
			return ext
		end
	end
	return ""
end

local function path_ext_lower(name)
	local dot = name:match(".*()%.")
	if dot and dot > 1 then
		return name:sub(dot):lower()
	end
	return ""
end

function attachments.resource_name(event_name, media_type, resource_type)
	if suffix_of(event_name) ~= "" then
		return event_name
	end
	local declared = values.strip(values.partition(media_type or "", ";")):lower()
	local ext = ""
	if declared ~= "" and not declared:match("/octet%-stream$") then
		ext = MIME_TO_EXT[declared] or ""
	end
	if ext == "" then
		local fallback = DEFAULT_MEDIA_TYPE[resource_type]
		if fallback ~= nil then
			ext = MIME_TO_EXT[fallback] or ""
		end
	end
	return ext ~= "" and (event_name .. ext) or event_name
end

-- inbound maps parsed Lark resources into 0.4 inbound attachment descriptors without
-- making any network call before the conversation is approved.
function attachments.inbound(provider_message_id, resources)
	local out = {}
	for i, res in ipairs(resources) do
		if res.file_key == nil then
			out[i] = {
				name = res.name,
				kind = res.resource_type,
				state = "failed",
				media_type = res.media_type,
				error = "missing_resource_key",
			}
		else
			local download_type = DOWNLOAD_TYPES[res.resource_type]
			if download_type == nil then
				out[i] = {
					name = res.name,
					kind = res.resource_type,
					state = "failed",
					media_type = res.media_type,
					error = "resource_download_unsupported",
				}
			else
				local media_type = res.media_type or DEFAULT_MEDIA_TYPE[res.resource_type]
				local name = attachments.resource_name(res.name, media_type, res.resource_type)
				out[i] = {
					name = name,
					kind = res.resource_type,
					state = "ready",
					media_type = media_type,
					ref = {
						message_id = provider_message_id,
						file_key = res.file_key,
						resource_type = download_type,
					},
				}
			end
		end
	end
	return out
end

function attachments.materialize(api, ref, opts)
	local ok, result = pcall(function()
		if not values.map(ref) or not values.str(ref.message_id) or not values.str(ref.file_key) or not values.str(ref.resource_type) then
			errors.raise("ValueError", "Lark attachment reference is invalid")
		end
		return api:download_resource(ref.message_id, ref.file_key, ref.resource_type, opts)
	end)
	if not ok then
		return nil, "lark_attachment_failed:" .. errors.class(result)
	end
	return result
end

function attachments.message_type(name)
	local ext = path_ext_lower(name)
	if IMAGE_SUFFIXES[ext] then
		return "image"
	end
	if ext == ".opus" then
		return "audio"
	end
	if ext == ".mp4" then
		return "media"
	end
	return "file"
end

function attachments.file_type(name)
	local ext = path_ext_lower(name)
	if ext == ".opus" then
		return "opus"
	end
	if ext == ".mp4" then
		return "mp4"
	end
	return DOCUMENT_FILE_TYPES[ext] or "stream"
end

function attachments.release_stamps(prepared)
	if prepared == nil then
		return
	end
	for _, item in ipairs(prepared) do
		if item.stamp ~= nil then
			local stamp = item.stamp
			item.stamp = nil
			pcall(files.release, stamp)
		end
	end
end

function attachments.prepare_outbound(list)
	local prepared = {}
	local ok, err = pcall(function()
		for _, att in ipairs(list) do
			if #att.name > MAX_FILENAME_BYTES then
				errors.raise("ValueError", "Lark attachment filename exceeds 256 bytes: " .. att.name)
			end
			if att.name:find("[\r\n]") then
				errors.raise("ValueError", "Lark attachment filename contains a line break: " .. att.name)
			end
			local mtype = attachments.message_type(att.name)
			local max_size = mtype == "image" and MAX_IMAGE_BYTES or MAX_FILE_BYTES
			local media_type = att.media_type or EXT_TO_MIME[path_ext_lower(att.name)] or "application/octet-stream"
			if media_type:find("[\r\n]") then
				errors.raise("ValueError", "Lark attachment media type contains a line break: " .. att.name)
			end
			local inspected_ok, file = pcall(files.inspect, { path = att.path, max_bytes = max_size })
			if not inspected_ok then
				errors.raise("OSError", errors.message(file))
			end
			if not file.inside then
				errors.raise("ValueError", "Lark attachment path leaves the workspace: " .. att.name)
			end
			if file.symlink then
				errors.raise("ValueError", "Lark attachment path must not contain symlinks: " .. att.name)
			end
			if not file.regular then
				errors.raise("ValueError", "Lark attachment must be a regular file: " .. att.name)
			end
			if file.too_large then
				errors.raise("ValueError", "Lark " .. mtype .. " attachment exceeds its size limit: " .. att.name)
			end
			local entry = {
				descriptor = att,
				media_type = media_type,
				message_type = mtype,
				file_type = attachments.file_type(att.name),
				size_bytes = file.size_bytes,
				stamp = file.stamp,
			}
			prepared[#prepared + 1] = entry
			if file.size_bytes == 0 then
				errors.raise("ValueError", "Lark attachment must not be empty: " .. att.name)
			end
			if att.size_bytes ~= nil and file.size_bytes ~= att.size_bytes then
				errors.raise("ValueError", "Lark attachment size changed: " .. att.name)
			end
			if att.sha256 ~= nil and file.sha256 ~= att.sha256 then
				errors.raise("ValueError", "Lark attachment digest mismatch: " .. att.name)
			end
		end
	end)
	if not ok then
		attachments.release_stamps(prepared)
		error(err, 0)
	end
	return prepared
end

return attachments
