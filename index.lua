-- Official Lark / Feishu WebSocket + OpenAPI channel plugin for Bazaar Compute 0.4 (Lua 5.5).

local task = require("bazaar.task")
local timers = require("bazaar.timers")
local http = require("bazaar.http")
local wsClient = require("bazaar.ws")
local json = require("bazaar.json")
local urlMod = require("bazaar.url")
local time = require("bazaar.time")
local crypto = require("bazaar.crypto")
local log = require("bazaar.log")
local secrets = require("bazaar.secrets")
local kv = require("bazaar.kv")
local function optionalRequire(name)
  local ok, mod = pcall(require, name)
  return ok and mod or nil
end
local auditMod = optionalRequire("bazaar.audit")
local reviewMod = optionalRequire("bazaar.review")
local attachmentsMod = optionalRequire("bazaar.attachments")

local frameMod = require("./frame")
local contentMod = require("./content")
local outboundMod = require("./outbound")

local newFrameDecodeError = frameMod.newFrameDecodeError
local isFrameDecodeError = frameMod.isFrameDecodeError
local decodeFrame = frameMod.decodeFrame
local encodeFrame = frameMod.encodeFrame
local getHeaderValues = frameMod.getHeaderValues

local DOWNLOAD_TYPES = contentMod.DOWNLOAD_TYPES
local fallbackContentType = contentMod.fallbackContentType
local isArray = contentMod.isArray
local isRecord = contentMod.isRecord
local parseMentions = contentMod.parseMentions
local projectContent = contentMod.projectContent
local providerText = contentMod.providerText
local providerTimeMs = contentMod.providerTimeMs
local resourceName = contentMod.resourceName

local newLarkApiError = outboundMod.newLarkApiError
local newLarkTransportError = outboundMod.newLarkTransportError
local isLarkApiError = outboundMod.isLarkApiError
local isLarkTransportError = outboundMod.isLarkTransportError
local MAX_MARKDOWN_CODEPOINTS = outboundMod.MAX_MARKDOWN_CODEPOINTS
local classifyChannelError = outboundMod.classifyChannelError
local isFatalAuthError = outboundMod.isFatalAuthError
local isTokenInvalidError = outboundMod.isTokenInvalidError
local markdownPostContent = outboundMod.markdownPostContent
local splitMarkdown = outboundMod.splitMarkdown
local validateAttachmentMeta = outboundMod.validateAttachmentMeta

local C = {
  CONTROL_METHOD = 0,
  DATA_METHOD = 1,
  HEADER_TYPE = "type",
  HEADER_MESSAGE_ID = "message_id",
  HEADER_SUM = "sum",
  HEADER_SEQ = "seq",
  HEADER_BIZ_RT = "biz_rt",
  MESSAGE_EVENT = "event",
  MESSAGE_CARD = "card",
  MESSAGE_PING = "ping",
  MESSAGE_PONG = "pong",
  REGION_BASE_URLS = {
    feishu = "https://open.feishu.cn",
    lark = "https://open.larksuite.com",
  },
  CARD_EVENT_TYPES = {
    ["card.action.trigger"] = true,
    ["p2.card.action.trigger"] = true,
  },
  VALID_CHAT_TYPES = {
    p2p = true,
    group = true,
    topic = true,
  },
  AGENT_SENDER_TYPES = {
    app = true,
    bot = true,
    system = true,
  },
  API_TIMEOUT_MS = 30000,
  STARTUP_TIMEOUT_MS = 60000,
  TOKEN_TIMEOUT_MS = 60000,
  RECONNECT_ENDPOINT_TIMEOUT_MS = 30000,
  OUTBOUND_DEFAULT_TIMEOUT_MS = 600000,
  MEDIA_TIMEOUT_MS = 60000,
  CALL_TIMEOUT_MS = 10000,
  CARD_UPDATE_TIMEOUT_MS = 10000,
  TOKEN_REFRESH_MARGIN_MS = 600000,
  FRAGMENT_EXPIRY_MS = 5000,
  WS_HEARTBEAT_INTERVAL_MS = 30000,
  STARTUP_RETRY_MS = 250,
  DISCONNECT_CLOSE_BUDGET_MS = 5000,
  NAME_HIT_TTL_MS = 24 * 60 * 60 * 1000,
  NAME_MISS_TTL_MS = 5 * 60 * 1000,
  MAX_DEDUP_EVENTS = 2048,
  DELIVERY_CACHE_TTL_MS = 15 * 60 * 1000,
  MAX_DELIVERY_CACHE = 128,
  READ_MARKER_EMOJI = "Get",
  KV_DM_HANDLE_PREFIX = "lark:dm:",
  KV_DM_CHAT_PREFIX = "lark:dm_chat:",
  KV_TOPIC_ROOT_PREFIX = "lark:topic_root:",
  MONTH_MAP = {
    jan = 1, feb = 2, mar = 3, apr = 4, may = 5, jun = 6,
    jul = 7, aug = 8, sep = 9, oct = 10, nov = 11, dec = 12,
  },
}

-- Connection & configuration state
local apiBase = C.REGION_BASE_URLS.feishu
local regionKey = "feishu"
local appId = ""
local appSecret = ""
local cachedToken = ""
local tokenRefreshAt = 0
local tokenRefreshToken = nil
local botIdentity = nil
local emitFn = nil
local stopping = false

-- Transport state
local wsHandle = nil
local activeEndpoint = nil
local reconnectTimer = nil
local reconnectAttempts = 0
local wsGeneration = 0

-- Caches & queues
local fragments = {} -- message_id -> { total, updatedMs, count, parts = { [seq] = bytes } }
local dedup = { nodes = {}, head = nil, tail = nil, size = 0 }
local senderNameCache = {} -- open_id -> { expiresAt, name }
local groupNameCache = {} -- chat_id -> { expiresAt, name }
local groupPlaceholders = {} -- chat_id -> true (once per run, matching 0.3 _group_messages)
local dmChatIds = {} -- peer_open_id -> oc_chat_id
local topicRoots = {} -- thread_id -> root/anchor message_id

-- Outbound delivery retry state cache (0.3 _Delivery parity: media keys, topic anchor, deterministic uuids)
local deliveryCache = { byAttempt = {}, byFingerprint = {}, order = {} }

-- Ordered inbound event pipeline (bazaar.task.channel FIFO worker)
local eventChannel = nil

-- Interactive approval card tracking
local pendingByToken = {} -- callback token -> entry
local pendingByPromptId = {} -- promptId -> entry
local activeCardTasks = {} -- { [tracker] = true }

-- Async deduplicated turn-event read-marker tracking per (sessionId, turnId, target) (0.3 _reading parity)
local activeReadMarkers = {}

-- Grouped internal audit & utility helpers (keeps top-level locals well within Lua's 200 limit)
local auditHelpers = {}

-- ---------------- Timer & Utility Helpers ----------------

local function isNull(v)
  return v == nil or (json.null ~= nil and v == json.null)
end

local function trim(s)
  if isNull(s) then
    return ""
  end
  return (tostring(s):gsub("^%s+", ""):gsub("%s+$", ""))
end

local function isFiniteNumber(v)
  return type(v) == "number" and v == v and v ~= math.huge and v ~= -math.huge
end

local function isIntegerNumber(v)
  return isFiniteNumber(v) and (math.type(v) == "integer" or math.floor(v) == v)
end

local function wallNowMs()
  return time.nowMs()
end

local function monoNowMs()
  if timers.nowMs then
    return timers.nowMs()
  end
  return time.nowMs()
end

local function clampDelayMs(ms)
  local maxDelay = (isFiniteNumber(timers.maxDelayMs) and timers.maxDelayMs > 0)
      and math.floor(timers.maxDelayMs)
    or 2147483647
  local n = tonumber(ms)
  if not isFiniteNumber(n) or n <= 0 then
    return 0
  end
  local ceiled = math.ceil(n)
  if ceiled > maxDelay then
    return maxDelay
  end
  return ceiled
end

local function sleepMs(ms)
  local delay = clampDelayMs(ms)
  if delay <= 0 then
    return
  end
  task.sleep(delay)
end

local function cancelTimer(timer)
  if not timer then
    return
  end
  pcall(timer.cancel, timer)
end

local function errMessage(err)
  if type(err) == "table" and err.message ~= nil then
    return tostring(err.message)
  end
  return tostring(err or "")
end

function auditHelpers.errorClassName(err)
  if type(err) == "table" and type(err.name) == "string" and err.name ~= "" then
    return err.name
  end
  return "Error"
end

function auditHelpers.transportErrorKind(err)
  if isLarkApiError(err) then
    return "lark_" .. tostring(err.providerCode or err.httpStatus)
  end
  if isLarkTransportError(err) then
    return tostring(err.errorKind or "TransportError")
  end
  if isFrameDecodeError(err) then
    return "frame_decode"
  end
  return auditHelpers.errorClassName(err)
end

function auditHelpers.emit(eventType, payload, errObj, level)
  if not auditMod or not auditMod.emit then
    return
  end
  local opts = {
    context = { channel = "lark" },
  }
  if type(level) == "string" and level ~= "" then
    opts.level = level
  end
  if errObj ~= nil then
    opts.error = errObj
  end
  pcall(auditMod.emit, eventType, payload or {}, opts)
end

local function delayMsFromSeconds(seconds)
  if not isFiniteNumber(seconds) or seconds <= 0 then
    return 0
  end
  return math.ceil(seconds * 1000)
end

local function computeReconnectDelayMs(cfg)
  local nonceSec = (type(cfg) == "table" and isFiniteNumber(cfg.reconnectNonce))
      and math.max(0, cfg.reconnectNonce)
    or 30
  local intervalSec = (type(cfg) == "table" and isFiniteNumber(cfg.reconnectInterval))
      and math.max(0, cfg.reconnectInterval)
    or 120
  local nonceMs = 0
  if nonceSec > 0 then
    local b1, b2, b3, b4 = string.byte(crypto.randomBytes(4), 1, 4)
    local u32 = ((b1 << 24) | (b2 << 16) | (b3 << 8) | b4)
    local u = u32 / 4294967296.0
    nonceMs = delayMsFromSeconds(u * nonceSec)
  end
  return nonceMs + delayMsFromSeconds(intervalSec)
end

local function replaceLiteral(str, needle, replacement)
  if needle == "" then
    return str
  end
  local parts = nil
  local startPos = 1
  local needleLen = #needle
  while true do
    local i = string.find(str, needle, startPos, true)
    if not i then
      if not parts then
        return str
      end
      parts[#parts + 1] = string.sub(str, startPos)
      return table.concat(parts)
    end
    if not parts then
      parts = {}
    end
    parts[#parts + 1] = string.sub(str, startPos, i - 1)
    parts[#parts + 1] = replacement
    startPos = i + needleLen
  end
end

local function registerSecret(val)
  if type(val) ~= "string" or #trim(val) < 4 then
    return
  end
  pcall(function()
    if secrets.register then
      secrets.register(val)
    end
  end)
end

local function scrubSecrets(text)
  local out = tostring(text or "")
  for _, secret in ipairs({ appSecret, cachedToken }) do
    if type(secret) == "string" and #secret >= 4 and string.find(out, secret, 1, true) ~= nil then
      out = replaceLiteral(out, secret, "[REDACTED]")
    end
  end
  return out
end

local function encodeComponentStrict(raw)
  -- bazaar.url.encodeComponent uses Go QueryEscape (spaces as '+'); replace '+' with '%20'
  -- so URL path segments match RFC 3986 / JS encodeURIComponent semantics.
  return (urlMod.encodeComponent(tostring(raw)):gsub("%+", "%%20"))
end

local function randomBase64Url(numBytes)
  local bytes = crypto.randomBytes(numBytes)
  local b64 = crypto.base64Encode(bytes)
  return (b64:gsub("%+", "-"):gsub("/", "_"):gsub("=+$", ""))
end

local function generateUuid()
  local raw = crypto.randomBytes(16)
  local b = { string.byte(raw, 1, 16) }
  b[7] = (b[7] & 0x0f) | 0x40
  b[9] = (b[9] & 0x3f) | 0x80
  local patched = string.char(table.unpack(b))
  local hex = crypto.hexEncode(patched)
  return string.sub(hex, 1, 8)
    .. "-" .. string.sub(hex, 9, 12)
    .. "-" .. string.sub(hex, 13, 16)
    .. "-" .. string.sub(hex, 17, 20)
    .. "-" .. string.sub(hex, 21, 32)
end

local function deterministicUuid(attemptId, partIdx)
  if type(attemptId) ~= "string" or attemptId == "" then
    return generateUuid()
  end
  local hex = crypto.sha256("lark:send:" .. attemptId .. ":" .. tostring(partIdx))
  local variantNibble = tonumber(string.sub(hex, 17, 17), 16) or 0
  local patchedVariant = string.format("%x", (variantNibble & 0x3) | 0x8)
  return string.sub(hex, 1, 8)
    .. "-" .. string.sub(hex, 9, 12)
    .. "-5" .. string.sub(hex, 14, 16)
    .. "-" .. patchedVariant .. string.sub(hex, 18, 20)
    .. "-" .. string.sub(hex, 21, 32)
end

local function kvGet(key)
  local ok, val = pcall(function()
    return kv.get(key)
  end)
  if ok then
    return val
  end
  return nil
end

local function kvSet(key, value)
  pcall(function()
    kv.set(key, tostring(value))
  end)
end

local function kvSetAsync(key, value)
  task.fork(kvSet, key, value)
end

local function daysFromCivil(y, m, d)
  if m <= 2 then
    y = y - 1
  end
  local era = (y >= 0 and y or (y - 399)) // 400
  local yoe = y - era * 400
  local mp = m + (m > 2 and -3 or 9)
  local doy = (153 * mp + 2) // 5 + d - 1
  local doe = yoe * 365 + yoe // 4 - yoe // 100 + doy
  return era * 146097 + doe - 719468
end

local function parseHttpDateMs(str)
  -- IMF-fixdate / RFC 1123: "Wed, 21 Oct 2015 07:28:00 GMT"
  local d, mon, y, hh, mm, ss = str:match("^%a+,%s+(%d%d?)%s+(%a+)%s+(%d%d%d%d)%s+(%d%d):(%d%d):(%d%d)%s+GMT$")
  if not d then
    -- RFC 850: "Sunday, 06-Nov-94 08:49:37 GMT"
    d, mon, y, hh, mm, ss = str:match("^%a+,%s+(%d%d?)%-(%a+)%-(%d%d)%s+(%d%d):(%d%d):(%d%d)%s+GMT$")
    if y then
      local yy = tonumber(y)
      y = yy >= 70 and (1900 + yy) or (2000 + yy)
    end
  end
  if not d then
    -- ANSI C asctime: "Sun Nov  6 08:49:37 1994"
    mon, d, hh, mm, ss, y = str:match("^%a+%s+(%a+)%s+(%d%d?)%s+(%d%d):(%d%d):(%d%d)%s+(%d%d%d%d)$")
  end
  if not d then
    return nil
  end
  local mNum = C.MONTH_MAP[string.lower(mon)]
  local yNum, dNum = tonumber(y), tonumber(d)
  local hNum, minNum, sNum = tonumber(hh), tonumber(mm), tonumber(ss)
  if not (mNum and yNum and dNum and hNum and minNum and sNum) then
    return nil
  end
  local days = daysFromCivil(yNum, mNum, dNum)
  return (days * 86400 + hNum * 3600 + minNum * 60 + sNum) * 1000
end

local function getAllQueryParams(rawQuery, key)
  local out = {}
  if type(rawQuery) ~= "string" or rawQuery == "" then
    return out
  end
  for part in string.gmatch(rawQuery, "[^&]+") do
    local eq = string.find(part, "=", 1, true)
    local rawK, rawV
    if eq then
      rawK = string.sub(part, 1, eq - 1)
      rawV = string.sub(part, eq + 1)
    else
      rawK = part
      rawV = ""
    end
    local okK, decK = pcall(urlMod.decodeComponent, rawK)
    if okK and decK == key then
      local okV, decV = pcall(urlMod.decodeComponent, rawV)
      out[#out + 1] = okV and decV or rawV
    end
  end
  return out
end

-- ---------------- Region, Target & Conversation Key ----------------

local function resolveRegion(config)
  local cfg = type(config) == "table" and config or {}
  local rawRegion = string.lower(trim(cfg.region))
  if rawRegion == "" then
    rawRegion = "feishu"
  end
  local resolvedBase = C.REGION_BASE_URLS[rawRegion]
  if not resolvedBase then
    error('lark: unsupported region "' .. rawRegion .. '" (expected "feishu" or "lark")', 0)
  end
  return {
    apiBase = resolvedBase,
    regionKey = rawRegion,
  }
end

local function decodePercentSegment(s)
  if type(s) ~= "string" then
    return ""
  end
  return (s:gsub("%%(%x%x)", function(hex)
    return string.char(tonumber(hex, 16))
  end))
end

local function providerMessageAnchor(value)
  local txt = providerText(value)
  if not txt or string.sub(txt, 1, 6) == "group:" then
    return nil
  end
  return txt
end

local function parseTarget(target)
  local raw = providerText(trim(target))
  if not raw then
    error("lark: invalid or empty target", 0)
  end
  -- 0.3 canonical provider_thread_id format: lark:bot:<botOpenId>:chat:<chatOrOpenId>:thread:<threadId>
  if string.sub(raw, 1, 9) == "lark:bot:" then
    local rawBotId, rawChatOrOpen, rawThreadId = string.match(raw, "^lark:bot:([^:]+):chat:([^:]+):thread:([^:]+)$")
    if rawBotId and rawChatOrOpen and rawThreadId then
      local botId = providerText(decodePercentSegment(rawBotId))
      local cleanChat = providerText(decodePercentSegment(rawChatOrOpen))
      local cleanThread = providerText(decodePercentSegment(rawThreadId))
      if botId and cleanChat and cleanThread then
        local isOpenId = string.sub(cleanChat, 1, 3) == "ou_"
        if isOpenId then
          return {
            kind = "dm",
            receiveId = cleanChat,
            receiveIdType = "open_id",
            chatId = cleanChat,
            openId = cleanChat,
            threadId = cleanThread ~= "0" and cleanThread or "",
            botId = botId,
          }
        end
        if cleanThread ~= "0" then
          return {
            kind = "thread",
            receiveId = cleanChat,
            receiveIdType = "chat_id",
            chatId = cleanChat,
            openId = "",
            threadId = cleanThread,
            botId = botId,
          }
        end
        return {
          kind = "group",
          receiveId = cleanChat,
          receiveIdType = "chat_id",
          chatId = cleanChat,
          openId = "",
          threadId = "",
          botId = botId,
        }
      end
    end
    error('lark: invalid target "' .. raw .. '"', 0)
  end
  if string.sub(raw, 1, 3) == "dm:" then
    local rest = trim(string.sub(raw, 4))
    local idx = string.find(rest, ":thread:", 1, true)
    if idx then
      local id = providerText(trim(string.sub(rest, 1, idx - 1)))
      local threadId = providerText(trim(string.sub(rest, idx + 8)))
      if not id or not threadId then
        error('lark: invalid DM thread target "' .. raw .. '"', 0)
      end
      local isOpenId = string.sub(id, 1, 3) == "ou_"
      return {
        kind = "dm",
        receiveId = id,
        receiveIdType = isOpenId and "open_id" or "chat_id",
        chatId = id,
        openId = isOpenId and id or "",
        threadId = threadId,
      }
    end
    local id = providerText(rest)
    if not id then
      error("lark: empty DM target id", 0)
    end
    local isOpenId = string.sub(id, 1, 3) == "ou_"
    return {
      kind = "dm",
      receiveId = id,
      receiveIdType = isOpenId and "open_id" or "chat_id",
      chatId = id,
      openId = isOpenId and id or "",
      threadId = "",
    }
  end
  if string.sub(raw, 1, 6) == "group:" then
    local rest = string.sub(raw, 7)
    local idx = string.find(rest, ":thread:", 1, true)
    if idx then
      local chatId = providerText(string.sub(rest, 1, idx - 1))
      local threadId = providerText(string.sub(rest, idx + 8))
      if not chatId or not threadId then
        error('lark: invalid thread target "' .. raw .. '"', 0)
      end
      return {
        kind = "thread",
        receiveId = chatId,
        receiveIdType = "chat_id",
        chatId = chatId,
        openId = "",
        threadId = threadId,
      }
    end
    local chatId = providerText(rest)
    if not chatId then
      error("lark: empty group target id", 0)
    end
    return {
      kind = "group",
      receiveId = chatId,
      receiveIdType = "chat_id",
      chatId = chatId,
      openId = "",
      threadId = "",
    }
  end
  if string.sub(raw, 1, 3) == "ou_" then
    return {
      kind = "dm",
      receiveId = raw,
      receiveIdType = "open_id",
      chatId = raw,
      openId = raw,
      threadId = "",
    }
  end
  return {
    kind = "group",
    receiveId = raw,
    receiveIdType = "chat_id",
    chatId = raw,
    openId = "",
    threadId = "",
  }
end

local function conversationKey(target)
  local parsed = parseTarget(target)
  local bid = (botIdentity and botIdentity.id) or parsed.botId or ""
  if bid ~= "" then
    local chatOrOpen = parsed.kind == "dm" and parsed.receiveId or parsed.chatId
    local tid = (parsed.threadId ~= nil and parsed.threadId ~= "") and parsed.threadId or "0"
    return "lark:bot:" .. bid .. ":chat:" .. chatOrOpen .. ":thread:" .. tid
  end
  if parsed.kind == "dm" then
    if parsed.threadId ~= nil and parsed.threadId ~= "" then
      return "lark:" .. regionKey .. ":dm:" .. parsed.receiveId .. ":thread:" .. parsed.threadId
    end
    return "lark:" .. regionKey .. ":dm:" .. parsed.receiveId
  end
  if parsed.kind == "thread" then
    return "lark:" .. regionKey .. ":group:" .. parsed.chatId .. ":thread:" .. parsed.threadId
  end
  return "lark:" .. regionKey .. ":group:" .. parsed.chatId
end

local function groupConversationKey(chatId)
  local bid = (botIdentity and botIdentity.id) or ""
  if bid ~= "" then
    return "lark:bot:" .. bid .. ":chat:" .. chatId .. ":thread:0"
  end
  return "lark:" .. regionKey .. ":group:" .. chatId
end

-- ---------------- HTTP, Auth, Singleflight & Timeout ----------------

local function parseRetryAfterMs(headerVal)
  if not headerVal or headerVal == "" then
    return 0
  end
  local trimmed = trim(headerVal)
  local secs = tonumber(trimmed)
  if isFiniteNumber(secs) and secs > 0 then
    return math.min(math.ceil(secs * 1000), 60000)
  end
  local dateMs = parseHttpDateMs(trimmed)
  if dateMs then
    local delta = dateMs - wallNowMs()
    if delta > 0 then
      return math.min(delta, 60000)
    end
  end
  return 0
end

local function requestJson(methodName, httpMethod, path, opts)
  opts = type(opts) == "table" and opts or {}
  local params = opts.params
  local body = opts.body
  local headers = opts.headers
  local timeoutMs = opts.timeoutMs or C.API_TIMEOUT_MS

  local url = apiBase .. path
  if type(params) == "table" then
    local qParts = {}
    local pKeys = {}
    for k, v in pairs(params) do
      if v ~= nil and v ~= "" then
        pKeys[#pKeys + 1] = tostring(k)
      end
    end
    table.sort(pKeys)
    for _, k in ipairs(pKeys) do
      qParts[#qParts + 1] = encodeComponentStrict(k) .. "=" .. encodeComponentStrict(params[k])
    end
    if #qParts > 0 then
      local sep = string.find(url, "?", 1, true) and "&" or "?"
      url = url .. sep .. table.concat(qParts, "&")
    end
  end

  local reqHeaders = {}
  if type(headers) == "table" then
    for k, v in pairs(headers) do
      reqHeaders[k] = v
    end
  end
  local reqBody = nil
  if body ~= nil then
    reqHeaders["Content-Type"] = "application/json"
    reqBody = json.encode(body)
  end

  local req = {
    url = url,
    method = httpMethod,
    headers = reqHeaders,
    timeoutMs = clampDelayMs(timeoutMs),
  }
  if reqBody ~= nil then
    req.body = reqBody
  end

  local ok, res = pcall(http.request, req)
  if not ok then
    local errStr = scrubSecrets(errMessage(res))
    local lower = string.lower(errStr)
    if string.find(lower, "deadline exceeded", 1, true) or string.find(lower, "timeout", 1, true) then
      error(newLarkTransportError(methodName, "TimeoutError"), 0)
    end
    error(newLarkTransportError(methodName, "NetworkError", errStr), 0)
  end

  local retryAfterMs = parseRetryAfterMs(type(res.headers) == "table" and res.headers["retry-after"] or nil)
  local rawText = type(res.body) == "string" and res.body or ""

  local parsed = nil
  if rawText ~= "" then
    local decOk, dec = pcall(json.decode, rawText)
    if not decOk then
      error(
        newLarkApiError(methodName, {
          httpStatus = res.status,
          providerCode = nil,
          message = scrubSecrets("provider returned invalid JSON: " .. string.sub(rawText, 1, 120)),
          retryAfterMs = retryAfterMs,
        }),
        0
      )
    end
    parsed = dec
  else
    error(
      newLarkApiError(methodName, {
        httpStatus = res.status,
        providerCode = nil,
        message = "provider returned empty response",
        retryAfterMs = retryAfterMs,
      }),
      0
    )
  end

  if not isRecord(parsed) then
    error(
      newLarkApiError(methodName, {
        httpStatus = res.status,
        providerCode = nil,
        message = "provider response is not an object",
        retryAfterMs = retryAfterMs,
      }),
      0
    )
  end

  local providerCode = isIntegerNumber(parsed.code) and (math.tointeger(parsed.code) or math.floor(parsed.code)) or nil
  local providerMsg = scrubSecrets(
    (type(parsed.msg) == "string" and parsed.msg ~= "") and parsed.msg or "provider rejected request"
  )

  if not res.ok then
    error(
      newLarkApiError(methodName, {
        httpStatus = res.status,
        providerCode = providerCode,
        message = providerMsg,
        retryAfterMs = retryAfterMs,
      }),
      0
    )
  end
  if providerCode ~= 0 then
    error(
      newLarkApiError(methodName, {
        httpStatus = res.status,
        providerCode = providerCode,
        message = providerMsg,
        retryAfterMs = retryAfterMs,
      }),
      0
    )
  end
  return parsed
end

local function invalidateTenantToken(badToken)
  if not badToken or badToken == "" or cachedToken == badToken then
    cachedToken = ""
    tokenRefreshAt = 0
  end
end

local function refreshTenantToken()
  local issuedMs = monoNowMs()
  local body = requestJson(
    "tenant_access_token",
    "POST",
    "/open-apis/auth/v3/tenant_access_token/internal",
    {
      body = { app_id = appId, app_secret = appSecret },
      timeoutMs = C.TOKEN_TIMEOUT_MS,
    }
  )
  local token = type(body.tenant_access_token) == "string" and trim(body.tenant_access_token) or ""
  local expire = body.expire
  if token == "" then
    error(
      newLarkApiError("tenant_access_token", {
        httpStatus = 200,
        providerCode = 0,
        message = "provider response is missing tenant_access_token",
      }),
      0
    )
  end
  if not isIntegerNumber(expire) or expire <= 0 then
    error(
      newLarkApiError("tenant_access_token", {
        httpStatus = 200,
        providerCode = 0,
        message = "provider response contains an invalid expiry",
      }),
      0
    )
  end
  local marginMs = math.min(C.TOKEN_REFRESH_MARGIN_MS, math.max(1000, expire * 500))
  cachedToken = token
  registerSecret(token)
  tokenRefreshAt = issuedMs + expire * 1000 - marginMs
  return token
end

local function getTenantToken(forceRefresh)
  if not forceRefresh and cachedToken ~= "" and monoNowMs() < tokenRefreshAt then
    return cachedToken
  end
  local tok = tokenRefreshToken
  if tok ~= nil then
    local ok, res = task.multi_wait(tok)
    if not ok then
      error(res, 0)
    end
    return res
  end
  tok = {}
  tokenRefreshToken = tok
  local ok, res = pcall(refreshTenantToken)
  if tokenRefreshToken == tok then
    tokenRefreshToken = nil
  end
  task.multi_wakeup(tok, ok, res)
  if not ok then
    error(res, 0)
  end
  return res
end

local function larkRequest(methodName, httpMethod, path, opts)
  opts = type(opts) == "table" and opts or {}
  local params = opts.params
  local body = opts.body
  local timeoutMs = opts.timeoutMs or C.API_TIMEOUT_MS

  -- 0.3 parity (F32 / api.py:391-418): no internal rate-limit/transport retry loops here;
  -- core ChannelRetryPolicy owns outbound retries. Only refresh an expired tenant token once.
  local tokenRetried = false
  local forceRefresh = false

  while true do
    local token = getTenantToken(forceRefresh)
    forceRefresh = false
    local ok, res = pcall(requestJson, methodName, httpMethod, path, {
      params = params,
      body = body,
      headers = { Authorization = "Bearer " .. token },
      timeoutMs = timeoutMs,
    })
    if ok then
      return res
    end
    local err = res
    if isTokenInvalidError(err) and not tokenRetried then
      invalidateTenantToken(token)
      tokenRetried = true
      forceRefresh = true
    else
      error(err, 0)
    end
  end
end

local function parseClientConfig(payload, fallback)
  local base = fallback or {
    pingInterval = 120,
    reconnectCount = -1,
    reconnectInterval = 120,
    reconnectNonce = 30,
  }
  if not isRecord(payload) then
    return {
      pingInterval = base.pingInterval,
      reconnectCount = base.reconnectCount,
      reconnectInterval = base.reconnectInterval,
      reconnectNonce = base.reconnectNonce,
    }
  end
  local function numOr(val, def, minVal)
    if isFiniteNumber(val) and (minVal == nil or val >= minVal) then
      return val
    end
    return def
  end
  return {
    pingInterval = numOr(payload.PingInterval, base.pingInterval, 0),
    reconnectCount = numOr(payload.ReconnectCount, base.reconnectCount, -1),
    reconnectInterval = numOr(payload.ReconnectInterval, base.reconnectInterval, 0),
    reconnectNonce = numOr(payload.ReconnectNonce, base.reconnectNonce, 0),
  }
end

local function fetchWsEndpoint(timeoutMs)
  local body = requestJson("ws_endpoint", "POST", "/callback/ws/endpoint", {
    body = { AppID = appId, AppSecret = appSecret },
    timeoutMs = timeoutMs or C.API_TIMEOUT_MS,
  })
  local data = body.data
  if not isRecord(data) then
    error(
      newLarkApiError("ws_endpoint", {
        httpStatus = 200,
        providerCode = 0,
        message = "provider response is missing endpoint data",
      }),
      0
    )
  end
  local rawUrl = data.URL
  if type(rawUrl) ~= "string" or rawUrl == "" then
    error(
      newLarkApiError("ws_endpoint", {
        httpStatus = 200,
        providerCode = 0,
        message = "provider response is missing endpoint URL",
      }),
      0
    )
  end
  local ok, parsedUrl = pcall(urlMod.parse, rawUrl)
  if not ok or type(parsedUrl) ~= "table" then
    error(
      newLarkApiError("ws_endpoint", {
        httpStatus = 200,
        providerCode = 0,
        message = "provider endpoint URL is invalid",
      }),
      0
    )
  end
  if string.lower(parsedUrl.scheme or "") ~= "wss" or (parsedUrl.hostname or "") == "" then
    error(
      newLarkApiError("ws_endpoint", {
        httpStatus = 200,
        providerCode = 0,
        message = "provider endpoint URL must use wss://",
      }),
      0
    )
  end
  local serviceIdValues = getAllQueryParams(parsedUrl.query, "service_id")
  local deviceIdValues = getAllQueryParams(parsedUrl.query, "device_id")
  if #serviceIdValues ~= 1 or serviceIdValues[1]:match("^-?%d+$") == nil then
    error(
      newLarkApiError("ws_endpoint", {
        httpStatus = 200,
        providerCode = 0,
        message = "provider endpoint is missing valid service_id",
      }),
      0
    )
  end
  if #deviceIdValues ~= 1 or deviceIdValues[1] == "" then
    error(
      newLarkApiError("ws_endpoint", {
        httpStatus = 200,
        providerCode = 0,
        message = "provider endpoint is missing device_id",
      }),
      0
    )
  end
  local serviceId = math.tointeger(serviceIdValues[1])
  if serviceId == nil then
    error(
      newLarkApiError("ws_endpoint", {
        httpStatus = 200,
        providerCode = 0,
        message = "provider endpoint is missing valid service_id",
      }),
      0
    )
  end
  return {
    url = rawUrl,
    serviceId = serviceId,
    deviceId = deviceIdValues[1],
    clientConfig = parseClientConfig(data.ClientConfig),
  }
end

local function parseBotInfo(payload)
  if not isRecord(payload) then
    error("lark: bot info response must be an object", 0)
  end
  local bot = isRecord(payload.bot) and payload.bot or nil
  if not bot and isRecord(payload.data) and isRecord(payload.data.bot) then
    bot = payload.data.bot
  end
  if not bot and not isNull(payload.open_id) then
    bot = payload
  end
  if not bot then
    error("lark: bot info response is missing bot data", 0)
  end
  local openId = providerText(bot.open_id)
  if not openId then
    error("lark: bot info is missing valid open_id", 0)
  end
  local rawName = not isNull(bot.app_name) and bot.app_name or bot.name
  -- 0.3 parity (F129 / identity.py:108-113): leave name nil when app_name/name is absent (no appId fallback).
  local appName = nil
  if not isNull(rawName) then
    local validName = providerText(rawName)
    if not validName then
      error("lark: bot info contains an invalid display name", 0)
    end
    appName = validName
  end
  return { id = openId, name = appName }
end

-- ---------------- Directory Lookups & Caches ----------------

local function nameExpiryMs(name)
  return monoNowMs() + (name and C.NAME_HIT_TTL_MS or C.NAME_MISS_TTL_MS)
end

function auditHelpers.directoryFailed(methodName, err)
  local safeErr = scrubSecrets(errMessage(err))
  auditHelpers.emit("channel.directory.failed", {
    method = methodName,
  }, {
    kind = auditHelpers.errorClassName(err),
    message = safeErr,
  })
end

local function lookupSenderName(openId)
  local cached = senderNameCache[openId]
  if cached and cached.expiresAt > monoNowMs() then
    return cached.name
  end
  local name = nil
  local aliases = {}
  local ok, res = pcall(
    larkRequest,
    "contact_user",
    "GET",
    "/open-apis/contact/v3/users/" .. encodeComponentStrict(openId),
    { params = { user_id_type = "open_id" }, timeoutMs = C.CALL_TIMEOUT_MS }
  )
  if ok and isRecord(res) then
    local user = (isRecord(res.data) and isRecord(res.data.user)) and res.data.user
      or (isRecord(res.user) and res.user)
      or nil
    if user then
      for _, field in ipairs({ "name", "en_name", "nickname" }) do
        local candidate = providerText(user[field])
        if candidate then
          if not name then
            name = candidate
          end
          aliases[#aliases + 1] = candidate
        end
      end
    end
  elseif not ok then
    auditHelpers.directoryFailed("contact_user", res)
    log.warn("lark contact user lookup failed", {
      openId = openId,
      error = scrubSecrets(errMessage(res)),
    })
  end
  senderNameCache[openId] = { expiresAt = nameExpiryMs(name), name = name }
  for _, alias in ipairs(aliases) do
    kvSetAsync(C.KV_DM_HANDLE_PREFIX .. string.lower(alias), openId)
  end
  return name
end

local function lookupGroupName(chatId)
  local cached = groupNameCache[chatId]
  if cached and cached.expiresAt > monoNowMs() then
    return cached.name
  end
  local name = nil
  local ok, res = pcall(
    larkRequest,
    "chat_get",
    "GET",
    "/open-apis/im/v1/chats/" .. encodeComponentStrict(chatId),
    { timeoutMs = C.CALL_TIMEOUT_MS }
  )
  if ok and isRecord(res) then
    local data = isRecord(res.data) and res.data or res
    name = providerText(data.name)
  elseif not ok then
    auditHelpers.directoryFailed("chat_get", res)
    log.warn("lark chat title lookup failed", {
      chatId = chatId,
      error = scrubSecrets(errMessage(res)),
    })
  end
  groupNameCache[chatId] = { expiresAt = nameExpiryMs(name), name = name }
  return name
end

local function rememberDmChat(openId, chatId)
  if not openId or openId == "" or not chatId or chatId == "" then
    return
  end
  dmChatIds[openId] = chatId
  kvSet(C.KV_DM_CHAT_PREFIX .. openId, chatId)
end

local function getDmChatId(openId)
  if not openId or openId == "" then
    return ""
  end
  local inMem = dmChatIds[openId]
  if inMem then
    return inMem
  end
  local fromKv = kvGet(C.KV_DM_CHAT_PREFIX .. openId)
  local valid = providerText(fromKv)
  if valid then
    dmChatIds[openId] = valid
    return valid
  end
  return ""
end

local function rememberTopicRoot(threadId, rootMessageId)
  if not threadId or threadId == "" or not rootMessageId or rootMessageId == "" then
    return
  end
  topicRoots[threadId] = rootMessageId
  kvSet(C.KV_TOPIC_ROOT_PREFIX .. threadId, rootMessageId)
end

local function getTopicRoot(threadId)
  if not threadId or threadId == "" then
    return nil
  end
  local inMem = topicRoots[threadId]
  if inMem then
    return inMem
  end
  local fromKv = kvGet(C.KV_TOPIC_ROOT_PREFIX .. threadId)
  local valid = providerText(fromKv)
  if valid then
    topicRoots[threadId] = valid
    return valid
  end
  return nil
end

-- ---------------- Inbound Attachments & Message Mapping ----------------

function dedup.reset()
  dedup.nodes = {}
  dedup.head = nil
  dedup.tail = nil
  dedup.size = 0
end

function dedup.hasSeen(eventId)
  if not eventId or eventId == "" then
    return false
  end
  local existing = dedup.nodes[eventId]
  if not existing then
    return false
  end
  -- Move to tail (most recently seen)
  if existing ~= dedup.tail then
    if existing.prev then
      existing.prev.next = existing.next
    else
      dedup.head = existing.next
    end
    if existing.next then
      existing.next.prev = existing.prev
    end
    existing.prev = dedup.tail
    existing.next = nil
    if dedup.tail then
      dedup.tail.next = existing
    else
      dedup.head = existing
    end
    dedup.tail = existing
  end
  return true
end

function dedup.record(eventId)
  if not eventId or eventId == "" then
    return
  end
  if dedup.hasSeen(eventId) then
    return
  end
  local node = { key = eventId, prev = dedup.tail, next = nil }
  dedup.nodes[eventId] = node
  if dedup.tail then
    dedup.tail.next = node
  else
    dedup.head = node
  end
  dedup.tail = node
  dedup.size = dedup.size + 1

  while dedup.size > C.MAX_DEDUP_EVENTS and dedup.head do
    local oldest = dedup.head
    dedup.head = oldest.next
    if dedup.head then
      dedup.head.prev = nil
    else
      dedup.tail = nil
    end
    oldest.next = nil
    oldest.prev = nil
    dedup.nodes[oldest.key] = nil
    dedup.size = dedup.size - 1
  end
end

-- 0.3 parity (F17/F127 / attachments.py:19-68): emit attachment descriptors lazily
-- during inbound mapping without downloading body bytes before conversation approval.
local function buildLazyAttachmentDescriptor(messageId, ordinal, resource)
  if not resource.fileKey then
    return {
      attachmentId = "",
      ordinal = ordinal,
      kind = resource.resourceType,
      filename = resource.name,
      contentType = resource.mediaType or "",
      status = "failed",
      errorReason = "missing_resource_key",
    }
  end
  local downloadType = DOWNLOAD_TYPES[resource.resourceType]
  if not downloadType then
    return {
      attachmentId = "",
      ordinal = ordinal,
      kind = resource.resourceType,
      filename = resource.name,
      contentType = resource.mediaType or "",
      status = "failed",
      errorReason = "resource_download_unsupported",
    }
  end
  local fallbackCt = fallbackContentType(resource)
  local initialName = resourceName({
    eventName = resource.name,
    responseName = nil,
    mediaType = fallbackCt ~= "" and fallbackCt or nil,
    resourceType = resource.resourceType,
  })
  return {
    attachmentId = "",
    ordinal = ordinal,
    kind = resource.resourceType,
    filename = initialName,
    contentType = fallbackCt,
    remoteRef = {
      providerMessageId = messageId,
      fileKey = resource.fileKey,
      downloadType = downloadType,
      resourceType = resource.resourceType,
      eventName = resource.name,
      explicitName = resource.explicitName or "",
      mediaType = resource.mediaType or "",
    },
  }
end

-- 0.3 parity (F17/F125 / attachments.py:71-78): host invokes downloadAttachment ONLY after
-- conversation approval & message persistence; stream with maxBytes = 0 (unlimited).
local function downloadAttachment(req)
  local r = type(req) == "table" and req or {}
  local att = type(r.attachment) == "table" and r.attachment or {}
  local rawRef = att.remoteRef
  local ref = nil
  if isRecord(rawRef) then
    ref = rawRef
  elseif type(rawRef) == "string" and rawRef ~= "" then
    local decOk, dec = pcall(json.decode, rawRef)
    if decOk and isRecord(dec) then
      ref = dec
    end
  end

  local resourceType = (ref and providerText(ref.resourceType))
    or providerText(att.kind)
    or "file"
  local eventName = (ref and providerText(ref.eventName))
    or providerText(att.filename)
    or resourceType
  local explicitName = (ref and type(ref.explicitName) == "string") and ref.explicitName or ""
  local rawMediaType = (ref and providerText(ref.mediaType))
    or providerText(att.contentType)
    or nil
  local fallbackCt = fallbackContentType({
    mediaType = rawMediaType,
    resourceType = resourceType,
  })

  if not attachmentsMod then
    return {
      attachmentId = "",
      filename = eventName,
      contentType = fallbackCt,
      errorReason = "attachments_permission_unavailable",
    }
  end
  if not ref then
    return {
      attachmentId = "",
      filename = eventName,
      contentType = fallbackCt,
      errorReason = "missing_remote_ref",
    }
  end

  local messageId = providerText(ref.providerMessageId) or providerText(ref.messageId)
  local fileKey = providerText(ref.fileKey)
  local downloadType = providerText(ref.downloadType) or DOWNLOAD_TYPES[resourceType]

  if not fileKey then
    return {
      attachmentId = "",
      filename = eventName,
      contentType = fallbackCt,
      errorReason = "missing_resource_key",
    }
  end
  if not downloadType then
    return {
      attachmentId = "",
      filename = eventName,
      contentType = fallbackCt,
      errorReason = "resource_download_unsupported",
    }
  end
  if not messageId then
    return {
      attachmentId = "",
      filename = eventName,
      contentType = fallbackCt,
      errorReason = "missing_message_id",
    }
  end

  local url = apiBase
    .. "/open-apis/im/v1/messages/"
    .. encodeComponentStrict(messageId)
    .. "/resources/"
    .. encodeComponentStrict(fileKey)
    .. "?type="
    .. encodeComponentStrict(downloadType)

  local tokenRetried = false
  local forceRefresh = false

  while true do
    local tokOk, token = pcall(getTenantToken, forceRefresh)
    forceRefresh = false
    if not tokOk then
      local reason = string.sub(scrubSecrets(errMessage(token)), 1, 256)
      log.warn("lark attachment token failed", { messageId = messageId, error = reason })
      return {
        attachmentId = "",
        filename = eventName,
        contentType = fallbackCt,
        errorReason = reason,
      }
    end

    local dlReq = {
      url = url,
      headers = { Authorization = "Bearer " .. token },
      filename = explicitName,
      maxBytes = 0,
      timeoutMs = C.MEDIA_TIMEOUT_MS,
    }
    if fallbackCt ~= "" then
      dlReq.contentType = fallbackCt
    end

    local dlOk, meta = pcall(attachmentsMod.download, dlReq)
    if dlOk then
      local responseName = (meta.filename and meta.filename ~= "" and meta.filename ~= meta.attachmentId)
          and meta.filename
        or nil
      local resolvedCt = (meta.contentType and meta.contentType ~= "") and meta.contentType or fallbackCt
      local finalName = resourceName({
        eventName = eventName,
        responseName = responseName,
        mediaType = resolvedCt ~= "" and resolvedCt or nil,
        resourceType = resourceType,
      })
      return {
        attachmentId = meta.attachmentId,
        filename = finalName,
        contentType = resolvedCt,
        sizeBytes = meta.size,
        sha256 = meta.sha256,
      }
    end

    local errMsg = scrubSecrets(errMessage(meta))
    if not tokenRetried and errMsg:find("%f[%w]HTTP 401%f[%W]") ~= nil then
      invalidateTenantToken(token)
      tokenRetried = true
      forceRefresh = true
    else
      log.warn("lark attachment download failed", {
        messageId = messageId,
        resourceType = resourceType,
        error = errMsg,
      })
      return {
        attachmentId = "",
        filename = eventName,
        contentType = fallbackCt,
        errorReason = string.sub(errMsg, 1, 256),
      }
    end
  end
end

local function readSenderOpenId(sender)
  if not isRecord(sender) then
    return nil
  end
  return isRecord(sender.sender_id) and providerText(sender.sender_id.open_id) or nil
end

local function optionalReference(value)
  if isNull(value) or value == "" then
    return nil, true
  end
  local text = providerText(value)
  return text, text ~= nil
end

local function resolveSenderInfo(sender)
  local openId = readSenderOpenId(sender)
  if not openId or not isRecord(sender) then
    return {
      senderId = "",
      senderHandle = "unknown",
      senderName = "unknown",
      senderType = "unknown",
    }
  end
  local rawType = providerText(sender.sender_type)
  if rawType and C.AGENT_SENDER_TYPES[rawType] then
    local isSelf = botIdentity and openId == botIdentity.id
    local label = (isSelf and botIdentity.name and botIdentity.name ~= "") and botIdentity.name or openId
    return {
      senderId = openId,
      senderHandle = label,
      senderName = label,
      senderType = "agent",
    }
  end
  if rawType ~= "user" then
    return {
      senderId = openId,
      senderHandle = openId,
      senderName = openId,
      senderType = "unknown",
    }
  end
  local displayName = lookupSenderName(openId)
  return {
    senderId = openId,
    senderHandle = openId,
    senderName = displayName or "",
    senderType = "human",
  }
end

local function adaptParentMessage(raw)
  local parent = {}
  for k, v in pairs(raw) do
    parent[k] = v
  end
  if not providerText(parent.message_type) then
    local msgType = providerText(parent.msg_type)
    if msgType then
      parent.message_type = msgType
    end
  end
  if isNull(parent.content) and isRecord(parent.body) and not isNull(parent.body.content) then
    parent.content = parent.body.content
  end
  local sender = parent.sender
  if isRecord(sender) and not isRecord(sender.sender_id) then
    local sid = providerText(sender.id)
    local idType = providerText(sender.id_type) or "open_id"
    if sid and idType == "open_id" then
      local copiedSender = {}
      for k, v in pairs(sender) do
        copiedSender[k] = v
      end
      copiedSender.sender_id = { open_id = sid }
      parent.sender = copiedSender
    end
  end
  return parent
end

local function buildInboundEvent(msg, opts)
  local messageId = providerText(msg.message_id)
  local messageType = providerText(msg.message_type)
  if not messageId or not messageType then
    error("lark: message is missing provider identity", 0)
  end
  local mentions = parseMentions(msg.mentions)
  local projected = projectContent(messageType, msg.content, {
    mentions = mentions,
    botOpenId = (botIdentity and botIdentity.id) or "",
  })

  local attachments = {}
  for idx, res in ipairs(projected.resources) do
    attachments[#attachments + 1] = buildLazyAttachmentDescriptor(messageId, idx - 1, res)
  end

  local senderInfo = resolveSenderInfo(opts.sender)
  local resolvedDisplayName = (opts.displayName and opts.displayName ~= "")
      and opts.displayName
    or (
      opts.kind == "dm"
        and ((senderInfo.senderName ~= "" and senderInfo.senderName) or senderInfo.senderId)
      or opts.target
    )

  local mentionsAgent = false
  if opts.forceMentionsAgent ~= nil then
    mentionsAgent = opts.forceMentionsAgent and true or false
  elseif opts.kind == "dm" then
    -- 0.3 I15 parity: wire projected.mentionedBot and replyToBot in DMs so bare @BotName DMs are not dropped.
    mentionsAgent = (projected.mentionedBot == true) or (opts.replyToBot == true)
  else
    -- 0.3 parity (contrib-lark/channel.py:610): every non-quoted Lark group/thread
    -- event delivered to the bot sets mentions_agent = true so approved groups
    -- follow and wake reliably even when a message omits an explicit @mention.
    mentionsAgent = true
  end

  local meta = {}
  if type(opts.meta) == "table" then
    for k, v in pairs(opts.meta) do
      meta[k] = v
    end
  end
  if meta.sender_kind == nil then
    meta.sender_kind = senderInfo.senderType
  end
  if projected.contentError then
    meta.content_parse_failed = true
  end

  local receivedAtMs = opts.receivedAtMs or wallNowMs()
  local occurredAtMs = providerTimeMs(msg.create_time)
  local ev = {
    type = "message",
    target = opts.target,
    conversationKey = opts.convKey,
    kind = opts.kind,
    displayName = resolvedDisplayName,
    providerMsgId = messageId,
    senderId = senderInfo.senderId,
    senderHandle = senderInfo.senderHandle,
    senderName = senderInfo.senderName,
    senderType = senderInfo.senderType,
    body = projected.body,
    replyToId = opts.replyToId or "",
    mentionsAgent = mentionsAgent,
    silent = opts.silent and true or false,
    timestampMs = occurredAtMs ~= nil and occurredAtMs or receivedAtMs,
    receivedAtMs = receivedAtMs,
    attachments = json.array(attachments),
    meta = meta,
  }
  if opts.parentConvKey and opts.parentConvKey ~= "" then
    ev.parentConversationKey = opts.parentConvKey
    if opts.parentTarget and opts.parentTarget ~= "" then
      ev.parentTarget = opts.parentTarget
    end
    if opts.parentDisplayName and opts.parentDisplayName ~= "" then
      ev.parentDisplayName = opts.parentDisplayName
    end
  end
  return ev
end

function auditHelpers.messageFiltered(reason, msg)
  local payload = { reason = reason }
  if isRecord(msg) then
    local providerMsgId = providerText(msg.message_id)
    if providerMsgId then
      payload.provider_message_id = providerMsgId
    end
  end
  auditHelpers.emit("channel.message.filtered", payload, nil)
end

function auditHelpers.referenceUnresolved(parentId, reason)
  auditHelpers.emit("channel.message.reference_unresolved", {
    provider_message_id = parentId,
    reason = reason,
  }, nil)
end

local function lookupMainGroupReview(mainConvKey, chatId)
  if not reviewMod or not reviewMod.status then
    return nil, false
  end
  local keys = {}
  if mainConvKey and mainConvKey ~= "" then
    keys[#keys + 1] = mainConvKey
  end
  if chatId and chatId ~= "" then
    local legacyKey = "group:" .. chatId
    if legacyKey ~= mainConvKey then
      keys[#keys + 1] = legacyKey
    end
  end
  for _, k in ipairs(keys) do
    local ok, status = pcall(reviewMod.status, k)
    if not ok then
      log.warn("lark review status lookup failed", {
        conversationKey = k,
        error = scrubSecrets(errMessage(status)),
      })
      return nil, false
    end
    if type(status) == "string" and status ~= "" then
      return string.lower(status), true
    end
  end
  return nil, true
end

local function emitGroupPlaceholder(chatId, mainConvKey, displayName, sender)
  if groupPlaceholders[chatId] or not emitFn or stopping then
    return
  end
  groupPlaceholders[chatId] = true
  local senderInfo = resolveSenderInfo(sender)
  local nowMs = wallNowMs()
  emitFn({
    type = "message",
    target = "group:" .. chatId,
    conversationKey = mainConvKey,
    kind = "group",
    displayName = displayName,
    providerMsgId = "group:" .. chatId,
    senderId = senderInfo.senderId,
    senderHandle = senderInfo.senderHandle,
    senderName = senderInfo.senderName,
    senderType = senderInfo.senderType,
    body = displayName,
    replyToId = "",
    mentionsAgent = true,
    silent = false,
    timestampMs = nowMs,
    receivedAtMs = nowMs,
    attachments = json.array({}),
    meta = {
      lark_event_type = "group",
      sender_kind = senderInfo.senderType,
    },
  })
end

local function fetchQuotedParent(parentId, ctx)
  local ok, res = pcall(
    larkRequest,
    "message_get",
    "GET",
    "/open-apis/im/v1/messages/" .. encodeComponentStrict(parentId),
    { params = { user_id_type = "open_id" }, timeoutMs = C.CALL_TIMEOUT_MS }
  )
  if not ok then
    auditHelpers.referenceUnresolved(parentId, "request_failed:" .. auditHelpers.errorClassName(res))
    log.warn("lark quoted parent fetch failed", {
      parentId = parentId,
      error = scrubSecrets(errMessage(res)),
    })
    return nil
  end
  local items = isRecord(res.data) and res.data.items or nil
  if not isArray(items) or #items == 0 or not isRecord(items[1]) then
    auditHelpers.referenceUnresolved(parentId, "malformed_response")
    log.warn("lark quoted parent malformed response", { parentId = parentId })
    return nil
  end
  local parent = adaptParentMessage(items[1])
  if not providerText(parent.message_id) then
    auditHelpers.referenceUnresolved(parentId, "malformed_response")
    log.warn("lark quoted parent missing message_id", { parentId = parentId })
    return nil
  end
  if not isNull(parent.chat_id) and providerText(parent.chat_id) ~= ctx.chatId then
    auditHelpers.referenceUnresolved(parentId, "parent_chat_mismatch")
    log.warn("lark quoted parent chat_id mismatch", { parentId = parentId, chatId = ctx.chatId })
    return nil
  end
  local quotedMeta = {
    quoted_backfill = true,
    lark_chat_type = ctx.chatType,
    threaded = ctx.threaded and true or false,
  }
  if ctx.topicApproved then
    quotedMeta.review = "approved"
  end
  -- 0.3 parity (F127 / channel.py:713-730): preserve lazy attachment descriptors on quoted parents.
  local buildOk, ev = pcall(buildInboundEvent, parent, {
    target = ctx.target,
    convKey = ctx.convKey,
    parentConvKey = ctx.parentConvKey,
    parentTarget = ctx.parentTarget,
    parentDisplayName = ctx.parentDisplayName,
    kind = ctx.kind,
    displayName = ctx.displayName,
    sender = parent.sender,
    replyToId = "",
    forceMentionsAgent = false,
    silent = true,
    receivedAtMs = ctx.receivedAtMs,
    meta = quotedMeta,
  })
  if not buildOk then
    auditHelpers.referenceUnresolved(parentId, "request_failed:" .. auditHelpers.errorClassName(ev))
    log.warn("lark quoted parent fetch failed", {
      parentId = parentId,
      error = scrubSecrets(errMessage(ev)),
    })
    return nil
  end
  return ev
end

local function processInboundEvent(payloadObj)
  if not emitFn or not botIdentity then
    return
  end
  if not isRecord(payloadObj) or payloadObj.schema ~= "2.0" then
    auditHelpers.messageFiltered("invalid_envelope", nil)
    return
  end
  local header = payloadObj.header
  local event = payloadObj.event
  if not isRecord(header) or not isRecord(event) then
    auditHelpers.messageFiltered("invalid_envelope", nil)
    return
  end
  if header.event_type ~= "im.message.receive_v1" then
    auditHelpers.messageFiltered("unsupported_event_type", nil)
    return
  end

  local eventId = providerText(header.event_id)
  if eventId and dedup.hasSeen(eventId) then
    return
  end

  local msg = event.message
  local sender = event.sender
  if not isRecord(msg) or not isRecord(sender) then
    auditHelpers.messageFiltered("invalid_message_event", msg)
    return
  end

  local messageId = providerText(msg.message_id)
  local chatId = providerText(msg.chat_id)
  local chatType = providerText(msg.chat_type)
  local messageType = providerText(msg.message_type)
  local senderOpenId = readSenderOpenId(sender)

  if not messageId then
    auditHelpers.messageFiltered("invalid_message_id", msg)
    return
  end
  if not chatId then
    auditHelpers.messageFiltered("invalid_chat_id", msg)
    return
  end
  if not chatType or not C.VALID_CHAT_TYPES[chatType] then
    auditHelpers.messageFiltered("unsupported_chat_type", msg)
    return
  end
  if not messageType then
    auditHelpers.messageFiltered("invalid_message_type", msg)
    return
  end
  if not senderOpenId then
    auditHelpers.messageFiltered("invalid_sender", msg)
    return
  end

  -- Self-filter ANY message sent by the bot itself regardless of sender_type.
  if senderOpenId == botIdentity.id then
    auditHelpers.messageFiltered("current_bot_message", msg)
    return
  end

  local threadVal, threadOk = optionalReference(msg.thread_id)
  if not threadOk then
    auditHelpers.messageFiltered("invalid_thread_id", msg)
    return
  end
  local parentVal, parentOk = optionalReference(msg.parent_id)
  if not parentOk or parentVal == messageId then
    auditHelpers.messageFiltered("invalid_parent_id", msg)
    return
  end
  local rootVal, rootOk = optionalReference(msg.root_id)
  if not rootOk then
    auditHelpers.messageFiltered("invalid_root_id", msg)
    return
  end

  local isDM = chatType == "p2p"
  -- 0.3 I15 parity: preserve thread_id for both DMs and groups.
  local threadId = threadVal
  local parentId = parentVal
  local rootId = rootVal
  local senderTypeRaw = providerText(sender.sender_type) or "unknown"

  -- Unify DM targets strictly on peer open_id (dm:${senderOpenId}[:thread:${threadId}]) while mapping oc_ chat_id.
  local target
  if isDM then
    target = threadId and ("dm:" .. senderOpenId .. ":thread:" .. threadId) or ("dm:" .. senderOpenId)
  elseif threadId then
    target = "group:" .. chatId .. ":thread:" .. threadId
  else
    target = "group:" .. chatId
  end
  local kind = isDM and "dm" or (threadId and "thread" or "group")
  local convKey = conversationKey(target)
  local parentConvKey = ""
  local parentTarget = ""
  if threadId then
    if isDM then
      parentTarget = "dm:" .. senderOpenId
      parentConvKey = conversationKey(parentTarget)
    else
      parentTarget = "group:" .. chatId
      parentConvKey = groupConversationKey(chatId)
    end
  end

  if isDM then
    rememberDmChat(senderOpenId, chatId)
  end
  if threadId then
    rememberTopicRoot(threadId, rootId or messageId)
  end

  local displayName
  if isDM then
    local senderInfo = resolveSenderInfo(sender)
    displayName = (senderInfo.senderName ~= "" and senderInfo.senderName) or senderOpenId
  else
    local groupTitle = lookupGroupName(chatId)
    displayName = groupTitle or chatId
  end

  -- 0.3 parity (F126 / channel.py:577-585,617-668):
  -- For pure topic groups whose main group conversation does not exist yet, emit a
  -- group:<chat_id> placeholder message first to trigger main-group review.reply; only
  -- inherit review="approved" onto a new topic when the main group is already approved.
  local topicApproved = false
  if not isDM and threadId then
    local mainReview, reviewLookupOk = lookupMainGroupReview(parentConvKey, chatId)
    if mainReview == "approved" then
      topicApproved = true
    elseif mainReview == nil and reviewLookupOk then
      emitGroupPlaceholder(chatId, parentConvKey, displayName, sender)
    end
  end

  local receivedAtMs = wallNowMs()
  local meta = {
    lark_event_type = "im.message.receive_v1",
    lark_chat_type = chatType,
    lark_sender_type = senderTypeRaw,
    lark_threaded = (threadId ~= nil),
    threaded = (threadId ~= nil),
  }
  if eventId then
    meta.lark_event_id = eventId
  end
  if rootId then
    meta.lark_root_id = rootId
  end
  if topicApproved then
    meta.review = "approved"
  end

  local replyToBot = false
  if parentId then
    meta.provider_reply_to_message_id = parentId
    local quotedEvent = fetchQuotedParent(parentId, {
      chatId = chatId,
      chatType = chatType,
      threaded = (threadId ~= nil),
      topicApproved = topicApproved,
      target = target,
      convKey = convKey,
      parentConvKey = parentConvKey,
      parentTarget = parentTarget,
      parentDisplayName = displayName,
      kind = kind,
      displayName = displayName,
      receivedAtMs = receivedAtMs,
    })
    if quotedEvent then
      if botIdentity and quotedEvent.senderId == botIdentity.id then
        replyToBot = true
      end
      if emitFn and not stopping then
        emitFn(quotedEvent)
      end
    else
      meta.reply_fetch_failed = true
    end
  end

  local childEvent = buildInboundEvent(msg, {
    target = target,
    convKey = convKey,
    parentConvKey = parentConvKey,
    parentTarget = parentTarget,
    parentDisplayName = displayName,
    kind = kind,
    displayName = displayName,
    sender = sender,
    replyToId = parentId or "",
    replyToBot = replyToBot,
    forceMentionsAgent = nil,
    silent = false,
    receivedAtMs = receivedAtMs,
    meta = meta,
  })

  if emitFn and not stopping then
    emitFn(childEvent)
    -- 0.3 parity (F131): record event_id in memory dedup table ONLY AFTER emit succeeds.
    if eventId then
      dedup.record(eventId)
    end
  end
end

local function startEventWorker()
  if eventChannel then
    eventChannel:close()
  end
  local ch = task.channel()
  eventChannel = ch
  task.fork(function()
    for payloadObj in ch:iter() do
      if stopping or eventChannel ~= ch then
        break
      end
      local ok, err = pcall(processInboundEvent, payloadObj)
      if not ok then
        local kindName = auditHelpers.errorClassName(err)
        auditHelpers.emit("channel.message.filtered", {
          reason = "mapping_failed",
        }, {
          kind = kindName,
          message = kindName,
        })
        log.warn("lark event processing failed", {
          error = scrubSecrets(errMessage(err)),
        })
      end
    end
  end)
  return ch
end

local function enqueueInboundEvent(payloadObj)
  local ch = eventChannel
  if ch and not ch:closed() then
    ch:try_send(payloadObj)
  end
end

-- ---------------- Interactive Approval Cards (Card JSON 2.0) ----------------

local function buildApprovalCard(entry, statusText)
  local bodyText = trim(entry.body)
  local cpLen = utf8.len(bodyText)
  if cpLen and cpLen > 4000 then
    local cut = utf8.offset(bodyText, 4000)
    if cut and cut > 1 then
      bodyText = string.sub(bodyText, 1, cut - 1) .. "…"
    end
  elseif not cpLen and #bodyText > 4000 then
    bodyText = string.sub(bodyText, 1, 3999) .. "…"
  end

  local elements = {}
  if bodyText ~= "" then
    elements[#elements + 1] = { tag = "markdown", content = bodyText }
  end
  if statusText == nil then
    local columns = {}
    for _, a in ipairs(entry.actions) do
      local btnType = "default"
      if a.style == "primary" then
        btnType = "primary"
      elseif a.style == "danger" then
        btnType = "danger"
      end
      columns[#columns + 1] = {
        tag = "column",
        elements = json.array({
          {
            tag = "button",
            type = btnType,
            text = { tag = "plain_text", content = tostring(a.label ~= "" and a.label or a.id) },
            behaviors = json.array({
              {
                type = "callback",
                value = {
                  action = tostring(a.id),
                  token = entry.token,
                },
              },
            }),
          },
        }),
      }
    end
    if #columns > 0 then
      elements[#elements + 1] = {
        tag = "column_set",
        columns = json.array(columns),
      }
    end
  else
    elements[#elements + 1] = { tag = "markdown", content = tostring(statusText) }
  end

  local titleText = (entry.title ~= nil and entry.title ~= "") and tostring(entry.title) or "Approval required"
  return {
    schema = "2.0",
    config = { update_multi = true },
    header = {
      template = "blue",
      title = {
        tag = "plain_text",
        content = titleText,
      },
    },
    body = { elements = json.array(elements) },
  }
end

local function buildToastAck(text, kind)
  local toastJson = json.encode({
    toast = { type = kind or "info", content = text },
  })
  local encodedToast = crypto.base64Encode(toastJson)
  return json.encode({ code = 200, data = encodedToast })
end

local function startTrackedCardTask(fn)
  local tracker = { done = false, token = {} }
  activeCardTasks[tracker] = true
  task.fork(function()
    local ok, err = pcall(fn)
    tracker.done = true
    activeCardTasks[tracker] = nil
    task.multi_wakeup(tracker.token)
    if not ok then
      log.warn("lark card task failed", { error = scrubSecrets(errMessage(err)) })
    end
  end)
  return tracker
end

local function awaitTrackedTask(tracker)
  if not tracker or tracker.done then
    return
  end
  pcall(task.multi_wait, tracker.token)
end

function auditHelpers.approvalCallbackRejected(reason)
  auditHelpers.emit("channel.approval.callback_rejected", {
    reason = reason,
  }, nil)
end

function auditHelpers.approvalEditFailed(fallbackMethod, err)
  local methodName = ((isLarkApiError(err) or isLarkTransportError(err)) and type(err.method) == "string" and err.method ~= "")
      and err.method
    or fallbackMethod
  auditHelpers.emit("channel.approval.edit_failed", {
    method = methodName,
  }, {
    kind = auditHelpers.errorClassName(err),
    message = scrubSecrets(errMessage(err)),
  })
end

local function redrawCard(updateToken, card)
  local ok, err = pcall(larkRequest, "card_update", "POST", "/open-apis/interactive/v1/card/update", {
    body = { token = updateToken, card = card },
    timeoutMs = C.CARD_UPDATE_TIMEOUT_MS,
  })
  if not ok then
    auditHelpers.approvalEditFailed("card_update", err)
    log.warn("lark card update failed", { error = scrubSecrets(errMessage(err)) })
  end
end

local function patchCardMessage(messageId, card)
  local ok, err = pcall(
    larkRequest,
    "message_patch",
    "PATCH",
    "/open-apis/im/v1/messages/" .. encodeComponentStrict(messageId),
    {
      body = { content = json.encode(card) },
      timeoutMs = C.CARD_UPDATE_TIMEOUT_MS,
    }
  )
  if not ok then
    auditHelpers.approvalEditFailed("message_patch", err)
    log.warn("lark card close patch failed", {
      messageId = messageId,
      error = scrubSecrets(errMessage(err)),
    })
  end
end

local function closePendingPrompt(entry, statusText)
  if not entry or entry.settled then
    return
  end
  entry.settled = true
  pendingByToken[entry.token] = nil
  pendingByPromptId[entry.promptId] = nil
  if not entry.messageId then
    return
  end
  local card = buildApprovalCard(entry, statusText)
  local tracker = startTrackedCardTask(function()
    patchCardMessage(entry.messageId, card)
  end)
  awaitTrackedTask(tracker)
end

local function parseCardCallback(payloadObj)
  if not isRecord(payloadObj) then
    return nil
  end
  local event = payloadObj.event
  if not isRecord(event) then
    return nil
  end
  local operator = event.operator
  local context = event.context
  local action = event.action
  if not isRecord(operator) or not isRecord(context) or not isRecord(action) then
    return nil
  end
  if action.tag ~= "button" then
    return nil
  end
  local value = action.value
  if not isRecord(value) then
    return nil
  end

  local operatorId = providerText(operator.open_id)
  local chatId = providerText(context.open_chat_id)
  local messageId = providerText(context.open_message_id)
  local actionId = providerText(value.action)
  local token = providerText(value.token)
  local updateToken = providerText(event.token)

  if not (operatorId and chatId and messageId and actionId and token and updateToken) then
    return nil
  end
  return {
    operatorId = operatorId,
    chatId = chatId,
    messageId = messageId,
    actionId = actionId,
    token = token,
    updateToken = updateToken,
  }
end

local function handleCardCallback(payloadObj)
  local cb = parseCardCallback(payloadObj)
  if not cb then
    auditHelpers.approvalCallbackRejected("invalid_callback")
    log.warn("lark card callback rejected", { reason = "invalid_callback" })
    return { payload = buildToastAck("Approval is no longer valid", "warning"), after = nil }
  end

  local entry = pendingByToken[cb.token]
  if not entry or entry.settled then
    auditHelpers.approvalCallbackRejected("not_pending")
    log.warn("lark card callback rejected", { reason = "not_pending" })
    return { payload = buildToastAck("Approval is no longer valid", "warning"), after = nil }
  end

  -- Fail-closed actor verification.
  if not entry.allowedActorId or entry.allowedActorId == "" or cb.operatorId ~= entry.allowedActorId then
    auditHelpers.approvalCallbackRejected("sender_mismatch")
    log.warn("lark card callback rejected", { reason = "sender_mismatch" })
    return {
      payload = buildToastAck("This approval belongs to another user", "warning"),
      after = nil,
    }
  end

  if cb.chatId ~= entry.chatId or (entry.messageId ~= nil and cb.messageId ~= entry.messageId) then
    auditHelpers.approvalCallbackRejected("route_mismatch")
    log.warn("lark card callback rejected", { reason = "route_mismatch" })
    return { payload = buildToastAck("Approval is no longer valid", "warning"), after = nil }
  end

  if not entry.actionIds[cb.actionId] then
    auditHelpers.approvalCallbackRejected("unknown_action")
    log.warn("lark card callback rejected", { reason = "unknown_action" })
    return { payload = buildToastAck("Unknown approval action", "warning"), after = nil }
  end

  entry.settled = true
  entry.messageId = cb.messageId
  pendingByToken[entry.token] = nil
  pendingByPromptId[entry.promptId] = nil

  if emitFn then
    emitFn({
      type = "interaction_response",
      promptId = entry.promptId,
      actionId = cb.actionId,
      responderId = cb.operatorId,
      target = entry.target,
      timestampMs = wallNowMs(),
    })
  end

  local actionLabel = entry.actionLabels[cb.actionId] or cb.actionId
  local statusLabel = actionLabel
  if cb.actionId == "deny" or cb.actionId == "reject" then
    statusLabel = "Rejected"
  elseif cb.actionId == "approve" or string.sub(cb.actionId, 1, 8) == "approve:" then
    statusLabel = "Approved"
  end
  local decidedCard = buildApprovalCard(entry, statusLabel)

  return {
    payload = buildToastAck(statusLabel, "success"),
    after = function()
      local tracker = startTrackedCardTask(function()
        redrawCard(cb.updateToken, decidedCard)
      end)
      awaitTrackedTask(tracker)
    end,
  }
end

-- ---------------- WebSocket Framing & Transport ----------------

local function requiredHeader(frame, key)
  local values = getHeaderValues(frame, key)
  if #values ~= 1 or values[1] == "" then
    error(newFrameDecodeError("lark frame: missing unique " .. key .. " header"), 0)
  end
  return values[1]
end

local function integerHeader(frame, key)
  local raw = requiredHeader(frame, key)
  if raw:match("^-?%d+$") == nil then
    error(newFrameDecodeError("lark frame: " .. key .. " header is not an integer"), 0)
  end
  local n = math.tointeger(raw)
  if n == nil then
    error(newFrameDecodeError("lark frame: " .. key .. " header is not an integer"), 0)
  end
  return n
end

local function assembleFramePayload(frame)
  local total = integerHeader(frame, C.HEADER_SUM)
  local seq = integerHeader(frame, C.HEADER_SEQ)
  if total < 1 or seq < 0 or seq >= total then
    error(newFrameDecodeError("lark frame: fragment sequence outside bounds"), 0)
  end
  local payload = frame.payload or ""
  if total == 1 then
    return payload
  end

  local currentMs = monoNowMs()
  local expired = {}
  for key, bucket in pairs(fragments) do
    if currentMs - bucket.updatedMs > C.FRAGMENT_EXPIRY_MS then
      expired[#expired + 1] = key
    end
  end
  for _, key in ipairs(expired) do
    fragments[key] = nil
  end

  local msgId = requiredHeader(frame, C.HEADER_MESSAGE_ID)
  local bucket = fragments[msgId]
  if not bucket then
    bucket = { total = total, updatedMs = currentMs, count = 0, parts = {} }
    fragments[msgId] = bucket
  elseif bucket.total ~= total then
    fragments[msgId] = nil
    error(newFrameDecodeError("lark frame: fragment count changed for message"), 0)
  end

  if bucket.parts[seq] == nil then
    bucket.count = bucket.count + 1
  end
  bucket.parts[seq] = payload
  bucket.updatedMs = currentMs
  if bucket.count < total then
    return nil
  end

  fragments[msgId] = nil
  local ordered = {}
  for i = 0, total - 1 do
    local part = bucket.parts[i]
    if part == nil then
      error(newFrameDecodeError("lark frame: incomplete fragment set"), 0)
    end
    ordered[#ordered + 1] = part
  end
  return table.concat(ordered)
end

local function sendAckFrame(ws, frame, startMs, payloadBytes)
  if not ws then
    return
  end
  local headers = {}
  for _, h in ipairs(frame.headers or {}) do
    headers[#headers + 1] = { key = h.key, value = h.value }
  end
  headers[#headers + 1] = {
    key = C.HEADER_BIZ_RT,
    value = tostring(math.max(0, monoNowMs() - startMs)),
  }
  local ack = encodeFrame({
    seqId = frame.seqId,
    logId = frame.logId,
    service = frame.service,
    method = frame.method,
    headers = headers,
    payloadEncoding = frame.payloadEncoding,
    payloadType = frame.payloadType,
    payload = payloadBytes,
    logIdNew = frame.logIdNew,
  })
  ws:send(ack, true)
end

local function statusAckBytes(code)
  return json.encode({ code = code })
end

local function answerCardFrame(ws, frame, startMs, payloadObj)
  local answer = handleCardCallback(payloadObj)
  local ok = pcall(sendAckFrame, ws, frame, startMs, answer.payload)
  if not ok then
    -- Reconnect loop handles closed sockets.
    return
  end
  if answer.after then
    answer.after()
  end
end

local function handleBinaryFrame(ws, raw)
  -- 0.3 parity (F130 / transport.py:250-301): fail-close and raise FrameDecodeError
  -- on bad protobuf, missing/duplicate required headers, unsupported method/type,
  -- inconsistent chunk counts, or corrupted pong ClientConfig so the connection closes and reconnects.
  local frame = decodeFrame(raw)
  local kind = requiredHeader(frame, C.HEADER_TYPE)

  if frame.method == C.CONTROL_METHOD then
    if kind == C.MESSAGE_PING then
      local pong = encodeFrame({
        seqId = frame.seqId,
        logId = frame.logId,
        service = frame.service,
        method = C.CONTROL_METHOD,
        headers = { { key = C.HEADER_TYPE, value = C.MESSAGE_PONG } },
        payload = frame.payload,
        logIdNew = frame.logIdNew,
      })
      ws:send(pong, true)
    elseif kind == C.MESSAGE_PONG and type(frame.payload) == "string" and #frame.payload > 0 then
      local cfgOk, cfg = pcall(json.decode, frame.payload)
      if not cfgOk or not isRecord(cfg) then
        error(newFrameDecodeError("pong contains invalid client configuration"), 0)
      end
      if activeEndpoint then
        activeEndpoint = {
          url = activeEndpoint.url,
          serviceId = activeEndpoint.serviceId,
          deviceId = activeEndpoint.deviceId,
          clientConfig = parseClientConfig(cfg, activeEndpoint.clientConfig),
        }
      end
    end
    return
  end

  if frame.method ~= C.DATA_METHOD then
    error(newFrameDecodeError("frame method is unsupported"), 0)
  end
  if kind ~= C.MESSAGE_EVENT and kind ~= C.MESSAGE_CARD then
    error(newFrameDecodeError("data frame type is unsupported"), 0)
  end

  local startMs = monoNowMs()
  local fullBytes = assembleFramePayload(frame)
  if fullBytes == nil then
    return
  end

  local jsonOk, payloadObj = pcall(json.decode, fullBytes)
  if not jsonOk or not isRecord(payloadObj) then
    sendAckFrame(ws, frame, startMs, statusAckBytes(500))
    return
  end

  local eventType = (isRecord(payloadObj.header) and type(payloadObj.header.event_type) == "string")
      and payloadObj.header.event_type
    or nil
  if kind == C.MESSAGE_CARD or (eventType ~= nil and C.CARD_EVENT_TYPES[eventType]) then
    task.fork(answerCardFrame, ws, frame, startMs, payloadObj)
    return
  end

  -- Immediately ACK event frame before queuing work; event_id dedup is recorded only after emit succeeds (F131).
  sendAckFrame(ws, frame, startMs, statusAckBytes(200))
  enqueueInboundEvent(payloadObj)
end

local function currentPingIntervalMs(ep)
  local cfg = (activeEndpoint and activeEndpoint.clientConfig) or (ep and ep.clientConfig)
  local intervalSec = (cfg and isFiniteNumber(cfg.pingInterval)) and cfg.pingInterval or 120
  return math.max(1000, delayMsFromSeconds(intervalSec))
end

local function sendAppPing(ws, serviceId)
  local ping = encodeFrame({
    seqId = 0,
    logId = 0,
    service = serviceId,
    method = C.CONTROL_METHOD,
    headers = { { key = C.HEADER_TYPE, value = C.MESSAGE_PING } },
  })
  return pcall(ws.send, ws, ping, true)
end

function auditHelpers.connectionConnected()
  if botIdentity then
    auditHelpers.emit("channel.connection.connected", {
      identity = {
        id = botIdentity.id,
        name = botIdentity.name ~= nil and botIdentity.name or json.null,
      },
    }, nil)
  end
  if emitFn then
    emitFn({ type = "connected", identity = botIdentity, timestampMs = wallNowMs() })
  end
end

function auditHelpers.connectionFailed(err, delayMs)
  local safeMsg = scrubSecrets(errMessage(err))
  local errKind = auditHelpers.transportErrorKind(err)
  auditHelpers.emit("channel.connection.failed", {
    retry_in_ms = delayMs ~= nil and delayMs or json.null,
  }, {
    kind = errKind,
    message = safeMsg,
  })
  if emitFn then
    local ev = {
      type = "error",
      error = safeMsg,
      timestampMs = wallNowMs(),
    }
    if delayMs ~= nil then
      ev.retryInMs = delayMs
    end
    emitFn(ev)
  end
end

local function dialWebSocketOnce(timeoutMs)
  local ep = fetchWsEndpoint(timeoutMs)
  local ok, ws = pcall(wsClient.connect, ep.url, {
    pingIntervalMs = C.WS_HEARTBEAT_INTERVAL_MS,
    timeoutMs = clampDelayMs(timeoutMs),
  })
  if not ok then
    local errStr = scrubSecrets(errMessage(ws))
    local lower = string.lower(errStr)
    if string.find(lower, "deadline exceeded", 1, true) or string.find(lower, "timeout", 1, true) then
      error(newLarkTransportError("websocket", "TimeoutError"), 0)
    end
    error(newLarkTransportError("websocket", "ConnectionError", errStr), 0)
  end
  return ws, ep
end

local function runWebSocketReadLoop(gen, rawWs, ep)
  local ws <close> = rawWs
  local nextPingAt = monoNowMs() + currentPingIntervalMs(ep)

  while not stopping and wsGeneration == gen and wsHandle == ws do
    local now = monoNowMs()
    if now >= nextPingAt then
      local sendOk, sendErr = sendAppPing(ws, ep.serviceId)
      if not sendOk then
        return "error", nil, newLarkTransportError("websocket", "send_error", scrubSecrets(errMessage(sendErr)))
      end
      nextPingAt = monoNowMs() + currentPingIntervalMs(ep)
    end

    local waitMs = clampDelayMs(math.max(100, nextPingAt - monoNowMs()))
    local recvOk, data, kind, a3, a4 = pcall(ws.recv, ws, waitMs)
    if not recvOk then
      return "error", nil, newLarkTransportError("websocket", "receive_error", scrubSecrets(errMessage(data)))
    end

    if data ~= nil then
      if kind == "binary" and type(data) == "string" then
        local frameOk, frameErr = pcall(handleBinaryFrame, ws, data)
        if not frameOk then
          if isFrameDecodeError(frameErr) or isLarkTransportError(frameErr) or isLarkApiError(frameErr) then
            return "error", nil, frameErr
          end
          return "error", nil, newLarkTransportError("websocket", "frame_error", scrubSecrets(errMessage(frameErr)))
        end
        -- PONG may have updated clientConfig.pingInterval to a shorter interval.
        local updatedAt = monoNowMs() + currentPingIntervalMs(ep)
        if updatedAt < nextPingAt then
          nextPingAt = updatedAt
        end
      end
    elseif kind == "timeout" then
      if stopping or wsGeneration ~= gen or wsHandle ~= ws then
        return "closed", 1000, newLarkTransportError("websocket", "closed")
      end
      local sendOk, sendErr = sendAppPing(ws, ep.serviceId)
      if not sendOk then
        return "error", nil, newLarkTransportError("websocket", "send_error", scrubSecrets(errMessage(sendErr)))
      end
      nextPingAt = monoNowMs() + currentPingIntervalMs(ep)
    elseif kind == "error" then
      local detail = type(a3) == "string" and scrubSecrets(a3) or "receive_error"
      return "error", nil, newLarkTransportError("websocket", "receive_error", detail)
    else
      return "closed", a3, newLarkTransportError("websocket", "closed", type(a4) == "string" and scrubSecrets(a4) or "")
    end
  end

  return "closed", 1000, newLarkTransportError("websocket", "closed")
end

local function reconnectWebSocket(gen, initialErr)
  local lastErr = initialErr or newLarkTransportError("websocket", "closed")

  while not stopping and wsGeneration == gen do
    reconnectAttempts = reconnectAttempts + 1
    local cfg = (activeEndpoint and activeEndpoint.clientConfig) or parseClientConfig(nil)
    local exhausted = isFatalAuthError(lastErr)
      or (cfg.reconnectCount >= 0 and reconnectAttempts > cfg.reconnectCount)
    -- 0.3 parity (F130 / transport.py:179-188): exact server ClientConfig reconnect formula
    -- random.uniform(0, ReconnectNonce) + ReconnectInterval with no artificial caps or overrides.
    local delayMs = exhausted and nil or computeReconnectDelayMs(cfg)

    auditHelpers.connectionFailed(lastErr, delayMs)
    if delayMs == nil then
      log.error("lark reconnect stopped", {
        attempt = reconnectAttempts,
        reconnectCount = cfg.reconnectCount,
        error = scrubSecrets(errMessage(lastErr)),
      })
      return nil, nil
    end

    log.warn("lark ws reconnecting", {
      attempt = reconnectAttempts,
      retryInMs = delayMs,
      error = scrubSecrets(errMessage(lastErr)),
    })

    local waitOk = true
    if delayMs > 0 then
      waitOk = false
      local timer <close> = timers.create(clampDelayMs(delayMs))
      reconnectTimer = timer
      waitOk = pcall(timer.wait, timer)
      if reconnectTimer == timer then
        reconnectTimer = nil
      end
    end
    if not waitOk or stopping or wsGeneration ~= gen then
      return nil, nil
    end

    local openOk, ws, ep = pcall(dialWebSocketOnce, C.RECONNECT_ENDPOINT_TIMEOUT_MS)
    if openOk then
      if stopping or wsGeneration ~= gen then
        pcall(ws.close, ws, 1000, "disconnect")
        return nil, nil
      end
      activeEndpoint = ep
      wsHandle = ws
      reconnectAttempts = 0
      auditHelpers.connectionConnected()
      log.info("lark ws reconnected", { region = regionKey })
      return ws, ep
    end

    lastErr = ws
  end
  return nil, nil
end

local function runWebSocketSupervisor(gen, initialWs, initialEp)
  local currentWs = initialWs
  local currentEp = initialEp

  while currentWs ~= nil do
    local closeKind, closeCode, closeErr = runWebSocketReadLoop(gen, currentWs, currentEp)
    currentWs = nil

    if wsGeneration == gen then
      wsHandle = nil
    end
    fragments = {}

    if stopping or wsGeneration ~= gen then
      return
    end

    if emitFn then
      emitFn({ type = "disconnected", timestampMs = wallNowMs() })
    end
    log.warn("lark ws closed, scheduling reconnect", {
      kind = closeKind,
      code = closeCode,
      error = scrubSecrets(errMessage(closeErr)),
    })

    currentWs, currentEp = reconnectWebSocket(gen, closeErr)
  end
end

local function connectInitialWebSocket(deadlineMs)
  wsGeneration = wsGeneration + 1
  local gen = wsGeneration

  while true do
    local remaining = deadlineMs - monoNowMs()
    if remaining <= 0 then
      local timeoutErr = newLarkTransportError("websocket", "TimeoutError", "initial connection timed out")
      auditHelpers.connectionFailed(timeoutErr, nil)
      error(timeoutErr, 0)
    end
    local ok, ws, ep = pcall(dialWebSocketOnce, remaining)
    if ok then
      if stopping or wsGeneration ~= gen then
        pcall(ws.close, ws, 1000, "disconnect")
        error("lark: channel is stopping", 0)
      end
      activeEndpoint = ep
      wsHandle = ws
      reconnectAttempts = 0
      auditHelpers.connectionConnected()
      task.fork(runWebSocketSupervisor, gen, ws, ep)
      return
    end
    local err = ws
    local isTerminal = stopping
      or isLarkApiError(err)
      or isFrameDecodeError(err)
      or (monoNowMs() + C.STARTUP_RETRY_MS >= deadlineMs)
    local delayMs = isTerminal and nil or C.STARTUP_RETRY_MS
    auditHelpers.connectionFailed(err, delayMs)
    if delayMs == nil then
      error(err, 0)
    end
    sleepMs(delayMs)
  end
end

-- ---------------- Outbound Delivery Helpers ----------------

function deliveryCache.clear()
  deliveryCache.byAttempt = {}
  deliveryCache.byFingerprint = {}
  deliveryCache.order = {}
end

function deliveryCache.release(state)
  if not state then
    return
  end
  if state.fingerprint and deliveryCache.byFingerprint[state.fingerprint] == state then
    deliveryCache.byFingerprint[state.fingerprint] = nil
  end
  for aid in pairs(state.attemptIds) do
    if deliveryCache.byAttempt[aid] == state then
      deliveryCache.byAttempt[aid] = nil
    end
  end
  state.released = true
end

function deliveryCache.prune(nowMs)
  local kept = {}
  for _, st in ipairs(deliveryCache.order) do
    if not st.released and (nowMs - st.updatedMs) <= C.DELIVERY_CACHE_TTL_MS then
      kept[#kept + 1] = st
    else
      deliveryCache.release(st)
    end
  end
  while #kept > C.MAX_DELIVERY_CACHE do
    local oldest = table.remove(kept, 1)
    deliveryCache.release(oldest)
  end
  deliveryCache.order = kept
end

function deliveryCache.acquire(attemptId, fingerprint, resumeFrom)
  local nowMs = monoNowMs()
  deliveryCache.prune(nowMs)
  local state = nil
  if attemptId ~= "" then
    state = deliveryCache.byAttempt[attemptId]
  end
  if not state and resumeFrom > 0 and fingerprint ~= "" then
    state = deliveryCache.byFingerprint[fingerprint]
  end
  if not state then
    state = {
      fingerprint = fingerprint,
      attemptIds = {},
      anchor = nil,
      mediaKeys = {},
      partUuids = {},
      updatedMs = nowMs,
      released = false,
    }
    deliveryCache.order[#deliveryCache.order + 1] = state
  else
    state.updatedMs = nowMs
  end
  if attemptId ~= "" then
    state.attemptIds[attemptId] = true
    deliveryCache.byAttempt[attemptId] = state
  end
  if fingerprint ~= "" then
    deliveryCache.byFingerprint[fingerprint] = state
  end
  return state
end

-- 0.3 parity (F31/F32 / channel.py:386-425): single outbound call honoring caller timeoutMs;
-- core ChannelRetryPolicy owns the 3-attempt full-jitter retry loop.
local function sendSingleMessage(opts)
  local anchor = opts.anchor
  local inThread = opts.inThread
  local parsed = opts.parsed
  local msgType = opts.msgType
  local content = opts.content
  local uuid = opts.uuid
  local timeoutMs = opts.timeoutMs or C.OUTBOUND_DEFAULT_TIMEOUT_MS

  local apiRes
  if anchor then
    apiRes = larkRequest(
      "message_reply",
      "POST",
      "/open-apis/im/v1/messages/" .. encodeComponentStrict(anchor) .. "/reply",
      {
        body = {
          msg_type = msgType,
          content = content,
          reply_in_thread = inThread,
          uuid = uuid,
        },
        timeoutMs = timeoutMs,
      }
    )
  else
    apiRes = larkRequest("message_create", "POST", "/open-apis/im/v1/messages", {
      params = { receive_id_type = parsed.receiveIdType },
      body = {
        receive_id = parsed.receiveId,
        msg_type = msgType,
        content = content,
        uuid = uuid,
      },
      timeoutMs = timeoutMs,
    })
  end
  local data = isRecord(apiRes.data) and apiRes.data or nil
  local messageId = data and providerText(data.message_id) or nil
  if not messageId then
    error(
      newLarkApiError(anchor and "message_reply" or "message_create", {
        httpStatus = 200,
        providerCode = 0,
        message = "provider response is missing message_id",
      }),
      0
    )
  end
  local chatId = data and providerText(data.chat_id) or nil
  if parsed.kind == "dm" and parsed.openId ~= "" and chatId then
    task.fork(rememberDmChat, parsed.openId, chatId)
  end
  return { messageId = messageId, chatId = chatId }
end

local function uploadAttachment(prepared, timeoutMs)
  local tokenRetried = false
  local forceRefresh = false
  local effectiveTimeoutMs = timeoutMs or C.OUTBOUND_DEFAULT_TIMEOUT_MS

  while true do
    local token = getTenantToken(forceRefresh)
    forceRefresh = false
    local isImage = prepared.msgType == "image"
    local uploadUrl = isImage
        and (apiBase .. "/open-apis/im/v1/images")
      or (apiBase .. "/open-apis/im/v1/files")
    local methodName = isImage and "image_upload" or "file_upload"

    local upOk, up = pcall(attachmentsMod.upload, {
      attachmentId = prepared.attachmentId,
      url = uploadUrl,
      method = "POST",
      headers = { Authorization = "Bearer " .. token },
      fieldName = isImage and "image" or "file",
      fields = isImage
          and { image_type = "message" }
        or { file_type = prepared.fileType, file_name = prepared.filename },
      filename = prepared.filename,
      contentType = prepared.contentType,
      timeoutMs = effectiveTimeoutMs,
    })

    if not upOk then
      local errStr = scrubSecrets(errMessage(up))
      local lower = string.lower(errStr)
      if string.find(lower, "deadline exceeded", 1, true) or string.find(lower, "timeout", 1, true) then
        error(newLarkTransportError(methodName, "TimeoutError"), 0)
      end
      error(newLarkTransportError(methodName, "UploadError", errStr), 0)
    end

    local upJson = nil
    if type(up.body) == "string" and up.body ~= "" then
      local decOk, dec = pcall(json.decode, up.body)
      if decOk then
        upJson = dec
      end
    end

    local providerCode = (isRecord(upJson) and isIntegerNumber(upJson.code))
        and (math.tointeger(upJson.code) or math.floor(upJson.code))
      or nil
    local providerMsg = scrubSecrets(
      (isRecord(upJson) and type(upJson.msg) == "string" and upJson.msg ~= "") and upJson.msg
        or (type(up.body) == "string" and up.body ~= "" and string.sub(up.body, 1, 120))
        or ("HTTP " .. tostring(up.status))
    )

    if up.status >= 200 and up.status < 300 and providerCode == 0 then
      local keyField = isImage and "image_key" or "file_key"
      local key = (isRecord(upJson.data)) and providerText(upJson.data[keyField]) or nil
      if not key then
        error(
          newLarkApiError(methodName, {
            httpStatus = up.status,
            providerCode = 0,
            message = "provider response is missing " .. keyField,
          }),
          0
        )
      end
      return key
    end

    local apiErr = newLarkApiError(methodName, {
      httpStatus = up.status,
      providerCode = providerCode,
      message = providerMsg,
      retryAfterMs = parseRetryAfterMs(type(up.headers) == "table" and up.headers["retry-after"] or nil),
    })

    if isTokenInvalidError(apiErr) and not tokenRetried then
      invalidateTenantToken(token)
      tokenRetried = true
      forceRefresh = true
    else
      error(apiErr, 0)
    end
  end
end

-- ---------------- Exported Channel Plugin Lifecycle ----------------

local function resetRuntimeState()
  cancelTimer(reconnectTimer)
  reconnectTimer = nil
  local ws = wsHandle
  wsHandle = nil
  if ws then
    pcall(ws.close, ws, 1000, "reset")
  end
  if eventChannel then
    eventChannel:close()
    eventChannel = nil
  end
  if tokenRefreshToken then
    local oldTok = tokenRefreshToken
    tokenRefreshToken = nil
    task.multi_wakeup(oldTok, false, "lark: channel disconnected")
  end
  activeEndpoint = nil
  reconnectAttempts = 0
  wsGeneration = wsGeneration + 1
  cachedToken = ""
  tokenRefreshAt = 0
  botIdentity = nil
  fragments = {}
  dedup.reset()
  senderNameCache = {}
  groupNameCache = {}
  groupPlaceholders = {}
  dmChatIds = {}
  topicRoots = {}
  deliveryCache.clear()
  pendingByToken = {}
  pendingByPromptId = {}
  activeCardTasks = {}
  activeReadMarkers = {}
end

local function waitTrackersWithBudget(trackers, budgetMs)
  local remaining = 0
  for _, tracker in ipairs(trackers) do
    if tracker and not tracker.done then
      remaining = remaining + 1
    end
  end
  if remaining == 0 then
    return
  end
  local waitTok = {}
  local finished = false
  for _, tracker in ipairs(trackers) do
    if tracker and not tracker.done then
      task.fork(function()
        awaitTrackedTask(tracker)
        remaining = remaining - 1
        if remaining <= 0 and not finished then
          finished = true
          task.wakeup(waitTok, true)
        end
      end)
    end
  end
  pcall(task.wait, waitTok, clampDelayMs(budgetMs))
  finished = true
end

local function connect(_ctx, config, emit)
  resetRuntimeState()

  local cfg = type(config) == "table" and config or {}
  appId = trim(cfg.appId)
  local secretVal = secrets.get and secrets.get("appSecret") or nil
  appSecret = trim(secretVal or cfg.appSecret)
  if appId == "" or appSecret == "" then
    error("lark: appId and appSecret are required", 0)
  end
  registerSecret(appSecret)

  local resolved = resolveRegion(cfg)
  apiBase = resolved.apiBase
  regionKey = resolved.regionKey
  emitFn = emit
  stopping = false

  -- 0.3 parity (F130 / __init__.py:80, channel.py:187-225): share one 60s total startup
  -- budget across get_bot_info and initial WebSocket connection.
  local startupDeadlineMs = monoNowMs() + C.STARTUP_TIMEOUT_MS

  local ok, err = pcall(function()
    local info = larkRequest("bot_info", "GET", "/open-apis/bot/v3/info", {
      timeoutMs = C.STARTUP_TIMEOUT_MS,
    })
    botIdentity = parseBotInfo(info)
    startEventWorker()
    connectInitialWebSocket(startupDeadlineMs)
  end)
  if not ok then
    stopping = true
    emitFn = nil
    resetRuntimeState()
    error(scrubSecrets(errMessage(err)), 0)
  end
end

local function send(request, onDelivery)
  if not botIdentity or stopping then
    return {
      status = "failed",
      retryable = false,
      errorKind = "unavailable",
      error = "lark: channel is not connected",
    }
  end
  local req = type(request) == "table" and request or {}
  local parseOk, parsed = pcall(parseTarget, req.target)
  if not parseOk then
    return {
      status = "failed",
      retryable = false,
      errorKind = "rejected",
      error = scrubSecrets(errMessage(parsed)),
    }
  end
  if parsed.botId and parsed.botId ~= "" and parsed.botId ~= botIdentity.id then
    return {
      status = "failed",
      retryable = false,
      errorKind = "rejected",
      error = "lark: outbound route belongs to another bot",
    }
  end
  local inThread = parsed.threadId ~= nil and parsed.threadId ~= ""

  local body = (not isNull(req.body)) and tostring(req.body) or ""
  local splitOk, chunks = pcall(function()
    return trim(body) ~= "" and splitMarkdown(body, { limit = MAX_MARKDOWN_CODEPOINTS }) or {}
  end)
  if not splitOk then
    return {
      status = "failed",
      retryable = false,
      errorKind = "rejected",
      error = scrubSecrets(errMessage(chunks)),
    }
  end

  local rawReqAttachments = type(req.attachments) == "table" and req.attachments or {}
  local expectedById = {}
  for _, item in ipairs(rawReqAttachments) do
    if isRecord(item) and type(item.attachmentId) == "string" and item.attachmentId ~= "" then
      expectedById[item.attachmentId] = item
    end
  end

  local attIds = {}
  if type(req.attachmentIds) == "table" and #req.attachmentIds > 0 then
    for _, attId in ipairs(req.attachmentIds) do
      attIds[#attIds + 1] = attId
    end
  elseif #rawReqAttachments > 0 then
    for _, item in ipairs(rawReqAttachments) do
      if isRecord(item) and type(item.attachmentId) == "string" and item.attachmentId ~= "" then
        attIds[#attIds + 1] = item.attachmentId
      end
    end
  end

  if #chunks == 0 and #attIds == 0 then
    return {
      status = "failed",
      retryable = false,
      errorKind = "rejected",
      error = "lark: outbound message must not be empty",
    }
  end

  -- Preflight-validate all attachments before sending any message part (F19: verify size & sha256).
  local preparedAttachments = {}
  for idx, attId in ipairs(attIds) do
    if not attachmentsMod then
      return {
        status = "failed",
        retryable = false,
        errorKind = "rejected",
        error = "lark: attachments permission not granted",
      }
    end
    local statOk, meta = pcall(attachmentsMod.stat, attId)
    if not statOk then
      return {
        status = "failed",
        retryable = false,
        errorKind = "rejected",
        error = scrubSecrets(errMessage(meta)),
      }
    end
    local expected = expectedById[attId] or rawReqAttachments[idx]
    local statMeta = meta
    if isRecord(expected) and type(expected.sha256) == "string" and trim(expected.sha256) ~= "" then
      local hasDigest = isRecord(statMeta) and type(statMeta.sha256) == "string" and trim(statMeta.sha256) ~= ""
      if not hasDigest and attachmentsMod.hash then
        local hashOk, digest = pcall(attachmentsMod.hash, attId, "sha256")
        if hashOk and type(digest) == "string" and digest ~= "" then
          local copied = {}
          for k, v in pairs(statMeta) do
            copied[k] = v
          end
          copied.sha256 = digest
          statMeta = copied
        end
      end
    end
    local valOk, prepared = pcall(validateAttachmentMeta, attId, statMeta, expected)
    if not valOk then
      return {
        status = "failed",
        retryable = false,
        errorKind = "rejected",
        error = scrubSecrets(errMessage(prepared)),
      }
    end
    preparedAttachments[#preparedAttachments + 1] = prepared
  end

  local deliveryCb = type(onDelivery) == "function" and onDelivery or nil
  local resumeFrom = tonumber(req.resumeFromIndex) or 0
  if resumeFrom < 0 then
    resumeFrom = 0
  end
  local attemptId = type(req.attemptId) == "string" and trim(req.attemptId) or ""
  local sendTimeoutMs = C.OUTBOUND_DEFAULT_TIMEOUT_MS
  if isFiniteNumber(req.timeoutMs) and req.timeoutMs > 0 then
    sendTimeoutMs = clampDelayMs(req.timeoutMs)
  end

  local fingerprint = crypto.sha256(json.encode({
    target = tostring(req.target or ""),
    replyToId = tostring(req.replyToId or ""),
    body = body,
    attachmentIds = json.array(attIds),
  }))
  local deliveryState = deliveryCache.acquire(attemptId, fingerprint, resumeFrom)

  local anchor = nil
  if inThread and resumeFrom > 0 and deliveryState.anchor then
    anchor = deliveryState.anchor
  else
    anchor = providerMessageAnchor(req.replyToId)
    if not anchor and inThread then
      anchor = getTopicRoot(parsed.threadId)
    end
  end
  if inThread and not anchor then
    deliveryCache.release(deliveryState)
    return {
      status = "failed",
      retryable = false,
      errorKind = "rejected",
      error = "lark: topic delivery requires a reply anchor",
    }
  end

  local sentIds = {}
  local lastMessageType = nil

  local function emitDeliveredPart(part)
    if not deliveryCb then
      return
    end
    local cbOk, cbErr = pcall(deliveryCb, part)
    if not cbOk then
      error({ __deliveryCallbackErr = true, err = cbErr }, 0)
    end
  end

  local function partUuidFor(partIdx)
    local cached = deliveryState.partUuids[partIdx]
    if cached and cached ~= "" then
      return cached
    end
    local id = deterministicUuid(attemptId, partIdx)
    deliveryState.partUuids[partIdx] = id
    return id
  end

  local function sendFailureResult(partIdx, err, beforeSend, msgType)
    local safeErr = scrubSecrets(errMessage(err))
    local hasPrior = #sentIds > 0 or resumeFrom > 0
    local classified = classifyChannelError(err)
    local receipt = msgType and { message_type = msgType } or nil

    -- 0.3 parity (F30 / sending.py:217-229): genuinely unknown delivery outcome ALWAYS
    -- takes precedence over partial, even when earlier parts succeeded.
    if not beforeSend and classified.ambiguous then
      deliveryCache.release(deliveryState)
      local out = {
        status = "unknown",
        ids = json.array(sentIds),
        error = safeErr,
        errorKind = classified.errorKind,
      }
      if receipt then
        out.receipt = receipt
      end
      return out
    end

    local retryable = classified.retryable
    if not retryable then
      deliveryCache.release(deliveryState)
    end

    if hasPrior then
      local out = {
        status = "partial",
        ids = json.array(sentIds),
        retryable = retryable,
        error = safeErr,
        errorKind = classified.errorKind,
      }
      if classified.retryAfterMs > 0 then
        out.retryAfterMs = classified.retryAfterMs
      end
      if retryable then
        out.nextPartIndex = partIdx
      end
      if receipt then
        out.receipt = receipt
      end
      return out
    end

    local out = {
      status = "failed",
      ids = json.array(sentIds),
      retryable = retryable,
      error = safeErr,
      errorKind = classified.errorKind,
    }
    if classified.retryAfterMs > 0 then
      out.retryAfterMs = classified.retryAfterMs
    end
    if receipt then
      out.receipt = receipt
    end
    return out
  end

  local ok, result = pcall(function()
    local partIdx = 0
    for _, chunk in ipairs(chunks) do
      if partIdx >= resumeFrom then
        local partAnchor = (inThread or partIdx == 0) and anchor or nil
        local uuid = partUuidFor(partIdx)
        local sendOk, sent = pcall(sendSingleMessage, {
          anchor = partAnchor,
          inThread = inThread,
          parsed = parsed,
          msgType = "post",
          content = markdownPostContent(chunk),
          uuid = uuid,
          timeoutMs = sendTimeoutMs,
        })
        if not sendOk then
          return sendFailureResult(partIdx, sent, false, "post")
        end
        sentIds[#sentIds + 1] = sent.messageId
        lastMessageType = "post"
        emitDeliveredPart({
          index = partIdx,
          id = sent.messageId,
          providerMsgId = sent.messageId,
          status = "sent",
          body = chunk,
          receipt = { message_type = "post" },
        })
        -- In a thread/topic chain every part onto the previous sent message; otherwise reply only once.
        anchor = inThread and sent.messageId or nil
        if inThread then
          deliveryState.anchor = anchor
        end
      end
      partIdx = partIdx + 1
    end

    for _, prepared in ipairs(preparedAttachments) do
      if partIdx >= resumeFrom then
        local mediaKey = deliveryState.mediaKeys[prepared.attachmentId]
        if not mediaKey then
          local upOk, uploadedKey = pcall(uploadAttachment, prepared, sendTimeoutMs)
          if not upOk then
            return sendFailureResult(partIdx, uploadedKey, true, prepared.msgType)
          end
          mediaKey = uploadedKey
          deliveryState.mediaKeys[prepared.attachmentId] = mediaKey
        end

        local partAnchor = (inThread or partIdx == 0) and anchor or nil
        local keyField = prepared.msgType == "image" and "image_key" or "file_key"
        local uuid = partUuidFor(partIdx)
        local sendOk, sent = pcall(sendSingleMessage, {
          anchor = partAnchor,
          inThread = inThread,
          parsed = parsed,
          msgType = prepared.msgType,
          content = json.encode({ [keyField] = mediaKey }),
          uuid = uuid,
          timeoutMs = sendTimeoutMs,
        })
        if not sendOk then
          return sendFailureResult(partIdx, sent, false, prepared.msgType)
        end
        sentIds[#sentIds + 1] = sent.messageId
        lastMessageType = prepared.msgType
        emitDeliveredPart({
          index = partIdx,
          id = sent.messageId,
          providerMsgId = sent.messageId,
          status = "sent",
          attachmentPaths = json.array({ prepared.filename }),
          receipt = { message_type = prepared.msgType },
        })
        anchor = inThread and sent.messageId or nil
        if inThread then
          deliveryState.anchor = anchor
        end
      end
      partIdx = partIdx + 1
    end

    deliveryCache.release(deliveryState)
    local finalRes = { status = "sent", ids = json.array(sentIds) }
    if lastMessageType then
      finalRes.receipt = { message_type = lastMessageType }
    end
    return finalRes
  end)

  if not ok then
    deliveryCache.release(deliveryState)
    if type(result) == "table" and result.__deliveryCallbackErr then
      error(result.err, 0)
    end
    error(scrubSecrets(errMessage(result)), 0)
  end
  return result
end

local function onTurnEvent(event)
  if stopping or not botIdentity or not isRecord(event) then
    return
  end
  local evType = type(event.type) == "string" and event.type or ""
  local sessionId = type(event.sessionId) == "string" and event.sessionId or ""
  local turnId = type(event.turnId) == "string" and event.turnId or ""
  local targetKey = type(event.target) == "string" and event.target or ""
  if targetKey == "" and type(event.providerThreadId) == "string" then
    targetKey = event.providerThreadId
  end
  -- 0.3 parity (F131 / channel.py:262-276): dedup per (sessionId, turnId, target) and clear on terminal events.
  local dedupKey = sessionId .. "\0" .. turnId .. "\0" .. targetKey
  if evType == "turn_completed" or evType == "turn_failed" or evType == "turn_cancelled" then
    activeReadMarkers[dedupKey] = nil
    return
  end
  local messageId = providerMessageAnchor(event.replyToId) or providerMessageAnchor(event.messageId)
  if not messageId then
    return
  end
  if sessionId == "" and turnId == "" then
    dedupKey = dedupKey .. "\0" .. messageId
  end
  if activeReadMarkers[dedupKey] then
    return
  end
  activeReadMarkers[dedupKey] = true

  -- 0.3 parity: emit read-marker reaction asynchronously so turn events never block the actor.
  task.fork(function()
    if stopping or not botIdentity then
      return
    end
    local ok, err = pcall(
      larkRequest,
      "message_reaction_create",
      "POST",
      "/open-apis/im/v1/messages/" .. encodeComponentStrict(messageId) .. "/reactions",
      {
        body = { reaction_type = { emoji_type = C.READ_MARKER_EMOJI } },
        timeoutMs = C.CALL_TIMEOUT_MS,
      }
    )
    if not ok then
      local safeErr = scrubSecrets(errMessage(err))
      auditHelpers.emit("channel.reaction.failed", {
        emoji_type = C.READ_MARKER_EMOJI,
      }, {
        kind = auditHelpers.errorClassName(err),
        message = safeErr,
      })
      log.warn("lark read-marker reaction failed", {
        messageId = messageId,
        emoji = C.READ_MARKER_EMOJI,
        error = safeErr,
      })
    end
  end)
end

local function promptInteraction(prompt)
  if not botIdentity or stopping then
    error("lark: channel is not connected", 0)
  end
  local p = type(prompt) == "table" and prompt or {}
  local promptId = providerText((not isNull(p.promptId)) and tostring(p.promptId) or "")
  if not promptId then
    error("lark: promptId is required", 0)
  end
  if pendingByPromptId[promptId] then
    error("lark: approval prompt " .. promptId .. " is already pending", 0)
  end

  -- 0.3 parity (F132 / approval.py:80-118): honor caller timeoutMs for card delivery,
  -- and do not spawn a plugin-side silent timeout timer after sending.
  local promptTimeoutMs = C.API_TIMEOUT_MS
  if not isNull(p.timeoutMs) then
    local rawTimeout = tonumber(p.timeoutMs)
    if not isFiniteNumber(rawTimeout) or rawTimeout <= 0 then
      error("lark: approval card delivery timed out", 0)
    end
    promptTimeoutMs = clampDelayMs(rawTimeout)
  end

  local parsed = parseTarget(p.target)
  if parsed.botId and parsed.botId ~= "" and parsed.botId ~= botIdentity.id then
    error("lark: approval route belongs to another bot", 0)
  end
  local inThread = parsed.threadId ~= nil and parsed.threadId ~= ""
  local anchor = providerMessageAnchor(p.replyToId)
  if not anchor and inThread then
    anchor = getTopicRoot(parsed.threadId)
  end
  if inThread and not anchor then
    error("lark: approval prompt requires a topic reply anchor", 0)
  end

  local rawActions = type(p.actions) == "table" and p.actions or {}
  local actions = {}
  local actionIds = {}
  local actionLabels = {}
  for _, a in ipairs(rawActions) do
    local rawId = isRecord(a) and not isNull(a.id) and tostring(a.id) or ""
    if providerText(rawId) then
      local id = rawId
      local label = (not isNull(a.label) and tostring(a.label) ~= "") and tostring(a.label) or id
      local style = (not isNull(a.style) and tostring(a.style) ~= "") and tostring(a.style) or "default"
      actions[#actions + 1] = { id = id, label = label, style = style }
      actionIds[id] = true
      actionLabels[id] = label
    end
  end

  local token = randomBase64Url(18)
  local initialChatId = parsed.chatId
  if parsed.kind == "dm" and parsed.openId ~= "" then
    local cachedChatId = getDmChatId(parsed.openId)
    if cachedChatId ~= "" then
      initialChatId = cachedChatId
    end
  end

  local entry = {
    promptId = promptId,
    token = token,
    target = tostring(p.target),
    allowedActorId = providerText(p.allowedActorId) or "",
    title = (not isNull(p.title) and tostring(p.title) ~= "") and tostring(p.title) or "Approval required",
    body = (not isNull(p.body)) and tostring(p.body) or "",
    actions = actions,
    actionIds = actionIds,
    actionLabels = actionLabels,
    chatId = initialChatId,
    messageId = nil,
    settled = false,
  }

  pendingByToken[token] = entry
  pendingByPromptId[promptId] = entry

  local content = json.encode(buildApprovalCard(entry, nil))
  local sendOk, sent = pcall(sendSingleMessage, {
    anchor = anchor,
    inThread = inThread,
    parsed = parsed,
    msgType = "interactive",
    content = content,
    uuid = token,
    timeoutMs = promptTimeoutMs,
  })
  if not sendOk then
    pendingByToken[token] = nil
    pendingByPromptId[promptId] = nil
    error(scrubSecrets(errMessage(sent)), 0)
  end
  entry.messageId = sent.messageId
  if sent.chatId then
    entry.chatId = sent.chatId
  end
end

local function cancelInteraction(promptId, reason)
  local key = trim(promptId)
  if key == "" then
    return
  end
  local entry = pendingByPromptId[key]
  if not entry or entry.settled then
    return
  end
  local cleanReason = not isNull(reason) and string.lower(trim(reason)) or ""
  local feedback = cleanReason == "channel_stopped"
      and "Action rejected: the Lark channel stopped"
    or "Action rejected: the approval request was cancelled"
  closePendingPrompt(entry, feedback)
end

local function resolveDM(query, contact)
  local raw = trim(query)
  local stripped = trim(trim(raw:gsub("^[Dd][Mm]:", "")):gsub("^@+", ""))

  -- 1. Prefer contact.senderId (especially ou_... open_id).
  local contactId = isRecord(contact) and providerText(contact.senderId) or nil
  if contactId then
    if string.sub(contactId, 1, 3) == "ou_" then
      return "dm:" .. contactId
    end
    local cachedByContactId = providerText(kvGet(C.KV_DM_HANDLE_PREFIX .. string.lower(contactId)))
    if cachedByContactId then
      return "dm:" .. cachedByContactId
    end
    return "dm:" .. contactId
  end

  if stripped == "" then
    error("lark: empty DM query", 0)
  end

  -- 2. Direct open_id (or legacy chat_id) query.
  local validStripped = providerText(stripped)
  if validStripped and (string.sub(validStripped, 1, 3) == "ou_" or string.sub(validStripped, 1, 3) == "oc_") then
    return "dm:" .. validStripped
  end

  -- 3. Fall back to KV handle/name cache.
  local candidates = { stripped }
  if isRecord(contact) then
    if type(contact.senderHandle) == "string" and trim(contact.senderHandle) ~= "" then
      candidates[#candidates + 1] = trim(contact.senderHandle):gsub("^@+", "")
    end
    if type(contact.senderName) == "string" and trim(contact.senderName) ~= "" then
      candidates[#candidates + 1] = trim(contact.senderName)
    end
  end

  for _, cand in ipairs(candidates) do
    local clean = providerText(cand)
    if clean then
      local cached = providerText(kvGet(C.KV_DM_HANDLE_PREFIX .. string.lower(clean)))
      if cached then
        return "dm:" .. cached
      end
    end
  end

  error('lark: unable to resolve DM target "' .. raw .. '" (no open_id found)', 0)
end

local function disconnect()
  stopping = true
  wsGeneration = wsGeneration + 1

  cancelTimer(reconnectTimer)
  reconnectTimer = nil

  if eventChannel then
    eventChannel:close()
    eventChannel = nil
  end

  -- Close all pending interactive cards within a bounded budget.
  local pending = {}
  for _, entry in pairs(pendingByToken) do
    pending[#pending + 1] = entry
  end
  if #pending > 0 then
    local closeTrackers = {}
    for _, entry in ipairs(pending) do
      local tracker = { done = false, token = {} }
      closeTrackers[#closeTrackers + 1] = tracker
      task.fork(function()
        pcall(closePendingPrompt, entry, "Action rejected: the Lark channel stopped")
        tracker.done = true
        task.multi_wakeup(tracker.token)
      end)
    end
    waitTrackersWithBudget(closeTrackers, C.DISCONNECT_CLOSE_BUDGET_MS)
  end

  local remainingCardTrackers = {}
  for tracker in pairs(activeCardTasks) do
    remainingCardTrackers[#remainingCardTrackers + 1] = tracker
  end
  if #remainingCardTrackers > 0 then
    waitTrackersWithBudget(remainingCardTrackers, 2000)
  end

  local ws = wsHandle
  wsHandle = nil
  if ws then
    pcall(ws.close, ws, 1000, "disconnect")
  end

  local prevEmit = emitFn
  emitFn = nil
  resetRuntimeState()

  if prevEmit then
    prevEmit({ type = "disconnected", timestampMs = wallNowMs() })
  end
end

return {
  connect = connect,
  send = send,
  downloadAttachment = downloadAttachment,
  disconnect = disconnect,
  onTurnEvent = onTurnEvent,
  promptInteraction = promptInteraction,
  cancelInteraction = cancelInteraction,
  resolveDM = resolveDM,
  conversationKey = conversationKey,
}
