-- Helpers that the checker and the generators of zidl share.
local U = {}

U.LINE = 64    -- bytes in a cache line
U.PAGE = 4096  -- zec_direct's kPageSize: a sealed channel's buffers are whole pages
U.LEVELS = { "QM", "A", "B", "C", "D" }

-- A table's keys in a fixed order. Lua does not keep one, and the output must not change from run to run.
function U.keys(t)
  local ks = {}
  for k in next, t do ks[#ks + 1] = k end
  table.sort(ks, function(a, b)
    if type(a) ~= type(b) then return type(a) < type(b) end
    return a < b
  end)
  return ks
end

function U.each(t)
  local ks, i = U.keys(t), 0
  return function()
    i = i + 1
    if ks[i] ~= nil then return ks[i], t[ks[i]] end
  end
end

function U.count(t)
  local n = 0
  for _ in next, t do n = n + 1 end
  return n
end

function U.up(x, a) return (x + a - 1) // a * a end

function U.level(name)
  for i, l in ipairs(U.LEVELS) do
    if l == name then return i end
  end
end

-- A whole number of at least `least` (1 by default), or nil.
function U.whole(v, least)
  if math.type(v) == "integer" and v >= (least or 1) then return v end
end

function U.fnv1a64(s)
  local h = 0xcbf29ce484222325 -- wraps to a 64-bit integer, as the multiplications do
  for i = 1, #s do
    h = (h ~ s:byte(i)) * 0x100000001b3
  end
  return h
end

function U.hex(h) return string.format("%016x", h) end

local function is_list(t)
  local n = 0
  for k in next, t do
    if math.type(k) ~= "integer" then return false end
    n = n + 1
  end
  return n == #t
end

-- A text that is the same for equal values, for hashing: sorted keys, integers apart from floats.
function U.canon(v)
  local t = type(v)
  if t == "table" then
    local parts = {}
    if next(v) ~= nil and is_list(v) then
      for i = 1, #v do parts[i] = U.canon(v[i]) end
      return "[" .. table.concat(parts, ",") .. "]"
    end
    for k, x in U.each(v) do parts[#parts + 1] = U.canon(k) .. ":" .. U.canon(x) end
    return "{" .. table.concat(parts, ",") .. "}"
  elseif t == "string" then
    return string.format("%q", v)
  elseif t == "number" and math.type(v) == "float" then
    return string.format("%.17g", v)
  end
  return tostring(v)
end

-- 1982976 -> "1 982 976"
function U.g(n)
  local s = tostring(math.tointeger(n) or n)
  local sign, digits = s:match("^(-?)(%d+)$")
  if not digits then return s end
  return sign .. digits:reverse():gsub("(%d%d%d)", "%1 "):reverse():gsub("^ ", "")
end

function U.mb(n)
  if n >= 100000 then return string.format("%.1f MB", n / 1e6) end
  return U.g(n) .. " B"
end

function U.pct(x) return string.format("%.0f%%", x * 100) end

-- A number as a person writes it: 300, 0.001, 1e-05.
function U.num(x)
  if math.type(x) == "float" then return string.format("%g", x) end
  return tostring(x)
end

function U.hz(rate) return tonumber((tostring(rate):gsub("Hz$", ""))) end

function U.rate_ok(rate) return type(rate) == "string" and rate:match("^%d+%.?%d*Hz$") ~= nil end

-- "150ms" -> 150000000 (ns), or nil when it is not a duration.
function U.duration_ns(text)
  if type(text) ~= "string" then return nil end
  local n, unit = text:match("^(%d+%.?%d*)(%a+)$")
  local scale = ({ s = 1e9, ms = 1e6, us = 1e3, ns = 1 })[unit or ""]
  if not n or not scale then return nil end
  return math.tointeger(tonumber(n) * scale) or math.floor(tonumber(n) * scale + 0.5)
end

-- "lidar_driver/front/points" -> "LidarDriverFrontPoints": every run of letters and digits, capitalised.
function U.camel(name)
  local out = {}
  for part in tostring(name):gmatch("%w+") do out[#out + 1] = part:sub(1, 1):upper() .. part:sub(2):lower() end
  return table.concat(out)
end

-- The zec_direct topic that carries a channel: every run of other characters becomes "/".
function U.topic_name(name)
  local segs = {}
  for seg in tostring(name):lower():gmatch("[a-z0-9_]+") do segs[#segs + 1] = seg end
  return "/" .. table.concat(segs, "/"), segs
end

-- Why a topic name breaks zec_direct's rules (config/topic_name.hpp), or nil.
function U.topic_rule(topic, segs)
  if #segs < 2 then return "has fewer than 2 parts" end
  if #segs > 8 then return "has more than 8 parts" end
  if #topic > 95 then return "is longer than 95 characters" end
  if segs[1] == "zc" then return "starts with /zc/, which belongs to the library" end
  for _, s in ipairs(segs) do
    if not s:match("^[a-z]") then return "has a part that does not start with a letter: " .. s end
    if #s > 32 then return "has a part longer than 32 characters: " .. s end
  end
end

-- Edits from a to b, a swap of two neighbours counting as one.
function U.distance(a, b)
  local d = {}
  for i = 0, #a do d[i] = { [0] = i } end
  for j = 0, #b do d[0][j] = j end
  for i = 1, #a do
    for j = 1, #b do
      local cost = a:sub(i, i) == b:sub(j, j) and 0 or 1
      d[i][j] = math.min(d[i - 1][j] + 1, d[i][j - 1] + 1, d[i - 1][j - 1] + cost)
      if i > 1 and j > 1 and a:sub(i, i) == b:sub(j - 1, j - 1) and a:sub(i - 1, i - 1) == b:sub(j, j) then
        d[i][j] = math.min(d[i][j], d[i - 2][j - 2] + 1)
      end
    end
  end
  return d[#a][#b]
end

-- The candidate that `word` was probably meant to be, or nil.
function U.near(word, candidates)
  local best, score = nil, 0.6
  word = tostring(word)
  for _, c in ipairs(candidates) do
    local s = 1 - U.distance(word, c) / math.max(#word, #c, 1)
    if s >= score and (best == nil or s > score) then best, score = c, s end
  end
  return best
end

function U.hint(word, candidates)
  local n = U.near(word, candidates)
  return n and string.format(" (did you mean %s?)", n) or ""
end

-- A path the subscriber reads covers a field when it names it or one of its parents.
function U.covers(path, leaf)
  return path == "*" or leaf == path or leaf:sub(1, #path + 1) == path .. "." or leaf:sub(1, #path + 2) == path .. "[]"
end

function U.join(list, sep) return table.concat(list, sep or ", ") end

-- Names that cannot become a C++ name: the keywords, and the namespaces of the standard library and of zc.
local RESERVED = {}
for word in ([[alignas alignof and and_eq asm auto bitand bitor bool break case catch char char8_t char16_t
  char32_t class compl concept const consteval constexpr constinit const_cast continue co_await co_return
  co_yield decltype default delete do double dynamic_cast else enum explicit export extern false float for
  friend goto if inline int long mutable namespace new noexcept not not_eq nullptr operator or or_eq private
  protected public register reinterpret_cast requires return short signed sizeof static static_assert
  static_cast struct switch template this thread_local throw true try typedef typeid typename union unsigned
  using virtual void volatile wchar_t while xor xor_eq std zc]]):gmatch("%S+") do
  RESERVED[word] = true
end

-- Why `name` cannot be a C++ name, or nil.
function U.cxx_name_rule(name)
  if type(name) ~= "string" or not name:match("^[%a_][%w_]*$") then return "is not a C++ name: letters, digits and _" end
  if name:match("^_") or name:match("__") then return "starts with _ or holds __, which C++ reserves" end
  if RESERVED[name] then return "is reserved in C++" end
end

function U.map(list, f)
  local out = {}
  for i, x in ipairs(list) do out[i] = f(x) end
  return out
end

return U
