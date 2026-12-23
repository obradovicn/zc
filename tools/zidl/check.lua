-- The checker of zidl: checks every declaration and how each deployment puts them together, names the
-- line to change, and derives every number that the reports and the generated code use.
local U = require "util"

local C = {}

local ENC = { -- name: bytes, family, bits of precision
  u8 = { 1, "uint", 8 }, u16 = { 2, "uint", 16 }, u32 = { 4, "uint", 32 }, u64 = { 8, "uint", 64 },
  i8 = { 1, "int", 8 }, i16 = { 2, "int", 16 }, i32 = { 4, "int", 32 }, i64 = { 8, "int", 64 },
  f32 = { 4, "float", 24 }, f64 = { 8, "float", 53 }, unorm8 = { 1, "unorm", 8 }, unorm16 = { 2, "unorm", 16 },
  bool = { 1, "bool", 8 },
}
local LIMITS = {
  u8 = { 0, 255 }, u16 = { 0, 65535 }, u32 = { 0, 4294967295 }, u64 = { 0, math.maxinteger },
  i8 = { -128, 127 }, i16 = { -32768, 32767 }, i32 = { -2147483648, 2147483647 },
  i64 = { math.mininteger, math.maxinteger },
}
C.ENC, C.LIMITS = ENC, LIMITS

-- What each kind of transport carries, and its options. Only zec_direct has generated code today; the
-- others are placeholders: zidl checks what they carry, and generates nothing that sends it.
local KINDS = {
  zec_direct = { options = { seal = true } }, -- a fixed layout: plain C or a representation of the model
  someip = { carries = { someip = true }, options = {} },
  grpc = { carries = { protobuf = true }, options = { to = true } },
  udp = { carries = { protobuf = true, someip = true }, options = { to = true } },
}
C.KINDS = KINDS

local OPTIONS = {
  transport = { kind = true, seal = true, to = true },
  publisher = { channel = true, working = true, rate = true },
  subscriber = { channel = true, delivery = true, hold = true, backlog = true, wake = true, read = true,
                 validation = true, snapshot = true },
  validation = { max_age = true, range = true, crc = true },
  channel = { model = true, repr = true, transport = true, history = true, crc = true, slots = true, grant = true,
              working = true, overcommit = true, pool = true },
  process = { integrity = true, uid = true },
}
local ADDED = { node = true, name = true, at = true, app = true, role = true } -- what the front end adds
local SHARED_ONLY = { "history", "crc", "slots", "grant", "working", "overcommit", "pool" } -- zec_direct channels

local S = {}
S.__index = S

local function is_model(v) return type(v) == "table" and v.node == "model" end
C.is_model = is_model

local function short(name) return (tostring(name):match("([^.]+)$")) end
C.short = short

function S:error(at, msg)
  local m = tostring(at or "?") .. ": " .. msg
  if not self.seen[m] then
    self.seen[m] = true
    self.errors[#self.errors + 1] = m
  end
end

-- A finding that repeats in several deployments is reported once: "{in}" becomes "in l2, l3 and two_apps".
function S:error_in(at, dname, msg)
  local key = tostring(at) .. "\0" .. msg
  local g = self.grouped[key]
  if not g then
    g = { at = at, msg = msg, names = {} }
    self.grouped[key] = g
  end
  g.names[#g.names + 1] = dname
end

function S:flush_grouped()
  for _, g in U.each(self.grouped) do
    table.sort(g.names)
    local list = #g.names == 1 and g.names[1] or (U.join({ table.unpack(g.names, 1, #g.names - 1) }) .. " and " .. g.names[#g.names])
    self:error(g.at, (g.msg:gsub("{in}", "in " .. list)))
  end
  self.grouped = {}
end

function S:unknown(at, what, t, allowed)
  for k in U.each(t) do
    if not allowed[k] and not ADDED[k] then
      self:error(at, string.format("%s has no option '%s'%s", what, tostring(k), U.hint(k, U.keys(allowed))))
    end
  end
end

function S:whole(at, what, v, least)
  if U.whole(v, least) then return true end
  self:error(at, string.format("%s is a whole number of at least %d, not %s", what, least or 1, tostring(v)))
end

-- A name that becomes a C++ name.
function S:cxx_name(at, what, name)
  local why = U.cxx_name_rule(name)
  if why then self:error(at, string.format("%s %s %s", what, tostring(name), why)) end
  return why == nil
end

-- ------------------------------------------------------------------ models

-- {path, value, leaf}, in name order; a list of models adds "[]" to the path.
function S:paths(m, prefix)
  prefix = prefix or ""
  local out = {}
  for name, v in U.each(m.fields) do
    local p = prefix .. name
    if is_model(v) then
      out[#out + 1] = { p, v, false }
      for _, x in ipairs(self:paths(v, p .. ".")) do out[#out + 1] = x end
    elseif type(v) == "table" and v.kind == "list" and is_model(v.of) then
      out[#out + 1] = { p, v, false }
      for _, x in ipairs(self:paths(v.of, p .. "[].")) do out[#out + 1] = x end
    else
      out[#out + 1] = { p, v, true }
    end
  end
  return out
end

function S:leaves(m)
  local t = {}
  for _, x in ipairs(self:paths(m)) do
    if x[3] then t[x[1]] = x[2] end
  end
  return t
end

-- The fields that hold a time: max_age compares the one a model has with the clock.
function S:time_fields(m)
  local out = {}
  for p, v in U.each(self:leaves(m)) do
    if v.kind == "time" or (v.kind == "optional" and v.of.kind == "time") then out[#out + 1] = p end
  end
  return out
end

function S:check_kind(owner, path, v)
  if is_model(v) then return true end
  local what = owner.name .. "." .. path
  if type(v) ~= "table" or v.node ~= "kind" then
    self:error(owner.at, string.format("%s is not a kind: integer {...}, real {...}, a model, ...", what))
    return false
  end
  local at, k = v.def or v.at, v.kind
  local function fail(msg) self:error(at, what .. ": " .. msg) return false end
  if k == "integer" or k == "real" then
    local r = v.range
    if type(r) ~= "table" or type(r[1]) ~= "number" or type(r[2]) ~= "number" or r[1] > r[2] then
      return fail("a " .. k .. " needs range = {low, high}")
    end
    if k == "integer" and (math.type(r[1]) ~= "integer" or math.type(r[2]) ~= "integer") then
      return fail("an integer's range holds whole numbers")
    end
    if v.precision ~= nil and (type(v.precision) ~= "number" or v.precision <= 0) then
      return fail("precision is a positive number")
    end
  elseif k == "time" then
    if type(v.resolution) ~= "string" or type(v.clock) ~= "string" then
      return fail('a time needs resolution = "1ns" and clock = "<name>"')
    end
  elseif k == "text" then
    if not U.whole(v.max) then return fail("a text needs max = <a whole number>") end
    if v.charset ~= nil and v.charset ~= "ascii" and v.charset ~= "utf8" then
      return fail('charset is "ascii" or "utf8"')
    end
  elseif k == "enum" then
    local codes = {}
    if type(v.values) ~= "table" or next(v.values) == nil then return fail("an enum needs { name = code, ... }") end
    for name, code in U.each(v.values) do
      if not U.whole(code, 0) then return fail(string.format("%s = %s is not a code: whole numbers from 0", name, tostring(code))) end
      if codes[code] then return fail(string.format("%s and %s share the code %d", codes[code], name, code)) end
      if U.cxx_name_rule(name) then return fail(string.format("the value %s %s", name, U.cxx_name_rule(name))) end
      codes[code] = name
    end
  elseif k == "list" then
    if not U.whole(v.max) then return fail("a list needs max = <a whole number>") end
    if v.max > 0xFFFFFFFF then return fail("a list holds at most 4294967295 items") end
    local x = v.of
    if type(x) == "table" and (x.kind == "list" or x.kind == "map" or x.kind == "optional") then
      return fail("a list holds scalars, texts or models: a model can hold the inner list")
    end
    return self:check_kind(owner, path .. "[]", v.of)
  elseif k == "map" then
    if not U.whole(v.max) then return fail("a map needs max = <a whole number>") end
    for _, part in ipairs { "key", "value" } do
      local x = v[part]
      if is_model(x) or type(x) ~= "table" or x.kind == "list" or x.kind == "map" or x.kind == "optional"
        or x.kind == "text" then
        return fail(string.format("a map's %s is an integer, a real, a time, a bool or an enum", part))
      end
    end
    return self:check_kind(owner, path .. ".key", v.key) and self:check_kind(owner, path .. ".value", v.value)
  elseif k == "optional" then
    local x = v.of
    if type(x) == "table" and (x.kind == "optional" or x.kind == "list" or x.kind == "map") then
      return fail("an optional holds a scalar, a text or a model: a list or a map can be empty instead")
    end
    return self:check_kind(owner, path, v.of)
  end
  return true
end

function S:check_model(m)
  local ok = true
  for part in m.name:gmatch("[^.]+") do ok = self:cxx_name(m.at, "the name", part) and ok end
  for name, v in U.each(m.fields or {}) do
    ok = self:cxx_name(m.at, m.name .. ": the field", name) and ok
    ok = self:check_kind(m, name, v) and ok
  end
  return ok
end

local function strip(v)
  if is_model(v) then return { model = v.name, fields = strip(v.fields) } end
  if type(v) ~= "table" then return v end
  local t = {}
  for k, x in pairs(v) do
    if k ~= "at" and k ~= "def" and k ~= "node" then t[k] = strip(x) end
  end
  return t
end

-- What two parties must agree on to convert: fields, kinds, units and limits.
function S:type_id(m) return U.fnv1a64(U.canon(strip(m))) end

-- ------------------------------------------------------------------ the plain C representation

-- The C type of a scalar kind: the smallest that meets the model.
function S:c_scalar(v)
  local k = v.kind
  if k == "integer" then
    local lo, hi = v.range[1], v.range[2]
    for _, n in ipairs(lo >= 0 and { "u8", "u16", "u32", "u64" } or { "i8", "i16", "i32", "i64" }) do
      if LIMITS[n][1] <= lo and hi <= LIMITS[n][2] then return n end
    end
  elseif k == "real" then
    local m = math.max(math.abs(v.range[1]), math.abs(v.range[2]))
    local step = m > 0 and 2.0 ^ (math.floor(math.log(m, 2)) - 23) or 0
    return (v.precision and step <= v.precision) and "f32" or "f64"
  elseif k == "time" then
    return "u64"
  elseif k == "bool" then
    return "bool"
  elseif k == "enum" then
    local top = 0
    for _, code in pairs(v.values) do top = math.max(top, code) end
    for _, n in ipairs { "u8", "u16", "u32" } do
      if top <= LIMITS[n][2] then return n end
    end
  end
end

-- A struct with the fields in name order, each aligned to its size. A list and a map hold a count and
-- room for their maximum, a text a length and its characters, an optional a flag and the value.
function S:c_layout(v)
  if is_model(v) then
    self.c_cache = self.c_cache or {}
    if self.c_cache[v] then return self.c_cache[v] end
    local members, off, align = {}, 0, 1
    for name, f in U.each(v.fields) do
      local l = self:c_layout(f)
      off = U.up(off, l.align)
      members[#members + 1] = { name = name, offset = off, layout = l, value = f }
      off = off + l.size
      align = math.max(align, l.align)
    end
    local l = { what = "struct", model = v, members = members, size = U.up(math.max(off, 1), align), align = align }
    self.c_cache[v] = l
    return l
  end
  local k = v.kind
  if k == "optional" then
    local of = self:c_layout(v.of)
    local at = U.up(1, of.align)
    return { what = "optional", of = of, value_at = at, size = U.up(at + of.size, of.align), align = of.align }
  elseif k == "list" then
    local of = self:c_layout(v.of)
    local align = math.max(4, of.align)
    local at = U.up(4, of.align)
    return { what = "list", of = of, max = v.max, items_at = at, size = U.up(at + v.max * of.size, align), align = align }
  elseif k == "text" then
    return { what = "text", max = v.max, size = U.up(4 + v.max, 4), align = 4 }
  elseif k == "map" then
    local key, value = self:c_layout(v.key), self:c_layout(v.value)
    local ealign = math.max(key.align, value.align)
    local vat = U.up(key.size, value.align)
    local entry = U.up(vat + value.size, ealign)
    local align = math.max(4, ealign)
    local at = U.up(4, ealign)
    return { what = "map", key = key, value = value, max = v.max, value_at = vat, entry = entry, entries_at = at,
             size = U.up(at + v.max * entry, align), align = align }
  end
  local t = self:c_scalar(v)
  return { what = "scalar", scalar = t, size = ENC[t][1], align = ENC[t][1] }
end

local function c_shape(l)
  if l.what == "struct" then
    local m = {}
    for _, x in ipairs(l.members) do m[#m + 1] = { x.name, x.offset, c_shape(x.layout) } end
    return { l.model.name, l.size, m }
  elseif l.what == "scalar" then
    return l.scalar
  end
  return { l.what, l.size, l.of and c_shape(l.of) or "", l.key and c_shape(l.key) or "", l.value and c_shape(l.value) or "" }
end

-- ------------------------------------------------------------------ representations that the performance team writes

function S:encodings(r)
  local out = {}
  for name, v in U.each(r.fields or {}) do
    if type(v) == "table" and v.node == "layout" and v.layout == "columns" then
      local function walk(d, prefix)
        for k, x in U.each(d) do
          if type(x) == "table" and x.node == "encoding" then out[prefix .. k] = x else walk(x, prefix .. k .. ".") end
        end
      end
      walk(v.fields or {}, name .. "[].")
    else
      out[name] = v
    end
  end
  return out
end

function S:check_encoding(path, kind, e)
  local at, model_at = e.at or "?", kind.def or kind.at or "?"
  local function want(ok, msg)
    if not ok then self:error(at, string.format("%s: %s (model: %s)", path, msg, model_at)) end
  end
  local k = kind.kind
  if k == "optional" then
    local fam = (ENC[e.encoding or ""] or {})[2]
    want(e.absent ~= nil, "optional, but the encoding does not say how absence is stored")
    want(e.absent == nil or e.absent == "nan", 'absent = "nan" is how an encoding stores absence')
    want(e.absent ~= "nan" or fam == "float", "only a floating-point encoding can store absence as NaN")
    kind = kind.of
    k, model_at = kind.kind, kind.def or kind.at or model_at
  end
  if e.node == "layout" then
    if e.layout == "sorted_columns" and k == "map" then
      want((e.capacity or 0) >= kind.max, string.format("capacity %s is below the model's maximum %d", tostring(e.capacity), kind.max))
      self:check_encoding(path .. ".key", kind.key, e.key)
      self:check_encoding(path .. ".value", kind.value, e.value)
    else
      want(false, string.format("a %s layout cannot hold a %s", e.layout, k))
    end
    return
  end
  local name = e.encoding
  local _, family, bits = table.unpack(ENC[name] or { 0, nil, 0 })
  if k == "integer" then
    local lo, hi = kind.range[1], kind.range[2]
    if LIMITS[name] then
      local emin, emax = LIMITS[name][1], LIMITS[name][2]
      want(emin <= lo and hi <= emax, string.format("%s holds %d..%d; the model allows %d..%d", name, emin, emax, lo, hi))
    else
      want(false, name .. " cannot hold an integer")
    end
  elseif k == "real" then
    local lo, hi, prec = kind.range[1], kind.range[2], kind.precision
    if family == "float" then
      local m = math.max(math.abs(lo), math.abs(hi))
      local step = m > 0 and 2.0 ^ (math.floor(math.log(m, 2)) - (bits - 1)) or 0
      want(prec == nil or step <= prec, string.format("%s has a step of %.2g at %s; the model requires a precision of %s",
        name, step, U.num(m), U.num(prec or 0)))
    elseif family == "unorm" then
      local step = 1 / (2 ^ bits - 1)
      want(lo >= 0 and hi <= 1, string.format("%s holds 0..1; the model allows %s..%s", name, U.num(lo), U.num(hi)))
      want(prec ~= nil and step <= prec, string.format("%s has a step of %.2g; the model requires a precision of %s",
        name, step, U.num(prec or 0)))
    else
      want(false, name .. " cannot hold a real without a scale")
    end
  elseif k == "bool" then
    want(name == "bit" or name == "u8", name .. " cannot hold a bool")
  elseif k == "time" then
    want(name == "u64", name .. " cannot hold a time stamp")
  elseif k == "enum" then
    local top = 0
    for _, code in pairs(kind.values) do top = math.max(top, code) end
    want(family == "uint" and top <= LIMITS[name][2], string.format("%s cannot hold the code %d", name, top))
  elseif k == "text" then
    want(name == "inline_text" and (e.capacity or 0) >= kind.max,
      string.format("capacity %s is below the model's maximum %d", tostring(e.capacity), kind.max))
    want(name ~= "inline_text" or (e.capacity or 0) <= 255, "an inline_text holds at most 255 characters")
  else
    want(false, string.format("%s cannot hold a %s", tostring(name), k))
  end
end

-- The name of a column's accessor: "position.x" -> position_x.
function C.column_name(col) return (col:gsub("%.", "_")) end

function S:check_repr(r)
  local m = self.models[r.model]
  if not m then
    local names = U.keys(self.models)
    self:error(r.at, string.format("representation %s: no model is called %s%s", r.name, r.model, U.hint(r.model, names)))
    return
  end
  r.of = m
  local model, enc = self:leaves(m), self:encodings(r)
  local tops = {}
  for _, x in ipairs(self:paths(m)) do tops[x[1]] = x[2] end
  for p, e in U.each(enc) do
    if not model[p] then self:error(e.at or r.at, string.format("%s encodes %s, which %s does not have", r.name, p, m.name)) end
  end
  for p, kind in U.each(model) do
    if enc[p] then self:check_encoding(p, kind, enc[p]) else self:error(r.at, string.format("%s: %s has no encoding", r.name, p)) end
  end
  local members = {}
  for name, v in U.each(r.fields or {}) do
    local k = tops[name]
    local id = C.column_name(name) -- the view's member: a field of a nested model, origin.x, becomes origin_x()
    if members[id] then
      self:error(r.at, string.format("%s: the fields %s and %s both become %s()", r.name, members[id], name, id))
    end
    members[id] = name
    if type(v) == "table" and v.node == "encoding" and v.encoding == "bit" then
      self:error(v.at or r.at, string.format("%s: bit packs the elements of a column; a field of its own takes u8", name))
    end
    if type(v) == "table" and v.node == "layout" and v.layout ~= "sorted_columns" and k and (v.capacity or 0) < k.max then
      self:error(v.at, string.format("%s: capacity %s is below the model's maximum %d (%s)", name, tostring(v.capacity),
        k.max, k.def or k.at))
    end
    if type(v) == "table" and v.node == "layout" and v.layout == "columns" then
      local names = { size = "size()", resize = "resize()" }
      for _, col in ipairs(v.order or {}) do
        local n = C.column_name(col)
        if names[n] then self:error(v.at, string.format("%s: the columns %s and %s both become %s()", name, names[n], col, n)) end
        names[n] = col
      end
    end
  end
  local seen, once = {}, true
  for _, group in ipairs { r.hot or {}, r.cold or {} } do
    for _, n in ipairs(group) do
      once = once and not seen[n] and r.fields[n] ~= nil
      seen[n] = true
    end
  end
  for n in pairs(r.fields or {}) do once = once and seen[n] ~= nil end
  if not once then self:error(r.at, r.name .. ": hot and cold together must name every field once") end
end

-- Bits of one element of a column.
local function element_bits(encoding) return encoding == "bit" and 1 or ENC[encoding][1] * 8 end
C.element_bits = element_bits

-- Columns: (header fields, header bytes, columns, buffer bytes). The header holds the scalar fields, a
-- text's length and characters, and the count of a list or a map; each column starts on a cache line.
function S:columns_layout(r)
  if r.layout_cache then return table.unpack(r.layout_cache) end
  local header, regions, off, count_at = {}, {}, 0, {}
  for group_no, group in ipairs { r.hot or {}, r.cold or {} } do
    if group_no == 2 then off = U.up(off, U.LINE) end -- the cold group starts on a cache line of its own
    for _, name in ipairs(group) do
      local v = r.fields[name]
      local size, align, detail
      if v.node == "encoding" then
        local bytes = (ENC[v.encoding] or { 1 })[1] -- an encoding a field cannot have is a finding already
        if v.encoding == "inline_text" then size, align = 1 + (v.capacity or 0), 1 else size, align = bytes, bytes end
        detail = v.encoding .. (v.capacity and ("(" .. v.capacity .. ")") or "")
      else
        size, align, detail = 4, 4, "count"
      end
      off = U.up(off, align)
      header[#header + 1] = { name, off, size, detail, group_no == 1 }
      count_at[name] = off
      off = off + size
    end
  end
  local header_end = U.up(off, U.LINE)
  off = header_end
  local order = {}
  for _, n in ipairs(r.hot or {}) do order[#order + 1] = n end
  for _, n in ipairs(r.cold or {}) do order[#order + 1] = n end
  for _, name in ipairs(order) do
    local v = r.fields[name]
    if v.node == "layout" then
      local parts = {}
      if v.layout == "columns" then
        for _, c in ipairs(v.order) do
          local x = v.fields
          for part in c:gmatch("[^.]+") do x = x[part] end
          parts[#parts + 1] = { name .. "[]." .. c, x.encoding, c }
        end
      else
        parts = { { name .. ".key", v.key.encoding, "key" }, { name .. ".value", v.value.encoding, "value" } }
      end
      for _, p in ipairs(parts) do
        local size = -(-v.capacity * element_bits(p[2]) // 8)
        off = U.up(off, U.LINE)
        regions[#regions + 1] = { p[1], off, size, p[2], field = name, column = p[3], count_at = count_at[name],
                                  capacity = v.capacity, bits = element_bits(p[2]) }
        off = off + size
      end
    end
  end
  r.layout_cache = { header, header_end, regions, U.up(off, U.LINE) }
  return table.unpack(r.layout_cache)
end

-- What zero-copy partners must agree on: the type id and the layout.
function S:layout_id(m, repr)
  local shape
  if repr.custom then
    local header, header_end, regions, total = self:columns_layout(repr.custom)
    local cols = U.map(regions, function(g) return { g[1], g[2], g[3], g[4] } end)
    shape = { header, header_end, cols, total }
  else
    shape = c_shape(self:c_layout(m))
  end
  return U.fnv1a64(U.hex(self:type_id(m)) .. U.canon(shape))
end

-- ------------------------------------------------------------------ transports

function S:check_transport(t)
  self:unknown(t.at, "transport " .. t.name, t, OPTIONS.transport)
  local kind = KINDS[t.kind]
  if not kind then
    self:error(t.at, string.format("transport %s: kind is one of %s, not %s%s", t.name, U.join(U.keys(KINDS)),
      tostring(t.kind), U.hint(t.kind, U.keys(KINDS))))
    return
  end
  for k in U.each(t) do
    if OPTIONS.transport[k] and k ~= "kind" and not kind.options[k] then
      self:error(t.at, string.format("transport %s: %s is not an option of %s", t.name, k, t.kind))
    end
  end
  if t.seal ~= nil and type(t.seal) ~= "boolean" then self:error(t.at, string.format("transport %s: seal is true or false", t.name)) end
  if t.to ~= nil and type(t.to) ~= "string" then self:error(t.at, string.format('transport %s: to is an address, "host:port"', t.name)) end
end

-- ------------------------------------------------------------------ channels

function S:find_model(ref)
  if is_model(ref) then return ref end
  if type(ref) ~= "string" then return nil end
  if self.models[ref] then return self.models[ref] end
  local hit
  for name, m in U.each(self.models) do
    if name:sub(-#ref - 1) == "." .. ref then
      if hit then return nil end
      hit = m
    end
  end
  return hit
end

-- A channel as a deployment declares it: its model, representation and transport, resolved and checked.
function S:channel(cn, dname)
  local name = cn.name
  local what = "channel " .. name
  self:unknown(cn.at, what, cn, OPTIONS.channel)
  local m = self:find_model(cn.model)
  if not m then
    local names = {}
    for n in U.each(self.models) do names[#names + 1] = n; names[#names + 1] = short(n) end
    self:error(cn.at, string.format("%s: no model is called %s%s", what, tostring(cn.model), U.hint(cn.model, names)))
  end
  local t = self.transports[cn.transport]
  if not t then
    self:error(cn.at, string.format("%s: no transport is called %s%s", what, tostring(cn.transport),
      U.hint(cn.transport, U.keys(self.transports))))
  end
  if m then
    local seen = self.carried[name]
    if seen and seen.model ~= m then
      self:error(cn.at, string.format("%s carries %s here and %s in %s: a channel carries one model", what, m.name,
        seen.model.name, seen.dname))
    end
    self.carried[name] = seen or { model = m, dname = dname }
  end
  if not m or not t or not KINDS[t.kind] then return nil end
  local rname = cn.repr == nil and "c" or cn.repr
  local repr
  if rname == "c" or rname == "protobuf" or rname == "someip" then
    repr = { name = rname }
  else
    local r = self.reprs[m.name .. "." .. tostring(rname)]
    if not r then
      local names = { "c", "protobuf", "someip" }
      for _, x in U.each(self.reprs) do if x.model == m.name then names[#names + 1] = x.short end end
      self:error(cn.at, string.format("%s: %s has no representation called %s%s; every model has c, protobuf and someip",
        what, short(m.name), tostring(rname), U.hint(rname, names)))
      return nil
    end
    repr = { name = rname, custom = r }
  end
  local zero_copy = t.kind == "zec_direct"
  if zero_copy and not (repr.name == "c" or repr.custom) then
    self:error(cn.at, string.format("%s: %s (zec_direct) shares a fixed layout, plain C or a representation of %s, not %s",
      what, t.name, short(m.name), repr.name))
    return nil
  elseif not zero_copy and not KINDS[t.kind].carries[repr.name] then
    self:error(cn.at, string.format("%s: %s (%s) carries %s, not %s", what, t.name, t.kind,
      U.join(U.keys(KINDS[t.kind].carries), " or "), repr.name))
    return nil
  end
  if not zero_copy then
    for _, k in ipairs(SHARED_ONLY) do
      if cn[k] ~= nil then
        self:error(cn.at, string.format("%s: %s is an option of zec_direct channels; %s (%s) is a placeholder", what, k,
          t.name, t.kind))
      end
    end
  end
  if cn.crc ~= nil and type(cn.crc) ~= "boolean" then self:error(cn.at, what .. ": crc is true or false") end
  if cn.history ~= nil then self:whole(cn.at, what .. ": history", cn.history, 0) end
  local c = { name = name, node = cn, model = m, repr = repr, transport = t, kind = t.kind, zero_copy = zero_copy,
              ident = U.camel(name), crc = cn.crc == true, history = U.whole(cn.history, 0) or 0, writers = {},
              readers = {}, subs = {} }
  if not c.ident:match("^%a") then
    self:error(cn.at, string.format("%s: its C++ name, %s, must start with a letter", what, c.ident))
  end
  if zero_copy then
    local topic, segs = U.topic_name(name)
    local why = U.topic_rule(topic, segs)
    if why then self:error(cn.at, string.format("%s: on zec_direct it is the topic %s, which %s", what, topic, why)) end
    c.topic = topic
  end
  return c
end

-- ------------------------------------------------------------------ publishers and subscribers

function C.channels_of(e)
  if type(e.channel) == "string" then return { e.channel } end
  if e.role == "publisher" and type(e.channel) == "table" then
    local out = {}
    for _, x in ipairs(e.channel) do
      if type(x) == "string" then out[#out + 1] = x end
    end
    return out
  end
  return {}
end

function S:check_end(e)
  local role, name = e.role, e.name
  local what = role .. " " .. name
  self:unknown(e.at, what, e, OPTIONS[role])
  if self:cxx_name(e.at, role, name) and U.camel(name) == "Io" then
    self:error(e.at, string.format("%s %s: its view would be called Io, as the class of its app", role, name))
  end
  local list = C.channels_of(e)
  if role == "publisher" and (#list == 0 or (type(e.channel) == "table" and #list ~= U.count(e.channel))) then
    self:error(e.at, what .. ": channel is the name of a channel, or a list of names")
  elseif role == "subscriber" and type(e.channel) ~= "string" then
    self:error(e.at, what .. ": channel is the name of one channel")
  end
  local models = {}
  for _, cname in ipairs(list) do
    local carried = self.carried[cname]
    if not carried then
      self:error(e.at, string.format("%s: no deployment declares a channel called %s%s", what, cname,
        U.hint(cname, U.keys(self.carried))))
    else
      models[carried.model.name] = models[carried.model.name] or cname
    end
  end
  if U.count(models) > 1 then
    local parts = {}
    for mname, cname in U.each(models) do parts[#parts + 1] = string.format("%s on %s", short(mname), cname) end
    self:error(e.at, string.format("%s writes one sample, and its channels carry %s", what, U.join(parts, " and ")))
  end
  for _, k in ipairs { "working", "hold", "backlog" } do
    if e[k] ~= nil then self:whole(e.at, what .. ": " .. k, e[k]) end
  end
  if e.rate ~= nil and not U.rate_ok(e.rate) then
    self:error(e.at, string.format('%s: a rate is written like "10Hz", not %s', what, tostring(e.rate)))
  end
  if role ~= "subscriber" then return end
  if e.delivery ~= nil and e.delivery ~= "latest" and e.delivery ~= "queue" then
    self:error(e.at, what .. ': delivery is "latest" or "queue"')
  end
  if e.backlog ~= nil and e.delivery ~= "queue" then self:error(e.at, what .. ': backlog needs delivery = "queue"') end
  for _, k in ipairs { "wake", "snapshot" } do
    if e[k] ~= nil and type(e[k]) ~= "boolean" then self:error(e.at, string.format("%s: %s is true or false", what, k)) end
  end
  local v = e.validation
  if v ~= nil then
    if type(v) ~= "table" then
      self:error(e.at, what .. ": validation is a table: { max_age = ..., range = ..., crc = ... }")
      v = nil
    else
      self:unknown(e.at, what .. ": validation", v, OPTIONS.validation)
      if v.max_age ~= nil and not U.duration_ns(v.max_age) then
        self:error(e.at, string.format('%s: max_age is a duration like "150ms", not %s', what, tostring(v.max_age)))
      end
      for _, k in ipairs { "range", "crc" } do
        if v[k] ~= nil and type(v[k]) ~= "boolean" then self:error(e.at, string.format("%s: %s is true or false", what, k)) end
      end
    end
  end
  local carried = self.carried[e.channel]
  if not carried then return end
  local m = carried.model
  if e.read ~= nil then
    if type(e.read) ~= "table" or #e.read == 0 then
      self:error(e.at, what .. ': read is a list of fields, like { "stamp", "points[].valid" }')
    else
      local valid = U.map(self:paths(m), function(x) return x[1] end)
      local known = {}
      for _, p in ipairs(valid) do known[p] = true end
      for _, p in ipairs(e.read) do
        if not known[p] then
          self:error(e.at, string.format('%s reads "%s": %s has no such field%s', name, tostring(p), m.name, U.hint(p, valid)))
        end
      end
    end
  end
  if v and v.max_age ~= nil then
    local times = self:time_fields(m)
    if #times ~= 1 then
      self:error(e.at, string.format("%s: max_age compares a time field with the clock, and %s has %s", what, short(m.name),
        #times == 0 and "none" or (#times .. ": " .. U.join(times))))
    elseif times[1]:find("[]", 1, true) then
      self:error(e.at, string.format("%s: max_age compares one time with the clock, and %s is in a list", what, times[1]))
    end
  end
end

-- ------------------------------------------------------------------ deployments

-- The columns a subscriber reads, and whether `p`, a path it reads, covers a column.
local function reads_region(reads, region)
  local base = region[1]:match("^(.-)%.key$") or region[1]:match("^(.-)%.value$") or region[1]
  for _, p in ipairs(reads) do
    if U.covers(p, region[1]) or U.covers(p, base) then return true end
  end
  return false
end
C.reads_region = reads_region

-- What one subscriber of a channel gets in a deployment, and how it takes a sample: in place, a snapshot of
-- the whole sample, or a partial snapshot of the header and the columns it reads.
function S:slot(c, r)
  local e, p = r.e, r.proc
  local delivery = e.delivery or "latest"
  local hold = U.whole(e.hold) or 1
  local backlog = delivery == "queue" and (U.whole(e.backlog) or 1) or 0
  local level = p.integrity
  local below = c.pub_level ~= nil and U.level(level) > U.level(c.pub_level)
  local v = type(e.validation) == "table" and e.validation or {}
  local snapshot = true -- a message from a network transport is a private copy anyway
  if c.zero_copy then
    if e.snapshot == nil then snapshot = below else snapshot = e.snapshot end
  end
  local s = { process = r.process, uid = p.uid, level = level, sub = e.name, e = e, delivery = delivery, hold = hold,
              backlog = backlog, grant = delivery == "latest" and hold + 1 or hold + backlog, reads = e.read or "*",
              below = below, snapshot = snapshot, stated = e.snapshot ~= nil, wake = e.wake == true,
              max_age = v.max_age, max_age_ns = U.duration_ns(v.max_age), range = v.range == true,
              crc_check = v.crc == true }
  if not snapshot then
    s.take = "in_place"
  elseif c.repr.custom and s.reads ~= "*" and not s.crc_check then
    s.take = "partial" -- a CRC covers the whole sample: checking it needs a whole copy
  else
    s.take = "snapshot"
  end
  -- Subscriber::Options::zero_copy_integrity: a partial snapshot copies through take(), in place.
  s.zero_copy_level = ((below and not snapshot) or s.take == "partial") and c.pub_level or level
  s.snapshot_bytes = 0
  if c.zero_copy and s.take == "snapshot" then
    s.snapshot_bytes = c.raw
  elseif c.zero_copy and s.take == "partial" then
    local _, header_end, regions = self:columns_layout(c.repr.custom)
    s.header_bytes, s.regions, s.snapshot_bytes = header_end, {}, header_end
    for _, g in ipairs(regions) do
      if reads_region(s.reads, g) then
        s.regions[#s.regions + 1] = g
        s.snapshot_bytes = s.snapshot_bytes + U.up(g[3], U.LINE)
      end
    end
  end
  return s
end

function S:size(dep, c)
  local cn, where = c.node, " {in}"
  local procs = {}
  for _, w in ipairs(c.writers) do procs[w.process] = true end
  if U.count(procs) > 1 then
    self:error_in(cn.at, dep.name, string.format("channel %s: %d processes publish it%s; a channel has one publisher",
      c.name, U.count(procs), where))
    return
  elseif #c.writers > 1 then
    local names = U.map(c.writers, function(w) return w.e.name end)
    self:error(c.writers[1].proc.at, string.format("channel %s: %s publish it; a process publishes a channel once", c.name,
      U.join(names, " and ")))
    return
  elseif #c.writers == 1 then
    c.publisher, c.writer, c.pub_level = c.writers[1].process, c.writers[1].e, c.writers[1].proc.integrity
    c.rate = U.rate_ok(c.writer.rate) and c.writer.rate or nil
  elseif c.zero_copy then
    self:error_in(cn.at, dep.name, string.format("channel %s: no process%s publishes it, and on zec_direct the publisher "
      .. "is one of them", c.name, where))
    return
  elseif #c.readers == 0 then
    self:error_in(cn.at, dep.name, string.format("channel %s: nothing%s publishes or subscribes to it", c.name, where))
    return
  end
  if c.zero_copy then
    c.sample_bytes = c.repr.custom and select(4, self:columns_layout(c.repr.custom)) or self:c_layout(c.model).size
    c.seal = c.transport.seal == true
    c.raw = c.sample_bytes + (c.crc and 4 or 0) -- a CRC after the sample
    c.bytes = c.seal and U.up(c.raw, U.PAGE) or U.up(c.raw, U.LINE)
  end
  table.sort(c.readers, function(a, b) return a.process .. "\0" .. a.e.name < b.process .. "\0" .. b.e.name end)
  for _, r in ipairs(c.readers) do
    local s = self:slot(c, r)
    if c.zero_copy and s.below and not s.snapshot and not c.seal then
      self:error_in(r.e.at, dep.name, string.format("%s reads %s in place (snapshot = false) from %s (%s), and %s is %s: "
        .. "{in} the channel needs a transport that seals, such as shm_sealed", s.sub, c.name, c.publisher, c.pub_level,
        s.process, s.level == "QM" and "QM" or ("ASIL " .. s.level)))
    end
    if s.crc_check and not c.crc then
      self:error_in(r.e.at, dep.name, string.format("%s checks a CRC, and %s carries none {in}: crc = true on the channel",
        s.sub, c.name))
    end
    c.subs[#c.subs + 1] = s
  end
  if not c.zero_copy then return end
  -- Room. The publisher and the subscribers give what the channel needs; the channel may state more, so that
  -- subscribers can join later without a change to the Config.
  local widest
  for _, s in ipairs(c.subs) do
    if not widest or s.grant > widest.grant then widest = s end
  end
  local working = U.whole(c.writer.working) or 1
  local needs = {
    { "slots", #c.subs, string.format("%d subscriber%s connect to it", #c.subs, #c.subs == 1 and "" or "s") },
    { "grant", widest and widest.grant or 1, widest and string.format("%s holds up to %d", widest.sub, widest.grant) or "" },
    { "working", working, string.format("%s holds up to %d loans at once", c.writer.name, working) },
  }
  c.needs, c.room = {}, {}
  for _, n in ipairs(needs) do
    local k, need, why = n[1], n[2], n[3]
    c.needs[k], c.room[k] = need, need
    if cn[k] ~= nil and self:whole(cn.at, string.format("channel %s: %s", c.name, k), cn[k]) then
      if cn[k] < need then
        self:error_in(cn.at, dep.name, string.format("channel %s: %s = %d is too small%s: %s", c.name, k, cn[k], where, why))
      else
        c.room[k] = cn[k]
      end
    end
  end
  if c.room.slots == 0 then
    self:error_in(cn.at, dep.name, string.format("channel %s: no subscriber%s: state slots to keep room for later ones",
      c.name, where))
    return
  end
  if c.room.slots > 32 then
    self:error(cn.at, string.format("channel %s has %d slots; zec_direct holds at most 32", c.name, c.room.slots))
  end
  c.kSubscribers, c.kGrant, c.working = c.room.slots, c.room.grant, c.room.working
  c.kWorking = c.working + (c.history > 0 and 1 or 0) -- the Writer republishes the history with one loan more
  c.free = c.kSubscribers - #c.subs
  c.kRing = 1
  while c.kRing < c.kGrant do c.kRing = c.kRing * 2 end
  -- zec_direct's isolation minimum: a free slot keeps the whole grant, so any subscriber up to it may join. The
  -- history lives in the Writer's own memory, not in the pool.
  c.pool = c.kSubscribers * c.kGrant + c.kWorking
  if cn.pool ~= nil and cn.overcommit ~= true then
    self:error(cn.at, string.format("channel %s: the pool is derived (%d buffers); state it only together with "
      .. "overcommit = true", c.name, c.pool))
  elseif cn.overcommit == true and cn.pool == nil then
    self:error(cn.at, string.format("channel %s: overcommit = true needs a pool size", c.name))
  elseif cn.pool ~= nil and self:whole(cn.at, string.format("channel %s: pool", c.name), cn.pool) then
    c.overcommit, c.pool = cn.pool, cn.pool
  end
end

-- Connects the publishers and subscribers of a deployment's processes to its channels, and sizes them.
function S:deploy(dname)
  if self.derived[dname] then return self.derived[dname] end
  local d = self.deployments[dname]
  local dep = { name = dname, d = d, channels = self.declared[dname], unconnected = {} }
  self.derived[dname] = dep
  self:cxx_name(d.at, "deployment", dname)
  local idents, topics, uids = {}, {}, {}
  for cname, c in U.each(dep.channels) do
    local clash, with = {}, nil
    for _, pair in ipairs { { idents, c.ident, "in C++" }, { topics, c.topic, "on zec_direct" } } do
      local seen, key = pair[1], pair[2]
      if key and seen[key] then
        clash[#clash + 1] = key .. " " .. pair[3]
        with = seen[key]
      elseif key then
        seen[key] = cname
      end
    end
    if with then
      self:error(c.node.at, string.format("channels %s and %s both become %s: rename one", with, cname, U.join(clash, " and ")))
    end
  end
  for pname, p in U.each(d.processes) do
    self:unknown(p.at, "process " .. pname, p, OPTIONS.process)
    local ok = true
    if not U.level(p.integrity) then
      self:error(p.at, string.format("process %s: integrity is one of %s", pname, U.join(U.LEVELS)))
      ok = false
    end
    if not U.whole(p.uid) then
      self:error(p.at, string.format("process %s: uid is a whole number of at least 1", pname))
      ok = false
    elseif uids[p.uid] then
      self:error(p.at, string.format("%s and %s share uid %d: an allow rule cannot tell them apart", uids[p.uid], pname, p.uid))
    else
      uids[p.uid] = pname
    end
    local app = self.apps[pname]
    if not app then
      self:error(p.at, string.format('process %s: no app is called %s: an io.lua starts with app "%s"%s', pname, pname,
        pname, U.hint(pname, U.keys(self.apps))))
      ok = false
    elseif pname == dname or self.namespaces[pname] then
      self:error(p.at, string.format("process %s: the namespace %s holds %s already: rename the app", pname, pname,
        pname == dname and "the deployment" or "models"))
    end
    if ok then
      for _, e in U.each(app.ends) do
        local shared = {}
        for _, cname in ipairs(C.channels_of(e)) do
          local c = dep.channels[cname]
          if c then
            local list = e.role == "publisher" and c.writers or c.readers
            list[#list + 1] = { process = pname, proc = p, e = e }
            if c.zero_copy then shared[#shared + 1] = cname end
          elseif self.carried[cname] then
            dep.unconnected[#dep.unconnected + 1] = { process = pname, e = e, channel = cname }
          end
        end
        if #shared > 1 then
          self:error_in(e.at, dname, string.format("publisher %s writes one buffer, and %s are both on zec_direct {in}: "
            .. "publish one of them", e.name, U.join(shared, " and ")))
        end
      end
    end
  end
  for _, c in U.each(dep.channels) do self:size(dep, c) end
  return dep
end

-- ------------------------------------------------------------------ all together

function C.run(spec)
  local self = setmetatable({ models = spec.models, reprs = spec.reprs, transports = spec.transports, apps = spec.apps,
                              ends = spec.ends, deployments = spec.deployments, errors = {}, seen = {}, carried = {},
                              declared = {}, derived = {}, grouped = {}, namespaces = {} }, S)
  local models_ok = true
  for name, m in U.each(self.models) do
    models_ok = self:check_model(m) and models_ok
    self.namespaces[name:match("^([^.]+)%.") or ""] = true
  end
  if not models_ok then return self end -- what follows computes with the models
  for _, r in U.each(self.reprs) do self:check_repr(r) end
  for _, t in U.each(self.transports) do self:check_transport(t) end
  for name, app in U.each(self.apps) do self:cxx_name(app.at, "app", name) end
  for dname, d in U.each(self.deployments) do
    self.declared[dname] = {}
    for cname, cn in U.each(d.channels) do self.declared[dname][cname] = self:channel(cn, dname) end
  end
  for _, e in U.each(self.ends) do self:check_end(e) end
  for dname in U.each(self.deployments) do
    local ok, err = pcall(S.deploy, self, dname)
    if not ok and #self.errors == 0 and next(self.grouped) == nil then error(err, 0) end -- a fault of zidl
  end
  self:flush_grouped()
  return self
end

-- Every .lua file under the root is a spec file, not only those a deployment names.
function C.files(root)
  local list = {}
  local p = assert(io.popen("cd '" .. root:gsub("'", "'\\''") .. "' && find . -name '*.lua' -type f | LC_ALL=C sort"))
  for line in p:lines() do list[#list + 1] = (line:gsub("^%./", "")) end
  p:close()
  return list
end

-- Evaluates and checks the spec tree at `root`: what check derives, with the findings in .errors.
function C.load(root)
  local dsl = require "dsl"
  debug.sethook(function() error("the spec runs too long", 2) end, "", 10000000) -- a spec only declares
  local ok, spec = xpcall(dsl.evaluate, function(e) return tostring(e) end, root, C.files(root))
  debug.sethook()
  if not ok then return { errors = { spec } } end
  return C.run(spec)
end

C.S = S
return C
