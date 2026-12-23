-- The C++ that zidl generates for one deployment, into a directory on the include path of its apps:
--
--   models.hpp      every model in plain C, the representation every model has
--   channels.hpp    the deployment's channels: on zec_direct the Config and what the zc::idl runtime needs
--   <app>/io.hpp    per process: the views of its ends, how its subscribers take and check a sample, class Io
--
-- The generated code uses zc::idl (include/zc/idl), which uses zc::direct as any application does.
local U = require "util"
local check = require "check"
local report = require "report"
local short, is_model = check.short, check.is_model

local G = {}

local function append(out, list)
  for _, x in ipairs(list) do out[#out + 1] = x end
end
local function text(out) return table.concat(out, "\n") .. "\n" end
local function indent(lines, n)
  local pad = string.rep("  ", n or 1)
  return U.map(lines, function(l) return l == "" and l or pad .. l end)
end

local CXX = { u8 = "std::uint8_t", u16 = "std::uint16_t", u32 = "std::uint32_t", u64 = "std::uint64_t",
              i8 = "std::int8_t", i16 = "std::int16_t", i32 = "std::int32_t", i64 = "std::int64_t",
              f32 = "float", f64 = "double", unorm8 = "zc::idl::Unorm8", unorm16 = "zc::idl::Unorm16",
              bit = "zc::idl::Bit", bool = "bool" }
local VERDICT = "zc::idl::Verdict::"

-- What the model says about a value, for a comment in generated code.
local function describe(kind)
  if is_model(kind) then return "" end
  local parts = {}
  if kind.kind == "optional" then
    parts[#parts + 1] = "optional"
    kind = kind.of
    if is_model(kind) then return "optional" end
  end
  local k = kind.kind
  if k == "map" then
    return string.format("%s -> %s, at most %d", describe(kind.key), describe(kind.value), kind.max)
  end
  if k == "time" then
    parts[#parts + 1] = string.format("time in %s, %s clock", kind.resolution:match("^1(%a+)$") or kind.resolution, kind.clock)
  end
  if kind.unit then parts[#parts + 1] = kind.unit end
  if kind.range then parts[#parts + 1] = U.num(kind.range[1]) .. ".." .. U.num(kind.range[2]) end
  if kind.precision then parts[#parts + 1] = "precision " .. U.num(kind.precision) end
  if k == "text" then parts[#parts + 1] = string.format("%s, at most %d", kind.charset or "utf8", kind.max) end
  if k == "list" then parts[#parts + 1] = string.format("at most %d", kind.max) end
  if k == "enum" then
    local codes = {}
    for name, code in pairs(kind.values) do codes[#codes + 1] = { code, name } end
    table.sort(codes, function(a, b) return a[1] < b[1] end)
    parts[#parts + 1] = U.join(U.map(codes, function(x) return x[2] .. " " .. x[1] end))
  end
  return U.join(parts)
end

local function also(first, second)
  if first == "" then return second end
  return first .. ", " .. second
end

-- Lines that end in comments, the comments aligned: items are {code, comment or nil}.
local function aligned(items, pad)
  local width = 0
  for _, it in ipairs(items) do
    if it[2] and it[2] ~= "" then width = math.max(width, #it[1]) end
  end
  return U.map(items, function(it)
    if it[2] and it[2] ~= "" then return (pad or "") .. it[1] .. string.rep(" ", width - #it[1]) .. "  // " .. it[2] end
    return (pad or "") .. it[1]
  end)
end

-- A struct of static constexpr members, aligned: fields are {type, name, value, comment}.
local function constants(fields)
  local tw, nw = 0, 0
  for _, f in ipairs(fields) do tw, nw = math.max(tw, #f[1]), math.max(nw, #f[2]) end
  return U.map(fields, function(f)
    return string.format("  static constexpr %-" .. tw .. "s %-" .. nw .. "s = %s;%s", f[1], f[2], f[3],
      f[4] and ("  // " .. f[4]) or "")
  end)
end

local function namespace_of(name) return name:match("^(.*)%.[^.]+$") or "" end
local function cxx_namespace(ns) return (ns:gsub("%.", "::")) end
local function qualified(name) -- perception.PointCloud -> ::perception::PointCloud
  return "::" .. cxx_namespace(name)
end
G.qualified = qualified

local function enum_value(name) return "k" .. U.camel(name) end

-- The C++ type a value has in plain C, inside the struct of its model. An enum becomes an enum class in that
-- struct, named after its field; `enums` collects their declarations.
local function plain_type(l, kind, field, ns, enums, clash)
  if l.what == "struct" then
    local mns, name = namespace_of(l.model.name), short(l.model.name)
    if mns == ns and not clash[name] then return name end
    return qualified(l.model.name)
  elseif l.what == "scalar" then
    if kind.kind == "enum" then
      local name = U.camel(field)
      local codes = {}
      for vname, code in pairs(kind.values) do codes[#codes + 1] = { code, vname } end
      table.sort(codes, function(a, b) return a[1] < b[1] end)
      enums[#enums + 1] = string.format("enum class %s : %s { %s };", name, CXX[l.scalar],
        U.join(U.map(codes, function(x) return enum_value(x[2]) .. " = " .. x[1] end)))
      return name
    end
    return CXX[l.scalar]
  elseif l.what == "text" then
    return string.format("zc::idl::Text<%d>", l.max)
  elseif l.what == "list" then
    return string.format("zc::idl::List<%s, %d>", plain_type(l.of, kind.of, field, ns, enums, clash), l.max)
  elseif l.what == "map" then
    return string.format("zc::idl::Map<%s, %s, %d>", plain_type(l.key, kind.key, field .. "_key", ns, enums, clash),
      plain_type(l.value, kind.value, field .. "_value", ns, enums, clash), l.max)
  end
  return string.format("zc::idl::Optional<%s>", plain_type(l.of, kind.of, field, ns, enums, clash))
end

-- The names of the enum classes a model's struct declares.
local function enum_names(l)
  local names = {}
  local function walk(x, kind, field)
    if x.what == "scalar" and kind.kind == "enum" then names[U.camel(field)] = true
    elseif x.what == "list" or x.what == "optional" then walk(x.of, kind.of, field)
    elseif x.what == "map" then
      walk(x.key, kind.key, field .. "_key")
      walk(x.value, kind.value, field .. "_value")
    end
  end
  for _, m in ipairs(l.members) do walk(m.layout, m.value, m.name) end
  return names
end

-- The models a value refers to.
local function refers(v, out)
  out = out or {}
  if is_model(v) then
    out[#out + 1] = v
  elseif type(v) == "table" then
    for _, k in ipairs { "of", "key", "value" } do
      if v[k] then refers(v[k], out) end
    end
  end
  return out
end

local function header(lines)
  local out = { "// Generated by zidl: do not edit." }
  append(out, lines)
  return out
end

-- ------------------------------------------------------------------ models.hpp

function G.models(S)
  local order, seen = {}, {}
  local function visit(m)
    if seen[m] then return end
    seen[m] = true
    for _, f in U.each(m.fields) do
      for _, dep in ipairs(refers(f)) do visit(dep) end
    end
    order[#order + 1] = m
  end
  for _, m in U.each(S.models) do visit(m) end
  local out = header {
    "// Every model in plain C, the representation every model has: a struct with the fields in name order, each",
    "// aligned to its size. A list and a map keep a count and room for their maximum, a text its length and its",
    "// characters, an optional a flag and the value (zc/idl/plain.hpp). An enum is an enum class in the struct.",
    "#pragma once", "", "#include <cstddef>", "#include <cstdint>", "", '#include "zc/idl/plain.hpp"',
  }
  local current = nil
  for _, m in ipairs(order) do
    local ns, name = namespace_of(m.name), short(m.name)
    if ns ~= current then
      if current and current ~= "" then append(out, { "", "} // namespace " .. cxx_namespace(current) }) end
      if ns ~= "" then append(out, { "", "namespace " .. cxx_namespace(ns) .. " {" }) end
      current = ns
    end
    local l = S:c_layout(m)
    local enums, clash = {}, enum_names(l)
    local items = U.map(l.members, function(x)
      return { string.format("%s %s;", plain_type(x.layout, x.value, x.name, ns, enums, clash), x.name), describe(x.value) }
    end)
    append(out, { "", "struct " .. name .. " {" })
    if #enums > 0 then
      append(out, indent(enums))
      out[#out + 1] = ""
    end
    append(out, aligned(items, "  "))
    out[#out + 1] = "};"
    out[#out + 1] = string.format('static_assert(sizeof(%s) == %d && alignof(%s) == %d, "zidl: plain C layout");', name,
      l.size, name, l.align)
    local line, start = "static_assert(", "static_assert("
    for i, x in ipairs(l.members) do
      local piece = string.format("offsetof(%s, %s) == %d", name, x.name, x.offset)
        .. (i < #l.members and " &&" or ', "zidl: plain C layout");')
      if line ~= start and #line + 1 + #piece > 110 then
        out[#out + 1] = line
        line = string.rep(" ", #start) .. piece
      else
        line = line .. (line == start and "" or " ") .. piece
      end
    end
    if line ~= start then out[#out + 1] = line end
  end
  if current and current ~= "" then append(out, { "", "} // namespace " .. cxx_namespace(current) }) end
  return text(out)
end

-- ------------------------------------------------------------------ channels.hpp

local function bool(b) return b and "true" or "false" end

local function integrity(level) return "zc::direct::Integrity::k" .. level end

local TAKES = { in_place = "in place", snapshot = "snapshots", partial = "partial snapshots" }

local function how_line(s)
  return string.format("%s, hold %d", s.delivery, s.hold) .. (s.delivery == "queue" and (", backlog " .. s.backlog) or "")
end

function G.channels(S, dname)
  local dep = S:deploy(dname)
  local d = dep.d
  local out = header {
    "// The channels of deployment " .. dname .. " (" .. d.at:match("^[^:]+") .. "). On zec_direct: the Config that the",
    "// publisher and the subscribers of a channel share, and what the zc::idl runtime adds: the topic, the layout",
    "// id, the slot table, history and CRC. A channel on another transport is a placeholder: zidl checks it, and",
    "// generates no code that sends it yet.",
    "#pragma once", "", "#include <array>", "#include <cstddef>", "#include <cstdint>", "#include <string_view>", "",
    '#include "models.hpp"', '#include "zc/idl/io.hpp"', "", "namespace " .. dname .. " {",
  }
  for _, c in U.each(dep.channels) do
    local pub = c.publisher and d.processes[c.publisher]
    out[#out + 1] = ""
    if c.zero_copy then
      out[#out + 1] = string.format("// %s: %s as %s, on %s (zec_direct)", c.name, c.model.name, report.repr_label(c),
        c.transport.name)
      out[#out + 1] = string.format("//   publisher %s (%s, uid %d): %s%s", c.publisher, pub.integrity, pub.uid, c.writer.name,
        c.history > 0 and string.format("; keeps the last %d for later subscribers", c.history) or "")
      for i, s in ipairs(c.subs) do
        local chk = report.checks(s)
        out[#out + 1] = string.format("//   slot %d    %s (%s, uid %d): %s -> grant %d; %s%s", i - 1, s.process, s.level,
          s.uid, how_line(s), s.grant, TAKES[s.take], chk ~= "" and ("; checks " .. chk) or "")
      end
      for i = #c.subs, c.kSubscribers - 1 do
        out[#out + 1] = string.format("//   slot %d    free: for a subscriber that joins later, grant up to %d", i, c.kGrant)
      end
      local fields = {
        { "unsigned", "kSubscribers", tostring(c.kSubscribers) },
        { "unsigned", "kGrant", tostring(c.kGrant) },
        { "unsigned", "kWorking", tostring(c.kWorking), c.history > 0 and "one more for the history" or nil },
        { "std::uint16_t", "kRing", tostring(c.kRing) },
        { "std::size_t", "kBufferSize", tostring(c.bytes) },
        { "bool", "kSealPublished", bool(c.seal) },
        { "zc::direct::Integrity", "kIntegrity", integrity(pub.integrity) },
      }
      if c.overcommit then
        append(fields, { { "unsigned", "kPool", tostring(c.overcommit) }, { "bool", "kOvercommit", "true" } })
      end
      out[#out + 1] = "struct " .. c.ident .. " {"
      append(out, constants(fields))
      out[#out + 1] = ""
      append(out, constants {
        { "std::string_view", "kName", '"' .. c.topic .. '"', "the topic" },
        { "std::uint64_t", "kTypeId", string.format("0x%sull", U.hex(S:layout_id(c.model, c.repr))), "the layout id" },
        { "std::size_t", "kSampleBytes", tostring(c.sample_bytes) },
        { "bool", "kCrc", bool(c.crc), c.crc and "CRC-32C in the 4 bytes after the sample" or nil },
        { "unsigned", "kHistory", tostring(c.history) },
      })
      out[#out + 1] = string.format("  static constexpr std::array<zc::idl::SlotByUid, %d> kSlotTable{{", #c.subs)
      for i, s in ipairs(c.subs) do out[#out + 1] = string.format("      {%d, %d}, // %s", s.uid, i - 1, s.process) end
      out[#out + 1] = "  }};"
      out[#out + 1] = "};"
    else
      local to = c.transport.to and (" to " .. c.transport.to) or ""
      out[#out + 1] = string.format("// %s: %s as %s, on %s (%s%s): a placeholder", c.name, c.model.name, c.repr.name,
        c.transport.name, c.kind, to)
      if pub then
        out[#out + 1] = string.format("//   publisher %s (%s, uid %d): %s", c.publisher, pub.integrity, pub.uid, c.writer.name)
      end
      for _, s in ipairs(c.subs) do
        out[#out + 1] = string.format("//   subscriber %s (%s, uid %d): %s", s.process, s.level, s.uid, s.sub)
      end
      out[#out + 1] = "struct " .. c.ident .. " {"
      append(out, constants {
        { "std::string_view", "kName", '"' .. c.name .. '"' },
        { "std::string_view", "kTransport", '"' .. c.transport.name .. '"' },
        { "std::string_view", "kRepr", '"' .. c.repr.name .. '"' },
      })
      out[#out + 1] = "};"
    end
  end
  out[#out + 1] = ""
  out[#out + 1] = "} // namespace " .. dname
  return text(out)
end

-- ------------------------------------------------------------------ the checks of a subscriber

-- Whether a subscriber that reads `reads` reads `path`, a part of it, or something it is part of.
local function touches(reads, path)
  if reads == "*" or path == "" then return true end
  for _, r in ipairs(reads) do
    if U.covers(r, path) or U.covers(path, r) then return true end
  end
  return false
end

local function namer()
  local n = 0
  return function(base)
    n = n + 1
    return base .. n
  end
end

local function returns(verdict) return "  return " .. VERDICT .. verdict .. ";" end

local function int_literal(x, enc)
  if enc == "u64" then return x .. "ull" end
  if enc == "i64" then return x .. "ll" end
  return tostring(x)
end

local function real_literal(x)
  local s = string.format("%.17g", x)
  if not s:find("[.eEn]") then s = s .. ".0" end
  return s
end

-- Lines that return kRange when `expr`, a value of `kind` stored as `enc`, is outside the model.
local function scalar_range(kind, enc, expr, name)
  local k, v = kind.kind, name("v")
  local cond
  if k == "integer" then
    local lo, hi = kind.range[1], kind.range[2]
    local conds = {}
    if lo > check.LIMITS[enc][1] then conds[#conds + 1] = v .. " < " .. int_literal(lo, enc) end
    if hi < check.LIMITS[enc][2] then conds[#conds + 1] = v .. " > " .. int_literal(hi, enc) end
    cond = #conds > 0 and U.join(conds, " || ") or nil
  elseif k == "real" then
    local lo, hi = kind.range[1], kind.range[2]
    if not ((enc == "unorm8" or enc == "unorm16") and lo <= 0 and hi >= 1) then
      cond = string.format("!(%s >= %s && %s <= %s)", v, real_literal(lo), v, real_literal(hi))
    end
  elseif k == "enum" then
    local codes, top = {}, 0
    for _, code in pairs(kind.values) do
      codes[#codes + 1] = code
      top = math.max(top, code)
    end
    table.sort(codes)
    if #codes == top + 1 then
      cond = string.format("%s > %d", v, top)
    else
      cond = U.join(U.map(codes, function(c) return string.format("%s != %d", v, c) end), " && ")
    end
    expr = "static_cast<std::uint64_t>(" .. expr .. ")"
  end
  if not cond then return {} end
  return { string.format("if (const auto %s = %s; %s)", v, expr, cond), returns("kRange") }
end

local function ascii_range(expr, name)
  local ch = name("ch")
  return { string.format("for (const char %s : %s)", ch, expr),
           string.format("  if (static_cast<unsigned char>(%s) > 127)", ch), "  " .. returns("kRange") }
end

-- Plain C: the structure of what the subscriber reads, below `expr` (a value of layout l, holding kind).
local function plain_structure(l, kind, expr, path, wants, name)
  local out = {}
  if l.what == "struct" then
    for _, m in ipairs(l.members) do
      local p = path == "" and m.name or (path .. "." .. m.name)
      if wants(p) then append(out, plain_structure(m.layout, m.value, expr .. "." .. m.name, p, wants, name)) end
    end
  elseif l.what == "list" then
    local n, i = name("n"), name("i")
    local body = plain_structure(l.of, kind.of, expr .. ".items[" .. i .. "]", path .. "[]", wants, name)
    if #body == 0 then
      append(out, { string.format("if (zc::direct::load_once(%s.count) > %d)", expr, l.max), returns("kMalformed") })
    else
      append(out, { "{", string.format("  const std::uint32_t %s = zc::direct::load_once(%s.count);", n, expr),
                    string.format("  if (%s > %d)", n, l.max), "  " .. returns("kMalformed"),
                    string.format("  for (std::uint32_t %s = 0; %s < %s; ++%s) {", i, i, n, i) })
      append(out, indent(body, 2))
      append(out, { "  }", "}" })
    end
  elseif l.what == "text" then
    append(out, { string.format("if (zc::direct::load_once(%s.length) > %d)", expr, l.max), returns("kMalformed") })
  elseif l.what == "map" then
    local n, i = name("n"), name("i")
    local entry = expr .. ".entries[" .. i .. "]"
    append(out, { "{", string.format("  const std::uint32_t %s = zc::direct::load_once(%s.count);", n, expr),
                  string.format("  if (%s > %d)", n, l.max), "  " .. returns("kMalformed"),
                  string.format("  for (std::uint32_t %s = 0; %s < %s; ++%s) {", i, i, n, i) })
    for _, part in ipairs { "key", "value" } do
      if l[part].what == "scalar" and l[part].scalar == "bool" then
        append(out, { string.format("    if (zc::idl::byte_of(%s.%s) > 1)", entry, part), "    " .. returns("kMalformed") })
      end
    end
    append(out, { string.format("    if (%s > 0 && !(%s.entries[%s - 1].key < %s.key))", i, expr, i, entry),
                  "    " .. returns("kMalformed"), "  }", "}" })
  elseif l.what == "optional" then
    local f = name("f")
    local body = plain_structure(l.of, kind.of, expr .. ".value", path, wants, name)
    if #body == 0 then
      append(out, { string.format("if (zc::idl::byte_of(%s.present) > 1)", expr), returns("kMalformed") })
    else
      append(out, { string.format("if (const std::uint8_t %s = zc::idl::byte_of(%s.present); %s > 1)", f, expr, f),
                    returns("kMalformed") })
      append(out, { string.format("if (zc::idl::byte_of(%s.present) != 0) {", expr) })
      append(out, indent(body))
      out[#out + 1] = "}"
    end
  elseif l.what == "scalar" and l.scalar == "bool" then
    append(out, { string.format("if (zc::idl::byte_of(%s) > 1)", expr), returns("kMalformed") })
  end
  return out
end

-- Plain C: the ranges of what the subscriber reads, below `expr`.
local function plain_range(l, kind, expr, path, wants, name)
  local out = {}
  if l.what == "struct" then
    for _, m in ipairs(l.members) do
      local p = path == "" and m.name or (path .. "." .. m.name)
      if wants(p) then append(out, plain_range(m.layout, m.value, expr .. "." .. m.name, p, wants, name)) end
    end
  elseif l.what == "list" then
    local e = name("e")
    local body = plain_range(l.of, kind.of, e, path .. "[]", wants, name)
    if #body > 0 then
      out[#out + 1] = string.format("for (const auto &%s : %s.view()) {", e, expr)
      append(out, indent(body))
      out[#out + 1] = "}"
    end
  elseif l.what == "text" then
    if kind.charset == "ascii" then append(out, ascii_range(expr .. ".view()", name)) end
  elseif l.what == "map" then
    local e = name("e")
    local body = scalar_range(kind.key, l.key.scalar, e .. ".key", name)
    append(body, scalar_range(kind.value, l.value.scalar, e .. ".value", name))
    if #body > 0 then
      out[#out + 1] = string.format("for (const auto &%s : %s.view()) {", e, expr)
      append(out, indent(body))
      out[#out + 1] = "}"
    end
  elseif l.what == "optional" then
    local body = plain_range(l.of, kind.of, expr .. ".value", path, wants, name)
    if #body > 0 then
      out[#out + 1] = string.format("if (zc::idl::byte_of(%s.present) != 0) {", expr)
      append(out, indent(body))
      out[#out + 1] = "}"
    end
  elseif l.what == "scalar" then
    append(out, scalar_range(kind, l.scalar, expr, name))
  end
  return out
end

-- The age check: `stamp` is an expression of the time field in the time's resolution.
local function age_lines(kind, stamp, present)
  local factor = U.duration_ns(kind.resolution) or 1
  local t = factor == 1 and stamp or string.format("%s * %dull", stamp, factor)
  local out = {}
  if present then append(out, { string.format("if (zc::idl::byte_of(%s) == 0)", present), returns("kAge") }) end
  append(out, { string.format("if (const std::uint64_t t = %s; t > now_ns || now_ns - t > kMaxAgeNs)", t), returns("kAge") })
  return out
end

-- The time field's path, and the model kind it holds.
local function time_field(S, m)
  local path = S:time_fields(m)[1]
  return path, S:leaves(m)[path]
end

local function plain_check(S, c, s, model_type)
  local name, wants = namer(), function(p) return touches(s.reads, p) end
  local l = S:c_layout(c.model)
  local body = {}
  append(body, plain_structure(l, c.model, "m", "", wants, name))
  if s.max_age_ns then
    local path, kind = time_field(S, c.model)
    local expr = "m." .. path
    if kind.kind == "optional" then
      append(body, age_lines(kind.of, expr .. ".value", expr .. ".present"))
    else
      append(body, age_lines(kind, expr))
    end
  end
  if s.range then append(body, plain_range(l, c.model, "m", "", wants, name)) end
  local out = { "static zc::idl::Verdict check([[maybe_unused]] const std::byte *sample,",
                "                              [[maybe_unused]] std::uint64_t now_ns) {" }
  if #body > 0 then
    out[#out + 1] = string.format("  const auto &m = *std::launder(reinterpret_cast<const %s *>(sample));", model_type)
    append(out, indent(body))
  end
  append(out, { "  return " .. VERDICT .. "kOk;", "}" })
  return out
end

-- The C++ element type of a column or a map in sorted columns.
local function element_type(enc, kind)
  if kind.kind == "bool" and enc == "u8" then return "bool" end
  return CXX[enc]
end

local function columns_check(S, c, s)
  local r = c.repr.custom
  local header, _, regions = S:columns_layout(r)
  local tops = {}
  for _, x in ipairs(S:paths(c.model)) do tops[x[1]] = x[2] end
  local name, wants = namer(), function(p) return touches(s.reads, p) end
  local structure, range, age = {}, {}, {}
  for _, h in ipairs(header) do
    local field, off = h[1], h[2]
    local v, kind = r.fields[field], tops[field]
    local at = string.format("sample + %d", off)
    if s.max_age_ns and field == time_field(S, c.model) then -- a time is a field of its own in the header
      append(age, age_lines(kind, string.format("zc::idl::load<std::uint64_t>(%s)", at)))
    end
    if v.node == "encoding" and wants(field) then
      local inner = kind.kind == "optional" and kind.of or kind
      if inner.kind == "bool" then
        append(structure, { string.format("if (zc::idl::load<std::uint8_t>(%s) > 1)", at), returns("kMalformed") })
      elseif v.encoding == "inline_text" then
        append(structure, { string.format("if (zc::idl::load<std::uint8_t>(%s) > %d)", at, v.capacity),
                            returns("kMalformed") })
        if s.range and inner.charset == "ascii" then
          append(range, ascii_range(string.format("zc::idl::load_text(%s, %d)", at, v.capacity), name))
        end
      elseif s.range and kind.kind == "optional" then
        local o = name("o")
        local inside = scalar_range(inner, v.encoding, "*" .. o, name)
        if #inside > 0 then
          append(range, { string.format("if (const auto %s = zc::idl::load_optional<%s>(%s)) {", o, CXX[v.encoding], at) })
          append(range, indent(inside))
          range[#range + 1] = "}"
        end
      elseif s.range then
        local expr = string.format("zc::idl::Encoding<%s>::get(%s, 0)", element_type(v.encoding, inner), at)
        append(range, scalar_range(inner, v.encoding, expr, name))
      end
    elseif v.node == "layout" and wants(field) then
      local n = name("n")
      append(structure, { "{", string.format("  const std::uint32_t %s = zc::idl::load<std::uint32_t>(%s);", n, at),
                          string.format("  if (%s > %d)", n, v.capacity), "  " .. returns("kMalformed") })
      local checks_in_range = {}
      for _, g in ipairs(regions) do
        if g.field == field and check.reads_region(s.reads == "*" and { "*" } or s.reads, g) then
          local leaf = v.layout == "columns" and (field .. "[]." .. g.column) or field
          local lkind = v.layout == "columns" and S:leaves(c.model)[leaf] or (g.column == "key" and kind.key or kind.value)
          local et = element_type(g[4], lkind)
          local i = name("i")
          if et == "bool" then
            append(structure, { string.format("  for (std::uint32_t %s = 0; %s < %s; ++%s)", i, i, n, i),
                                string.format("    if (zc::idl::load<std::uint8_t>(sample + %d + %s) > 1)", g[2], i),
                                "    " .. returns("kMalformed") })
          end
          if v.layout == "sorted_columns" and g.column == "key" then
            local get = string.format("zc::idl::Encoding<%s>::get(sample + %d, ", et, g[2])
            append(structure, { string.format("  for (std::uint32_t %s = 1; %s < %s; ++%s)", i, i, n, i),
                                string.format("    if (!(%s%s - 1) < %s%s)))", get, i, get, i),
                                "    " .. returns("kMalformed") })
          end
          if s.range then
            local j = name("i")
            local inside = scalar_range(lkind, g[4], string.format("zc::idl::Encoding<%s>::get(sample + %d, %s)", et,
              g[2], j), name)
            if #inside > 0 then
              checks_in_range[#checks_in_range + 1] = { j, inside }
            end
          end
        end
      end
      structure[#structure + 1] = "}"
      if #checks_in_range > 0 then
        local m = name("n")
        append(range, { "{", string.format("  const std::uint32_t %s = zc::idl::load_count(%s, %d);", m, at, v.capacity) })
        for _, x in ipairs(checks_in_range) do
          range[#range + 1] = string.format("  for (std::uint32_t %s = 0; %s < %s; ++%s) {", x[1], x[1], m, x[1])
          append(range, indent(x[2], 2))
          range[#range + 1] = "  }"
        end
        range[#range + 1] = "}"
      end
    end
  end
  local out = { "static zc::idl::Verdict check([[maybe_unused]] const std::byte *sample,",
                "                              [[maybe_unused]] std::uint64_t now_ns) {" }
  append(out, indent(structure))
  append(out, indent(age))
  append(out, indent(range))
  append(out, { "  return " .. VERDICT .. "kOk;", "}" })
  return out
end

-- ------------------------------------------------------------------ views of a representation of its own

local function arithmetic(t) return t ~= "bool" and not t:find("zc::idl::") end

-- The model that declares a field, and the field's name there: "origin.x" is field x of the model of origin.
local function declared_in(m, path)
  local parts = {}
  for part in path:gmatch("[^.]+") do parts[#parts + 1] = part end
  for i = 1, #parts - 1 do m = m.fields[parts[i]] end
  return m, parts[#parts]
end

-- A field of its own in the header at `at`: its value type, the getter's expression, the setter's statement
-- and the setter's return type.
local function field_access(c, field, v, kind, at)
  if v.encoding == "inline_text" then
    return "std::string_view", string.format("zc::idl::load_text(%s, %d)", at, v.capacity),
      string.format("return zc::idl::store_text(%s, %d, new_value);", at, v.capacity), "bool"
  end
  if kind.kind == "optional" then
    local t = CXX[v.encoding]
    return "std::optional<" .. t .. ">", string.format("zc::idl::load_optional<%s>(%s)", t, at),
      string.format("zc::idl::store_optional<%s>(%s, new_value);", t, at), "void"
  end
  if kind.kind == "enum" then
    local owner, name = declared_in(c.model, field)
    local et = qualified(owner.name) .. "::" .. U.camel(name)
    return et, string.format("static_cast<%s>(zc::idl::load<%s>(%s))", et, CXX[v.encoding], at),
      string.format("zc::idl::store(%s, static_cast<%s>(new_value));", at, CXX[v.encoding]), "void"
  end
  local et = element_type(v.encoding, kind)
  if arithmetic(et) then
    return et, string.format("zc::idl::load<%s>(%s)", et, at), string.format("zc::idl::store(%s, new_value);", at), "void"
  end
  return (et == "bool" and "bool" or "float"), string.format("zc::idl::Encoding<%s>::get(%s, 0)", et, at),
    string.format("zc::idl::Encoding<%s>::set(%s, 0, new_value);", et, at), "void"
end

-- The view of a publisher (every field, to write) or of a subscriber (the fields it reads, read-only, its
-- counts read once) of a channel in a representation of its own.
local function view_class(S, c, e, s)
  local writes = e.role == "publisher"
  local r = c.repr.custom
  local header_fields, _, regions = S:columns_layout(r)
  local tops, leaves = {}, S:leaves(c.model)
  for _, x in ipairs(S:paths(c.model)) do tops[x[1]] = x[2] end
  local reads = writes and { "*" } or (s.reads == "*" and { "*" } or s.reads)
  local class = U.camel(e.name)
  local byte = writes and "std::byte" or "const std::byte"
  local members, counts, inits = {}, {}, {}
  local function add(note, lines)
    if #members > 0 then members[#members + 1] = "" end
    if note and note ~= "" then members[#members + 1] = "// " .. note end
    append(members, lines)
  end
  for _, h in ipairs(header_fields) do
    local field, off = h[1], h[2]
    local id = check.column_name(field) -- a field of a nested model: origin.x -> origin_x
    local v, kind = r.fields[field], tops[field]
    local at = string.format("b_ + %d", off)
    local note = describe(kind)
    if v.node == "encoding" and touches(reads, field) then
      local vt, get, set, ret = field_access(c, field, v, kind, at)
      note = also(note, v.encoding .. (v.capacity and ("(" .. v.capacity .. ")") or "")
        .. (v.absent and (", absent: " .. v.absent) or ""))
      local lines = { string.format("%s %s() const { return %s; }", vt, id, get) }
      if writes then lines[2] = string.format("%s %s(%s new_value) { %s }", ret, id, vt, set) end
      add(note, lines)
    elseif v.node == "layout" and touches(reads, field) then
      local cols = {}
      for _, g in ipairs(regions) do
        if g.field == field and check.reads_region(reads, g) then cols[#cols + 1] = g end
      end
      local count = id .. "_"
      if not writes then
        counts[#counts + 1] = string.format("  std::size_t %s = 0; // read once", count)
        inits[#inits + 1] = string.format("%s(zc::idl::load_count(sample + %d, %d))", count, off, v.capacity)
      end
      if v.layout == "columns" then
        local name = U.camel(id)
        local lines = { "class " .. name .. " {", "public:" }
        if writes then
          append(lines, { string.format("  std::size_t size() const { return zc::idl::load_count(b_ + %d, %d); }", off,
                            v.capacity),
                          "  bool resize(std::size_t n) {", string.format("    if (n > %d)", v.capacity),
                          "      return false;",
                          string.format("    zc::idl::store(b_ + %d, static_cast<std::uint32_t>(n));", off),
                          "    return true;", "  }" })
        else
          lines[#lines + 1] = "  std::size_t size() const { return n_; }"
        end
        for _, g in ipairs(cols) do
          local lkind = leaves[g[1]]
          local et = element_type(g[4], lkind)
          lines[#lines + 1] = ""
          lines[#lines + 1] = "  // " .. also(describe(lkind), g[4] .. " column")
          if writes then
            lines[#lines + 1] = string.format("  zc::idl::Column<%s> %s() { return {b_ + %d, %d}; }", et,
              check.column_name(g.column), g[2], v.capacity)
          else
            lines[#lines + 1] = string.format("  zc::idl::Column<const %s> %s() const { return {b_ + %d, n_}; }", et,
              check.column_name(g.column), g[2])
          end
        end
        append(lines, { "", "private:", "  friend class " .. class .. ";" })
        if writes then
          append(lines, { string.format("  explicit %s(std::byte *b) : b_(b) {}", name), "", "  std::byte *b_;" })
        else
          append(lines, { string.format("  %s(const std::byte *b, std::size_t n) : b_(b), n_(n) {}", name), "",
                          "  const std::byte *b_;", "  std::size_t      n_;" })
        end
        lines[#lines + 1] = "};"
        if writes then
          lines[#lines + 1] = string.format("%s %s() { return %s(b_); }", name, id, name)
        else
          lines[#lines + 1] = string.format("%s %s() const { return %s(b_, %s); }", name, id, name, count)
        end
        add(note, lines)
      else
        local key, value
        for _, g in ipairs(regions) do
          if g.field == field and g.column == "key" then key = g end
          if g.field == field and g.column == "value" then value = g end
        end
        local kt, vt = element_type(key[4], kind.key), element_type(value[4], kind.value)
        if writes then
          add(also(note, "sorted columns"), {
            string.format("zc::idl::SortedMap<%s, %s> %s() {", kt, vt, id),
            string.format("  return {b_ + %d, b_ + %d, b_ + %d, %d};", off, key[2], value[2], v.capacity), "}" })
        else
          add(also(note, "sorted columns"), {
            string.format("zc::idl::SortedMap<const %s, const %s> %s() const {", kt, vt, id),
            string.format("  return {%s, b_ + %d, b_ + %d};", count, key[2], value[2]), "}" })
        end
      end
    end
  end
  local out = { string.format("// %s · %s", e.name, e.at) }
  if writes then
    out[#out + 1] = string.format("// Writes %s as %s.", c.name, r.name)
    out[#out + 1] = "// loan() does not clear a sample: write every field."
  else
    out[#out + 1] = string.format("// Reads %s as %s: %s.", c.name, r.name,
      s.reads == "*" and "every field" or U.join(s.reads))
  end
  append(out, { "class " .. class .. " {", "public:", "  static constexpr bool kAccessor = true;", "",
                "  " .. class .. "() = default;" })
  if #inits > 0 then
    out[#out + 1] = string.format("  explicit %s(%s *sample)", class, byte)
    out[#out + 1] = "      : b_(sample), " .. U.join(inits, ",\n        ") .. " {}"
  else
    out[#out + 1] = string.format("  explicit %s(%s *sample) : b_(sample) {}", class, byte)
  end
  out[#out + 1] = ""
  append(out, indent(members))
  append(out, { "", "private:", string.format("  %s *b_ = nullptr;", byte) })
  append(out, counts)
  out[#out + 1] = "};"
  return out
end

-- ------------------------------------------------------------------ <app>/io.hpp

local function setup_struct(S, dep, c, s, index, model_type)
  local take = ({ in_place = "kInPlace", snapshot = "kSnapshot", partial = "kPartialSnapshot" })[s.take]
  local why
  if s.take == "in_place" then
    why = s.below and ("in place from " .. c.pub_level .. ": the transport seals") or nil
  else
    why = s.stated and "stated by the subscriber" or (c.pub_level .. " is below " .. s.level)
  end
  local fields = {
    { "unsigned", "kSlot", tostring(index) },
    { "zc::direct::Delivery", "kDelivery", "zc::direct::Delivery::k" .. s.delivery:sub(1, 1):upper() .. s.delivery:sub(2) },
    { "unsigned", "kHold", tostring(s.hold) },
    { "bool", "kWakeups", bool(s.wake) },
    { "zc::idl::Take", "kTake", "zc::idl::Take::" .. take, why },
    { "zc::direct::Integrity", "kZeroCopyIntegrity", integrity(s.zero_copy_level),
      s.take == "partial" and "a partial snapshot copies through take()" or nil },
    { "std::uint64_t", "kMaxAgeNs", tostring(s.max_age_ns or 0), "0: not checked" },
    { "bool", "kCheckCrc", bool(s.crc_check) },
  }
  if s.take == "partial" then fields[#fields + 1] = { "std::size_t", "kHeaderBytes", tostring(s.header_bytes) } end
  local name = U.camel(s.sub) .. "Setup"
  local out = { string.format("// How %s subscribes to %s in %s, and what it checks.", s.sub, c.name, dep.name),
                "struct " .. name .. " {", string.format("  using Channel = ::%s::%s;", dep.name, c.ident), "" }
  append(out, constants(fields))
  if s.take == "partial" then
    out[#out + 1] = string.format("  static constexpr std::array<zc::idl::Region, %d> kRegions{{", #s.regions)
    for _, g in ipairs(s.regions) do
      out[#out + 1] = string.format("      {%d, %d, %d, %d}, // %s", g.count_at, g[2], g.capacity, g.bits, g[1])
    end
    out[#out + 1] = "  }};"
  end
  out[#out + 1] = ""
  append(out, indent(c.repr.custom and columns_check(S, c, s) or plain_check(S, c, s, model_type)))
  out[#out + 1] = "};"
  return out, name
end

function G.app(S, dname, pname)
  local dep = S:deploy(dname)
  local app = S.apps[pname]
  local body, members = {}, {}
  local function member(kind, e, ty, note)
    members[#members + 1] = { kind = kind, name = e.name, type = ty, note = note .. ", " .. e.at }
  end
  for name, e in U.each(app.ends) do
    local list = check.channels_of(e)
    local model = qualified(S.carried[list[1]].model.name)
    if e.role == "publisher" then
      local shm, others, absent = nil, {}, {}
      for _, cname in ipairs(list) do
        local c = dep.channels[cname]
        if c and c.zero_copy then shm = c elseif c then others[#others + 1] = cname else absent[#absent + 1] = cname end
      end
      local placeholders = #others > 0 and ("; " .. U.join(others) .. ": placeholder" .. (#others > 1 and "s" or "")) or ""
      if shm then
        local view = model
        if shm.repr.custom then
          append(body, view_class(S, shm, e, nil))
          body[#body + 1] = ""
          view = U.camel(name)
        end
        member("writer", e, string.format("zc::idl::Writer<::%s::%s, %s>", dname, shm.ident, view),
          string.format("%s (%s)%s", shm.name, report.repr_label(shm), placeholders))
      elseif #others > 0 then
        member("writer", e, string.format("zc::idl::UnconnectedWriter<%s>", model), placeholders:sub(3))
      else
        member("writer", e, string.format("zc::idl::UnconnectedWriter<%s>", model),
          string.format("%s: %s declares no such channel", U.join(absent), dname))
      end
    else
      local c = dep.channels[e.channel]
      if c and c.zero_copy then
        local s, index
        for i, x in ipairs(c.subs) do
          if x.e == e and x.process == pname then s, index = x, i - 1 end
        end
        local view = model
        if c.repr.custom then
          append(body, view_class(S, c, e, s))
          body[#body + 1] = ""
          view = U.camel(name)
        end
        local setup, setup_name = setup_struct(S, dep, c, s, index, model)
        append(body, setup)
        body[#body + 1] = ""
        member("reader", e, string.format("zc::idl::Reader<%s, %s>", setup_name, view),
          string.format("%s (%s)", c.name, report.repr_label(c)))
      elseif c then
        member("reader", e, string.format("zc::idl::UnconnectedReader<%s>", model),
          string.format("%s: a placeholder", c.name))
      else
        member("reader", e, string.format("zc::idl::UnconnectedReader<%s>", model),
          string.format("%s: %s declares no such channel", e.channel, dname))
      end
    end
  end
  table.sort(members, function(a, b) return (a.kind == "writer" and 0 or 1) .. a.name < (b.kind == "writer" and 0 or 1) .. b.name end)
  local out = header {
    string.format("// What app %s publishes and subscribes to in deployment %s (%s): the view of", pname, dname,
      app.at:match("^[^:]+")),
    "// each end whose channel has a representation of its own, how each subscriber takes and checks a sample,",
    "// and class Io, which holds a zc::idl::Writer or Reader per end.",
    "#pragma once", "", "#include <array>", "#include <cstddef>", "#include <cstdint>", "#include <new>",
    "#include <optional>", "#include <string>", "#include <string_view>", "", '#include "../channels.hpp"', "",
    "namespace " .. pname .. " {", "",
  }
  append(out, body)
  local inits = U.map(members, function(m) return m.name .. "(options)" end)
  append(out, {
    string.format("// What %s publishes and subscribes to in %s. Constructing it creates the topics it publishes,", pname,
      dname),
    "// then connects to those it subscribes to.", "class Io {", "public:",
    string.format('  static constexpr std::string_view kApp        = "%s";', pname),
    string.format('  static constexpr std::string_view kDeployment = "%s";', dname), "",
  })
  if #members == 0 then
    out[#out + 1] = "  explicit Io(const zc::idl::Options & = {}) {}"
  else
    out[#out + 1] = "  explicit Io(const zc::idl::Options &options = {})"
    out[#out + 1] = "      : " .. U.join(inits, ", ") .. " {}"
  end
  out[#out + 1] = ""
  out[#out + 1] = "  bool ok() const { return " .. (#members == 0 and "true" or U.join(U.map(members, function(m)
    return m.name .. ".ok()" end), " && ")) .. "; }"
  out[#out + 1] = ""
  out[#out + 1] = "  // The first end that is not ok, and why; empty when every end is."
  out[#out + 1] = "  std::string error() const {"
  for _, m in ipairs(members) do
    out[#out + 1] = string.format("    if (!%s.ok())", m.name)
    out[#out + 1] = string.format('      return "%s: " + %s.error();', m.name, m.name)
  end
  append(out, { "    return {};", "  }" })
  local writers = {}
  for _, m in ipairs(members) do if m.kind == "writer" then writers[#writers + 1] = m.name end end
  if #writers > 0 then
    out[#out + 1] = ""
    out[#out + 1] = "  // Serves joins, and gives later subscribers the history, on every channel it publishes."
    out[#out + 1] = "  void collect() { " .. U.join(U.map(writers, function(n) return n .. ".collect();" end), " ") .. " }"
  end
  for _, m in ipairs(members) do
    out[#out + 1] = ""
    out[#out + 1] = "  // " .. m.note
    out[#out + 1] = string.format("  %s %s;", m.type, m.name)
  end
  append(out, { "};", "", "} // namespace " .. pname })
  return text(out)
end

-- ------------------------------------------------------------------ all files of a deployment

function G.files(S, dname)
  local files = { ["models.hpp"] = G.models(S), ["channels.hpp"] = G.channels(S, dname) }
  for pname in U.each(S:deploy(dname).d.processes) do files[pname .. "/io.hpp"] = G.app(S, dname, pname) end
  return files
end

local function quote(path) return "'" .. path:gsub("'", "'\\''") .. "'" end

-- Writes the files of a deployment under `outdir`; a file that would not change keeps its time stamp.
function G.generate(S, dname, outdir)
  for path, content in U.each(G.files(S, dname)) do
    local full = outdir .. "/" .. path
    local f = io.open(full, "rb")
    local old = f and f:read("a")
    if f then f:close() end
    if old ~= content then
      local dir = full:match("^(.*)/[^/]+$")
      if dir and not os.execute("mkdir -p " .. quote(dir)) then error("zidl: cannot create " .. dir, 0) end
      f = assert(io.open(full, "wb"))
      f:write(content)
      f:close()
    end
  end
end

return G
