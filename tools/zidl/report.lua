-- The reports of zidl, for the people who review a change: what each deployment needs (sizing), who
-- reads each field (flow), where each byte of a representation goes (layout), cache lines per subscriber
-- (cost), what a change does (impact), and the numbers the documentation quotes (facts).
local U = require "util"
local check = require "check"
local short = check.short

local R = {}

local function writer()
  local out = {}
  return out, function(fmt, ...)
    out[#out + 1] = select("#", ...) > 0 and string.format(fmt, ...) or fmt
  end
end
local function text(out) return table.concat(out, "\n") .. "\n" end

local function level_name(level) return level == "QM" and "QM" or ("ASIL " .. level) end
R.level_name = level_name

local function repr_label(c)
  if c.repr.custom then return c.repr.name end
  return c.repr.name == "c" and "plain C" or c.repr.name
end
R.repr_label = repr_label

local function checks(s)
  local list = {}
  if s.max_age then list[#list + 1] = "max_age " .. s.max_age end
  if s.range then list[#list + 1] = "range" end
  if s.crc_check then list[#list + 1] = "crc" end
  return U.join(list)
end
R.checks = checks

-- How a subscriber takes a sample, in words.
local function taking(c, s)
  if s.take == "partial" then
    return string.format("partial snapshot of %d column%s: at most %s B per take", #s.regions,
      #s.regions == 1 and "" or "s", U.g(s.snapshot_bytes))
  elseif s.take == "snapshot" then
    return string.format("snapshot of the whole sample: %s B per take", U.g(s.snapshot_bytes))
  elseif s.below then
    return string.format("in place from %s: snapshot = false, sealed", c.pub_level)
  end
  return "in place"
end
R.taking = taking

-- ------------------------------------------------------------------ sizing

local function sizing_shared(c, w)
  local sealed = c.seal and string.format(" (sealed: %s B rounded up to pages)", U.g(c.raw)) or ""
  local crc = c.crc and ", a CRC after it" or ""
  w("%s  %s as %s, %s B per buffer%s%s; on %s, topic %s", c.name, short(c.model.name), repr_label(c), U.g(c.bytes),
    sealed, crc, c.transport.name, c.topic)
  w("  publisher  %s (%s): %s%s; working %d%s", c.publisher, c.pub_level, c.writer.name, c.rate and (" at " .. c.rate) or "",
    c.working, c.history > 0 and string.format("; keeps the last %d for later subscribers, one loan more", c.history) or "")
  local hints = {}
  for i, s in ipairs(c.subs) do
    local how = string.format("%s hold %d", s.delivery, s.hold) .. (s.delivery == "queue" and (" backlog " .. s.backlog) or "")
    local read = taking(c, s)
    if s.take ~= "in_place" and c.repr.custom then
      local share = s.snapshot_bytes / c.bytes
      read = read .. string.format(" (%s)", U.pct(share))
        .. (c.rate and string.format(", %s/s at %s", U.mb(s.snapshot_bytes * U.hz(c.rate)), c.rate) or "")
      if share > 0.5 and s.below then
        hints[#hints + 1] = string.format("  hint       %s copies %s of every sample: raise %s to %s, let %s read fewer "
          .. "fields, or read in place (snapshot = false, on a transport that seals)", s.process, U.pct(share),
          c.publisher, level_name(s.level), s.sub)
      end
    end
    local chk = checks(s)
    w("  slot %d  %-15s %-3s %-27s grant %-3d %s%s", i - 1, s.process, s.level, how, s.grant, read,
      chk ~= "" and ("; checks " .. chk) or "")
  end
  for i = #c.subs, c.kSubscribers - 1 do
    w("  slot %d  %-15s %-3s %-27s grant %-3d for a later subscriber: in place up to %s, else snapshots", i, "free", "", "",
      c.kGrant, c.pub_level)
  end
  local stated = {}
  for _, k in ipairs { "slots", "grant", "working" } do
    if c.node[k] ~= nil then stated[#stated + 1] = string.format("%s = %d (needed: %d)", k, c.node[k], c.needs[k]) end
  end
  if #stated > 0 then w("  room       stated on the channel: %s", U.join(stated)) end
  w("  Config     kSubscribers %d, kGrant %d, kRing %d, kWorking %d, kBufferSize %d, kIntegrity k%s%s", c.kSubscribers,
    c.kGrant, c.kRing, c.kWorking, c.bytes, c.pub_level, c.seal and ", kSealPublished true" or "")
  if c.overcommit then
    w("  pool       %d buffers, %s: overcommitted, stated on the channel", c.overcommit, U.mb(c.overcommit * c.bytes))
  else
    w("  pool       %d buffers, %s", c.pool, U.mb(c.pool * c.bytes))
  end
  for _, h in ipairs(hints) do w(h) end
end

local function sizing_message(dep, c, w)
  local to = c.transport.to and (" to " .. c.transport.to) or ""
  w("%s  %s as %s; on %s (%s%s): a placeholder, zidl generates no code for it yet", c.name, short(c.model.name),
    c.repr.name, c.transport.name, c.kind, to)
  if c.publisher then
    local others = {}
    for _, name in ipairs(check.channels_of(c.writer)) do
      if name ~= c.name and dep.channels[name] then others[#others + 1] = name end
    end
    w("  publisher  %s (%s): %s%s%s", c.publisher, c.pub_level, c.writer.name, c.rate and (" at " .. c.rate) or "",
      #others > 0 and string.format("; the sample it writes for %s", U.join(others)) or "")
  else
    w("  publisher  outside %s", dep.name)
  end
  if #c.subs == 0 then w("  subscribers outside %s", dep.name) end
  for _, s in ipairs(c.subs) do
    local chk = checks(s)
    w("  subscriber %s (%s): %s hold %d%s", s.process, s.level, s.delivery, s.hold, chk ~= "" and ("; checks " .. chk) or "")
  end
end

function R.sizing(S, dname)
  local dep = S:deploy(dname)
  local out, w = writer()
  local pools = 0
  for _, c in U.each(dep.channels) do
    if c.zero_copy then pools = pools + c.pool * c.bytes end
  end
  w("deploy %s: %d channels, %d processes; pools %s", dname, U.count(dep.channels), U.count(dep.d.processes), U.mb(pools))
  for _, c in U.each(dep.channels) do
    w("")
    if c.zero_copy then sizing_shared(c, w) else sizing_message(dep, c, w) end
  end
  if #dep.unconnected > 0 then
    w("")
    w("not connected: %s declares no channel of that name", dname)
    for _, u in ipairs(dep.unconnected) do w("  %s %s of %s: %s", u.e.role, u.e.name, u.process, u.channel) end
  end
  return text(out)
end

-- ------------------------------------------------------------------ flow, layout, cost

function R.flow(S, dname, cname)
  local dep = S:deploy(dname)
  local c = assert(dep.channels[cname], "flow: no channel " .. tostring(cname) .. " in " .. tostring(dname))
  local out, w = writer()
  w("%s in %s: %s (%s) writes every field through %s; who reads each field, at which integrity", cname, dname,
    c.publisher, c.pub_level, c.writer.name)
  for leaf in U.each(S:leaves(c.model)) do
    local who = {}
    for _, s in ipairs(c.subs) do
      for _, p in ipairs(s.reads == "*" and { "*" } or s.reads) do
        if U.covers(p, leaf) then
          who[#who + 1] = string.format("%s (%s%s)", s.sub, s.level, s.take ~= "in_place" and ", snapshots" or "")
          break
        end
      end
    end
    w("  %-22s %s", leaf, U.join(who))
  end
  if c.repr.custom then
    local hot = {}
    for _, s in ipairs(c.subs) do
      if s.reads ~= "*" then
        for _, p in ipairs(s.reads) do hot[(p:match("^([^.%[]+)"))] = true end
      end
    end
    w("  read by the algorithms (not the recorder): %s; the representation's hot group: %s", U.join(U.keys(hot)),
      U.join(c.repr.custom.hot))
  end
  return text(out)
end

local function find_repr(S, name)
  if S.reprs[name] then return S.reprs[name] end
  for full, r in U.each(S.reprs) do
    if full:sub(-#name - 1) == "." .. name then return r end
  end
  error("no representation " .. tostring(name), 0)
end

function R.layout(S, rname)
  local r = find_repr(S, rname)
  local header, header_end, regions, total = S:columns_layout(r)
  local out, w = writer()
  w("%s: %s B at most; type id %s, layout id %s", r.name, U.g(total), U.hex(S:type_id(r.of)),
    U.hex(S:layout_id(r.of, { name = r.short, custom = r })))
  local used = 0
  for _, h in ipairs(header) do
    w("  %9d %8d  %-22s %-16s line %d%s", h[2], h[3], h[1], h[4], h[2] // U.LINE, h[5] and " (hot)" or "")
    used = used + h[3]
  end
  for _, g in ipairs(regions) do
    w("  %9d %8d  %-22s %s column", g[2], g[3], g[1], g[4])
    used = used + g[3]
  end
  local plain = U.up(S:c_layout(r.of).size, U.LINE)
  w("  header %d B; padding %d B in all", header_end, total - used)
  w("  plain C instead: %s B per buffer, %s more", U.g(plain), U.pct(plain / total - 1))
  return text(out)
end

-- Cache lines loaded per n elements of a list, and the share of their bytes used: for the layout chosen, and for
-- the alternatives nobody wrote.
local function cost_of(v, field, reads, n)
  local cols = {}
  for _, c in ipairs(v.order) do
    local x = v.fields
    for part in c:gmatch("[^.]+") do x = x[part] end
    cols[#cols + 1] = { c, x.encoding }
  end
  local read = {}
  for _, col in ipairs(cols) do
    for _, p in ipairs(reads) do
      if U.covers(p, field .. "[]." .. col[1]) then
        read[col[1]] = true
        break
      end
    end
  end
  if next(read) == nil then return nil end
  local function nbytes(e, count) return e == "bit" and count / 8 or count * check.ENC[e][1] end
  local out = {}
  local lines, bytes = 0, 0
  for _, col in ipairs(cols) do
    if read[col[1]] then
      lines = lines + math.ceil(nbytes(col[2], n) / U.LINE)
      bytes = bytes + nbytes(col[2], n)
    end
  end
  out.columns = { lines, bytes / (lines * U.LINE) }
  local k, off, spans = 16, 0, {}
  for _, col in ipairs(cols) do
    spans[col[1]] = { off, off + nbytes(col[2], k) }
    off = off + nbytes(col[2], k)
  end
  local touched, used = {}, 0
  for _, col in ipairs(cols) do
    if read[col[1]] then
      local s = spans[col[1]]
      for line = math.floor(s[1] / U.LINE), math.ceil(s[2] / U.LINE) - 1 do touched[line] = true end
      used = used + s[2] - s[1]
    end
  end
  lines = n // k * U.count(touched)
  out.chunks = { lines, n // k * used / (lines * U.LINE) }
  local offs, align = {}, 1
  off = 0
  for _, col in ipairs(cols) do
    local s = col[2] == "bit" and 1 or check.ENC[col[2]][1] -- in an array of structures a bool takes a byte
    off = U.up(off, s)
    offs[col[1]] = { off, s }
    off, align = off + s, math.max(align, s)
  end
  local size = U.up(off, align)
  touched, used = {}, 0
  for i = 0, n - 1 do
    for _, col in ipairs(cols) do
      if read[col[1]] then
        local a = i * size + offs[col[1]][1]
        for line = a // U.LINE, (a + offs[col[1]][2] - 1) // U.LINE do touched[line] = true end
      end
    end
  end
  for _, col in ipairs(cols) do
    if read[col[1]] then used = used + offs[col[1]][2] end
  end
  out.packed = { U.count(touched), n * used / (U.count(touched) * U.LINE) }
  return out
end

function R.cost(S, rname, field)
  local r = find_repr(S, rname)
  local out, w = writer()
  w("cache lines loaded per 1024 points of %s.%s.%s, and the share of their bytes used", short(r.model), r.short, field)
  w("  %-15s %-44s %17s %14s %14s", "subscriber", "reads", "columns (chosen)", "chunks of 16", "packed (AoS)")
  for name, e in U.each(S.ends) do
    local carried = e.role == "subscriber" and S.carried[e.channel]
    if carried and carried.model == r.of and type(e.read) == "table" then
      local cost = cost_of(r.fields[field], field, e.read, 1024)
      if cost then
        local cols = {}
        for _, p in ipairs(e.read) do
          if p:sub(1, #field + 3) == field .. "[]." then cols[#cols + 1] = p:sub(#field + 4) end
        end
        local cells = U.map({ "columns", "chunks", "packed" }, function(k)
          return string.format("%8d (%4s)", cost[k][1], U.pct(cost[k][2]))
        end)
        w("  %-15s %-44s %s", name, U.join(cols), U.join(cells, " "))
      end
    end
  end
  return text(out)
end

-- ------------------------------------------------------------------ the impact of a change

local function zero_copy_impact(base, new, a, b, say)
  local ida, idb = base:layout_id(a.model, a.repr), new:layout_id(b.model, b.repr)
  local tya, tyb = base:type_id(a.model), new:type_id(b.model)
  local names = { "kSubscribers", "kGrant", "kRing", "kWorking", "kBufferSize", "kSealPublished" }
  local cfg = function(t) return { t.kSubscribers, t.kGrant, t.kRing, t.kWorking, t.bytes, t.seal } end
  local ca, cb, changed = cfg(a), cfg(b), {}
  for i = 1, #names do
    if ca[i] ~= cb[i] then changed[#changed + 1] = string.format("%s %s -> %s", names[i], tostring(ca[i]), tostring(cb[i])) end
  end
  local key = function(s) return s.process .. "\0" .. s.sub end
  local sa, sb = {}, {}
  for _, s in ipairs(a.subs) do sa[key(s)] = s end
  for _, s in ipairs(b.subs) do sb[key(s)] = s end
  local joined, left, moved = {}, {}, {}
  for k, s in U.each(sb) do
    if not sa[k] then joined[#joined + 1] = s elseif sa[k].take ~= s.take then moved[#moved + 1] = s end
  end
  for k, s in U.each(sa) do
    if not sb[k] then left[#left + 1] = s end
  end
  local shared = ida ~= idb or #changed > 0 or a.overcommit ~= b.overcommit -- what every party compiles
  if not (shared or #joined > 0 or #left > 0 or #moved > 0) then return end
  if tya ~= tyb then say("type id", "%s -> %s", U.hex(tya), U.hex(tyb)) end
  if ida ~= idb then say("layout id", "%s -> %s", U.hex(ida), U.hex(idb)) end
  if #changed > 0 then say("Config", "%s", U.join(changed)) end
  for _, x in ipairs { { "joins", joined }, { "leaves", left } } do
    if #x[2] > 0 then
      local who = U.map(x[2], function(s) return string.format("%s (%s, uid %d)", s.process, s.sub, s.uid) end)
      say(x[1], "%s: %d of %d slots used", U.join(who), #b.subs, b.kSubscribers)
    end
  end
  local how = { in_place = "in place", snapshot = "snapshots", partial = "partial snapshots" }
  if #moved > 0 then
    say("reading", "%s", U.join(U.map(moved, function(s)
      return string.format("%s %s -> %s", s.process, how[sa[key(s)].take], how[s.take])
    end)))
  end
  if shared then
    local pa, pb = a.pool * a.bytes, b.pool * b.bytes
    local small = (pa ~= pb and U.mb(pa) == U.mb(pb)) and string.format(" (%s%s B)", pb > pa and "+" or "-", U.g(math.abs(pb - pa))) or ""
    if pa == pb then say("pool", "%s, unchanged", U.mb(pb)) else say("pool", "%s -> %s%s", U.mb(pa), U.mb(pb), small) end
    local rebuild = { [b.publisher] = true }
    for _, s in ipairs(b.subs) do rebuild[s.process] = true end
    say("rebuild", "%s", U.join(U.keys(rebuild)))
  else
    local own = {}
    for _, s in ipairs(joined) do own[s.process] = true end
    for _, s in ipairs(moved) do own[s.process] = true end
    local list = U.keys(own)
    if #joined > 0 or #left > 0 then list[#list + 1] = b.publisher .. " for its slot table" end
    say("rebuild", "%s; the Config is unchanged", U.join(list))
  end
end

function R.impact(base, new)
  local out, w = writer()
  w("impact of the change:")
  for dname in U.each(new.deployments) do
    local da = base.deployments[dname] and base:deploy(dname)
    local db = new:deploy(dname)
    for cname, b in U.each(db.channels) do
      local a = da and da.channels[cname]
      local lines = {}
      local function say(label, fmt, ...) lines[#lines + 1] = string.format("    %-10s " .. fmt, label, ...) end
      if da and not a then
        local rebuild = {}
        if b.publisher then rebuild[b.publisher] = true end
        for _, s in ipairs(b.subs) do rebuild[s.process] = true end
        say("new", "%s as %s on %s%s", short(b.model.name), b.repr.name, b.transport.name,
          b.zero_copy and string.format(", %s B per buffer", U.g(b.bytes)) or ": a placeholder")
        say("rebuild", "%s", U.join(U.keys(rebuild)))
      elseif a and a.zero_copy and b.zero_copy and a.kSubscribers and b.kSubscribers then
        zero_copy_impact(base, new, a, b, say)
      end
      if #lines > 0 then
        w("  %s %s:", dname, cname)
        for _, x in ipairs(lines) do w(x) end
      end
    end
    for cname in U.each(da and da.channels or {}) do
      if not db.channels[cname] then w("  %s %s: removed", dname, cname) end
    end
  end
  return text(out)
end

-- ------------------------------------------------------------------ the numbers the documentation quotes

local function json(t)
  local parts = {}
  for k, v in U.each(t) do
    local s = tostring(v):gsub('[%c"\\]', function(ch) return string.format("\\u%04x", ch:byte()) end)
    parts[#parts + 1] = string.format(' "%s": "%s"', k, s)
  end
  return "{\n" .. table.concat(parts, ",\n") .. "\n}\n"
end

-- A deployment with one channel in shared memory, one subscriber to it, and one placeholder channel.
function R.facts(S, dname)
  local dep = S:deploy(dname)
  local shared, sent = {}, {}
  for _, c in U.each(dep.channels) do
    if c.zero_copy then shared[#shared + 1] = c else sent[#sent + 1] = c end
  end
  assert(#shared == 1 and #sent == 1, "facts: one channel in shared memory and one placeholder")
  local c, l = shared[1], sent[1]
  assert(#c.subs == 1 and c.kSubscribers == 1, "facts: one subscriber")
  local s, d = c.subs[1], dep.d
  local pub, sub = d.processes[c.publisher], d.processes[s.process]
  local _, header_end, regions = S:columns_layout(c.repr.custom)
  local column = {}
  for _, g in ipairs(regions) do column[g[1]] = g[3] end
  local plain = U.up(S:c_layout(c.model).size, U.LINE)
  local u = dep.unconnected[1]
  return json {
    deployment = dname, channel = c.name, topic = c.topic, struct = c.ident, transport = c.transport.name,
    model = short(c.model.name), repr = c.repr.name,
    type_id = U.hex(S:type_id(c.model)), layout_id = U.hex(S:layout_id(c.model, c.repr)),
    buffer = U.g(c.bytes), header = U.g(header_end), sealed_buffer = U.g(U.up(c.raw, U.PAGE)),
    kSealPublished = c.seal and "true" or "false", capacity = U.g(c.repr.custom.fields.points.capacity),
    plain_buffer = U.g(plain), plain_more = U.pct(plain / c.bytes - 1),
    kSubscribers = tostring(c.kSubscribers), kGrant = tostring(c.kGrant), kRing = tostring(c.kRing),
    kWorking = tostring(c.kWorking), kIntegrity = "k" .. pub.integrity,
    pool = tostring(c.pool), pool_bytes = U.mb(c.pool * c.bytes),
    publisher = c.publisher, publisher_level = pub.integrity, publisher_uid = tostring(pub.uid), writer = c.writer.name,
    reader = s.process, reader_level = s.level, reader_uid = tostring(sub.uid), slot = "0", subscriber = s.sub,
    delivery = s.delivery, hold = tostring(s.hold), reader_setup = U.camel(s.sub) .. "Setup",
    zero_copy_integrity = "k" .. s.zero_copy_level, max_age = (s.max_age:gsub("(%d)(%a)", "%1 %2")),
    rate = (c.rate:gsub("Hz$", " Hz")), reads = s.reads == "*" and "every" or tostring(#s.reads),
    take = ({ in_place = "in place", snapshot = "snapshot", partial = "partial snapshot" })[s.take],
    columns_read = tostring(s.regions and #s.regions or 0),
    snapshot = U.g(s.snapshot_bytes), snapshot_share = U.pct(s.snapshot_bytes / c.bytes),
    snapshot_rate = U.mb(s.snapshot_bytes * U.hz(c.rate)) .. "/s", whole_rate = U.mb(c.bytes * U.hz(c.rate)) .. "/s",
    z_column = U.g(column["points[].position.z"]), valid_column = U.g(column["points[].valid"]),
    log_channel = l.name, log_struct = l.ident, log_transport = l.transport.name, log_kind = l.kind,
    log_to = l.transport.to or "", log_repr = l.repr.name,
    unconnected = u and u.e.name or "", unconnected_channel = u and u.channel or "",
  }
end

return R
