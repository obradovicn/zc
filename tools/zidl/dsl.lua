-- The front end of zidl: runs each spec file in a sandbox of its own and collects what
-- the files declare. Every declaration keeps the file and line it comes from.
local M = {}

local Kind, Enc = {}, {}
local PREDEFINED = { c = true, protobuf = true, someip = true } -- representations every model has

local function rel(src) return (src:gsub("^@", "")) end

-- The source line of the caller `level` frames above the function that calls where().
local function where(level)
  local info = debug.getinfo(level + 1, "Sl")
  return rel(info.source) .. ":" .. info.currentline
end

local function copy(t, extra)
  local c = {}
  for k, v in pairs(t) do c[k] = v end
  for k, v in pairs(extra or {}) do c[k] = v end
  return setmetatable(c, getmetatable(t))
end

-- A value taken from the vocabulary or from a module is copied and tagged with where it is used.
local function tag(v, at) return copy(v, { at = at, def = v.at }) end

local function sorted_pairs(t)
  local keys = {}
  for k in next, t do keys[#keys + 1] = k end
  table.sort(keys, function(a, b) return tostring(a) < tostring(b) end)
  local i = 0
  return function()
    i = i + 1
    if keys[i] ~= nil then return keys[i], t[keys[i]] end
  end
end

local SAFE = {
  ipairs = ipairs, pairs = sorted_pairs, tostring = tostring, tonumber = tonumber, type = type,
  select = select, error = error, assert = assert,
  string = string, table = table,
  math = { abs = math.abs, ceil = math.ceil, floor = math.floor, max = math.max, min = math.min,
           huge = math.huge, maxinteger = math.maxinteger, mininteger = math.mininteger,
           tointeger = math.tointeger, type = math.type, log = math.log, sqrt = math.sqrt },
}

-- Evaluates the files (paths relative to root) and returns what they declare.
function M.evaluate(root, files)
  local spec = { models = {}, reprs = {}, transports = {}, apps = {}, ends = {}, deployments = {} }
  local loaded, pending = {}, {} -- file -> exports; channels and processes not yet in a deployment
  local run_file

  local function kind(name, opts, at)
    local n = { node = "kind", kind = name, at = at }
    for k, v in pairs(opts or {}) do n[k] = v end
    return setmetatable(n, Kind)
  end

  local function enc(name, opts, at)
    local n = { node = "encoding", encoding = name, at = at }
    for k, v in pairs(opts or {}) do n[k] = v end
    return setmetatable(n, Enc)
  end
  Enc.__call = function(self, opts) return copy(self, opts) end

  local function proxy(path, t)
    if type(t) ~= "table" then return t end
    return setmetatable({}, {
      __index = function(_, k)
        local v = t[k]
        if v == nil then error(string.format("'%s' has no '%s'", path, tostring(k)), 2) end
        if getmetatable(v) == Kind then return tag(v, where(2)) end
        return v
      end,
    })
  end

  local function import(path, at)
    for _, base in ipairs { "idl/", "" } do
      local file = base .. path .. ".lua"
      local f = io.open(root .. "/" .. file)
      if f then
        f:close()
        return proxy(path, run_file(file))
      end
    end
    error(string.format("%s: cannot find '%s'", at, path), 0)
  end

  local function vocabulary(defs, state)
    local V = {}
    local function qualify(name) return state.ns and (state.ns .. "." .. name) or name end
    local function declare(name, at, what)
      if type(name) ~= "string" or name == "" then
        error(string.format('%s: a %s needs a name: %s "<name>" { ... }', at, what, what), 0)
      end
    end

    V.namespace = function(name) state.ns = name end
    V.import = function(path) return import(path, where(2)) end

    -- model: what the data means
    V.integer = function(o) return kind("integer", o, where(2)) end
    V.real = function(o) return kind("real", o, where(2)) end
    V.time = function(o) return kind("time", o, where(2)) end
    V.text = function(o) return kind("text", o, where(2)) end
    V.enum = function(values) return kind("enum", { values = values }, where(2)) end
    V.bool = kind("bool")
    V.optional = function(of) return kind("optional", { of = of }, where(2)) end
    V.list = function(of)
      local at = where(2)
      return function(o) return kind("list", { of = of, max = o.max }, at) end
    end
    V.map = function(key, value)
      local at = where(2)
      return function(o) return kind("map", { key = key, value = value, max = o.max }, at) end
    end
    V.model = function(name)
      local at = where(2)
      declare(name, at, "model")
      return function(fields)
        local node = { node = "model", name = qualify(name), fields = fields, at = at }
        if spec.models[node.name] then error(string.format("%s: model %s is defined twice", at, node.name), 0) end
        spec.models[node.name] = node
        defs[name] = node
        return node
      end
    end

    -- representation: how it is laid out, when the plain C layout is not the one wanted
    for _, e in ipairs { "u8", "u16", "u32", "u64", "i8", "i16", "i32", "i64", "f32", "f64",
                         "unorm8", "unorm16", "bit" } do
      V[e] = enc(e)
    end
    V.inline_text = function(n) return enc("inline_text", { capacity = n }, where(2)) end
    for _, l in ipairs { "columns", "sorted_columns" } do
      V[l] = function(o)
        local n = { node = "layout", layout = l, at = where(2) }
        for k, v in pairs(o) do n[k] = v end
        return n
      end
    end
    V.repr = function(name)
      local at = where(2)
      declare(name, at, "repr")
      return function(o)
        local full = qualify(name)
        local model, short = full:match("^(.+)%.([^.]+)$")
        if not model then
          error(string.format('%s: a representation is named after its model: repr "%s.<name>"', at, name), 0)
        end
        if PREDEFINED[short] then
          error(string.format("%s: every model has a representation called %s: choose another name", at, short), 0)
        end
        if spec.reprs[full] then error(string.format("%s: representation %s is defined twice", at, full), 0) end
        spec.reprs[full] = copy(o, { node = "repr", name = full, model = model, short = short, at = at })
        return spec.reprs[full]
      end
    end

    -- transport: how channels are carried
    V.transport = function(name)
      local at = where(2)
      declare(name, at, "transport")
      return function(o)
        if spec.transports[name] then error(string.format("%s: transport %s is defined twice", at, name), 0) end
        spec.transports[name] = copy(o, { node = "transport", name = name, at = at })
        return spec.transports[name]
      end
    end

    -- publishers and subscribers: what the code of an app does with channels
    V.app = function(name)
      local at = where(2)
      declare(name, at, "app")
      if state.app then error(string.format("%s: an io.lua describes one app, and this one is %s", at, state.app), 0) end
      local prev = spec.apps[name]
      if prev then error(string.format("%s: app %s is declared twice; first at %s", at, name, prev.at), 0) end
      state.app = name
      spec.apps[name] = { name = name, at = at, ends = {} }
    end
    for _, role in ipairs { "publisher", "subscriber" } do
      V[role] = function(name)
        local at = where(2)
        declare(name, at, role)
        return function(o)
          if not state.app then
            error(string.format('%s: %s %s belongs to an app: write app "<name>" at the top of the file', at, role, name), 0)
          end
          if spec.ends[name] then
            error(string.format("%s: %s is declared twice: publishers and subscribers share one set of names", at, name), 0)
          end
          local e = copy(o, { node = role, role = role, name = name, app = state.app, at = at })
          spec.ends[name] = e
          spec.apps[state.app].ends[name] = e
          return e
        end
      end
    end

    -- deployment: the channels and the processes of one vehicle variant
    for _, what in ipairs { "channel", "process" } do
      V[what] = function(name)
        local at = where(2)
        declare(name, at, what)
        return function(o)
          local n = copy(o, { node = what, name = name, at = at })
          pending[n] = true
          return n
        end
      end
    end
    V.deploy = function(name)
      local at = where(2)
      declare(name, at, "deploy")
      return function(o)
        if spec.deployments[name] then error(string.format("%s: deployment %s is defined twice", at, name), 0) end
        local d = { node = "deployment", name = name, at = at, channels = {}, processes = {} }
        local function add(e)
          if type(e) == "table" and e.node == nil then
            for _, x in ipairs(e) do add(x) end
          elseif type(e) ~= "table" or (e.node ~= "channel" and e.node ~= "process") then
            local what = type(e) == "table" and ("a " .. tostring(e.node)) or tostring(e)
            error(string.format("%s: a deployment holds channels and processes, not %s", at, what), 0)
          else
            local set = e.node == "channel" and d.channels or d.processes
            if set[e.name] then error(string.format("%s: %s %s is in the deployment twice", e.at, e.node, e.name), 0) end
            set[e.name] = e
            pending[e] = nil
          end
        end
        for _, e in ipairs(o) do add(e) end
        spec.deployments[name] = d
        return d
      end
    end
    return V
  end

  run_file = function(file)
    if loaded[file] == false then error(string.format("%s: imports itself, through other files", file), 0) end
    if loaded[file] ~= nil then return loaded[file] end
    local defs, state = {}, {}
    local V = vocabulary(defs, state)
    local env = setmetatable({}, {
      __index = function(_, k)
        local d = defs[k]
        if d ~= nil then return d end
        local v = V[k]
        if v ~= nil then
          local mt = getmetatable(v)
          if mt == Kind or mt == Enc then return tag(v, where(2)) end
          return v
        end
        if SAFE[k] ~= nil then return SAFE[k] end
        error(string.format("unknown name '%s'", tostring(k)), 2)
      end,
      __newindex = function(_, k, v) defs[k] = v end,
    })
    local f = io.open(root .. "/" .. file)
    if not f then error("cannot read " .. file, 0) end
    local source = f:read("a")
    f:close()
    local chunk, err = load(source, "@" .. file, "t", env) -- "t": source text, never bytecode
    if not chunk then error(err, 0) end
    loaded[file] = false
    local ret = chunk()
    loaded[file] = ret ~= nil and ret or defs
    return loaded[file]
  end

  for _, file in ipairs(files) do run_file(file) end
  local left = {}
  for n in pairs(pending) do left[#left + 1] = n end
  table.sort(left, function(a, b) return a.at < b.at end)
  if left[1] then
    error(string.format("%s: %s %s is in no deployment: deploy \"<name>\" { ... }", left[1].at, left[1].node, left[1].name), 0)
  end
  return spec
end

M.PREDEFINED = PREDEFINED
return M
