-- The tests of zidl. Run from the repository root with Lua 5.4:  lua tools/zidl/test_zidl.lua
-- Each mistake is applied to a copy of examples/idl; zidl must name it, at the line to change.
package.path = arg[0]:gsub("[^/]+$", "") .. "?.lua;" .. package.path
local check, report, cpp = require "check", require "report", require "cpp"

local EXAMPLE = "examples/idl"
local ran, failed = 0, 0

local function test(name, fn)
  ran = ran + 1
  local ok, err = pcall(fn)
  if not ok then failed = failed + 1 end
  print(string.format("[%s] %s%s", ok and " ok " or "FAIL", name, ok and "" or ("\n    " .. tostring(err))))
end

local function expect(cond, what)
  if not cond then error(what, 2) end
end

local function contains(text, part)
  expect(text:find(part, 1, true), string.format("expected %q in:\n%s", part, text))
end

local function sh(cmd) assert(os.execute(cmd), cmd) end
local function quote(s) return "'" .. s:gsub("'", "'\\''") .. "'" end

local function read(path)
  local f = assert(io.open(path))
  local text = f:read("a")
  f:close()
  return text
end

local function write(path, text)
  local f = assert(io.open(path, "w"))
  f:write(text)
  f:close()
end

-- A copy of the example, changed by edits {file, from, to}: each replaces the first `from` in `file`.
local function copy(edits)
  local dir = os.tmpname()
  os.remove(dir)
  sh("cp -r " .. quote(EXAMPLE) .. " " .. quote(dir))
  for _, e in ipairs(edits) do
    local path = dir .. "/" .. e[1]
    local text = read(path)
    local at = text:find(e[2], 1, true)
    assert(at, e[1] .. " has no " .. e[2])
    write(path, text:sub(1, at - 1) .. e[3] .. text:sub(at + #e[2]))
  end
  return dir
end

-- What zidl says about the example with one mistake made.
local function findings(edits)
  local dir = copy(edits)
  local S = check.load(dir)
  sh("rm -rf " .. quote(dir))
  table.sort(S.errors)
  return table.concat(S.errors, "\n")
end

local function mistake(name, edits, says)
  test("mistake: " .. name, function() contains(findings(edits), says) end)
end

-- ------------------------------------------------------------------ the example is clean, and its numbers

local S = check.load(EXAMPLE)

test("the example has no findings", function() expect(#S.errors == 0, table.concat(S.errors, "\n")) end)

test("sizing: two_apps", function()
  local text = report.sizing(S, "two_apps")
  contains(text, "kSubscribers 1, kGrant 2, kRing 2, kWorking 1, kBufferSize 1982976, kIntegrity kQM")
  contains(text, "pool       3 buffers, 5.9 MB")
  contains(text, "partial snapshot of 2 columns: at most 540 800 B per take (27%)")
  contains(text, "log:lidar_driver/front/points  PointCloud as protobuf; on logger (grpc to logger.vehicle:50051): "
    .. "a placeholder")
  contains(text, "publisher status_writer of lidar_driver: lidar_driver/front/status")
end)

test("sizing: l2, with a free slot, a CRC and history", function()
  local text = report.sizing(S, "l2")
  contains(text, "kSubscribers 4, kGrant 5, kRing 8, kWorking 1, kBufferSize 1982976, kIntegrity kQM")
  contains(text, "pool       21 buffers, 41.6 MB")
  contains(text, "slot 3  free")
  contains(text, "WheelSpeeds as plain C, 64 B per buffer, a CRC after it")
  contains(text, "keeps the last 1 for later subscribers, one loan more")
  contains(text, "kSubscribers 1, kGrant 2, kRing 2, kWorking 2, kBufferSize 64, kIntegrity kQM")
end)

test("layout: PointCloud.columns", function()
  local text = report.layout(S, "columns")
  contains(text, "perception.PointCloud.columns: 1 982 976 B at most")
  contains(text, "plain C instead: 2 622 528 B per buffer, 32% more")
end)

test("facts: two_apps", function()
  local text = report.facts(S, "two_apps")
  contains(text, '"snapshot": "540 800"')
  contains(text, '"take": "partial snapshot"')
  contains(text, '"zero_copy_integrity": "kQM"')
end)

-- ------------------------------------------------------------------ generated code

test("generate: a header per process, and the deployment's", function()
  local names = {}
  for name in pairs(cpp.files(S, "two_apps")) do names[#names + 1] = name end
  table.sort(names)
  expect(table.concat(names, " ") == "channels.hpp ground_filter/io.hpp lidar_driver/io.hpp models.hpp",
    table.concat(names, " "))
end)

test("generate: the same output in every run", function()
  local lua, zidl = arg[-1], arg[0]:gsub("test_zidl%.lua$", "zidl.lua")
  local function show(file)
    local p = assert(io.popen(table.concat({ quote(lua), quote(zidl), EXAMPLE, "show l2", file }, " ")))
    local text = p:read("a")
    p:close()
    return text
  end
  for _, file in ipairs { "models.hpp", "channels.hpp", "object_tracker/io.hpp" } do
    local first = show(file)
    expect(#first > 0 and first == show(file), file .. " differs between runs")
  end
end)

test("generate: an end the deployment does not connect is still a member", function()
  local io_hpp = cpp.files(S, "two_apps")["lidar_driver/io.hpp"]
  contains(io_hpp, "zc::idl::UnconnectedWriter<::perception::LidarStatus> status_writer;")
  contains(io_hpp, "lidar_driver/front/points (columns); log:lidar_driver/front/points: placeholder")
end)

test("generate: a partial snapshot copies the header and the columns read", function()
  local io_hpp = cpp.files(S, "two_apps")["ground_filter/io.hpp"]
  contains(io_hpp, "zc::idl::Take::kPartialSnapshot;  // QM is below B")
  contains(io_hpp, "kZeroCopyIntegrity = zc::direct::Integrity::kQM;  // a partial snapshot copies through take()")
  contains(io_hpp, "{8, 1048704, 131072, 32}, // points[].position.z")
  contains(io_hpp, "{8, 1966208, 131072, 1}, // points[].valid")
end)

-- PointCloud with the fields of two nested models in its header: origin (a Vec3) and sensor (with an enum).
local NESTED = {
  { "idl/perception/model.lua", "  quality = optional(q.Ratio),",
    '  quality = optional(q.Ratio),\n  origin  = Vec3,\n'
      .. '  sensor  = model "Sensor" { state = enum { ok = 0, moved = 1 } },' },
  { "idl/perception/repr.lua", 'quality = f32 { absent = "nan" },',
    'quality = f32 { absent = "nan" }, ["origin.x"] = f32, ["origin.y"] = f32, ["origin.z"] = f32, '
      .. '["sensor.state"] = u8,' },
  { "idl/perception/repr.lua", '"stamp", "points", "quality" }',
    '"stamp", "points", "quality", "origin.x", "origin.y", "origin.z", "sensor.state" }' },
}

test("generate: the fields of a nested model in a columns header", function()
  local dir = copy(NESTED)
  local nested = check.load(dir)
  sh("rm -rf " .. quote(dir))
  expect(#nested.errors == 0, table.concat(nested.errors, "\n"))
  local writer = cpp.files(nested, "two_apps")["lidar_driver/io.hpp"]
  contains(writer, "float origin_x() const { return zc::idl::load<float>(b_ + ")
  contains(writer, "void origin_x(float new_value) { zc::idl::store(b_ + ")
  contains(writer, "::perception::Sensor::State sensor_state() const")
end)

-- ------------------------------------------------------------------ the impact of a change

local function impact(edits)
  local dir = copy(edits)
  local text = report.impact(S, check.load(dir))
  sh("rm -rf " .. quote(dir))
  return text
end

test("impact: intensity stored as f32", function()
  local text = impact { { "idl/perception/repr.lua", "intensity = unorm16,", "intensity = f32,    " } }
  contains(text, "Config     kBufferSize 1982976 -> 2245120")
  contains(text, "rebuild    ground_filter, lidar_driver, object_tracker, recorder")
end)

test("impact: a subscriber joins in the slot kept free", function()
  local dir = copy { { "deploy/vehicle.lua", '    process "recorder"',
                       '    process "lane_detector"   { integrity = "QM", uid = 1205 },\n    process "recorder"' } }
  sh("mkdir -p " .. quote(dir .. "/apps/lane_detector"))
  write(dir .. "/apps/lane_detector/io.lua",
    'app "lane_detector"\nsubscriber "lane_input" { channel = "lidar_driver/front/points", read = { "stamp" } }\n')
  local after = check.load(dir)
  sh("rm -rf " .. quote(dir))
  local text = report.impact(S, after)
  contains(text, "joins      lane_detector (lane_input, uid 1205): 4 of 4 slots used")
  contains(text, "rebuild    lane_detector, lidar_driver for its slot table; the Config is unchanged")
end)

-- ------------------------------------------------------------------ mistakes, each named at its line

mistake("intensity stored in 8 bits", { { "idl/perception/repr.lua", "intensity = unorm16,", "intensity = unorm8, " } },
  "idl/perception/repr.lua:15: points[].intensity: unorm8 has a step of 0.0039; the model requires a precision of "
  .. "0.0001 (model: idl/perception/model.lua:11)")
mistake("the model raises its maximum, the representation does not follow",
  { { "idl/perception/model.lua", "max = 128 * 1024 }", "max = 256 * 1024 }" } },
  "idl/perception/repr.lua:10: points: capacity 131072 is below the model's maximum 262144")
mistake("a typo in a read path", { { "apps/object_tracker/io.lua", '"points[].position",', '"points[].postion",' } },
  'tracker_input reads "points[].postion": perception.PointCloud has no such field (did you mean points[].position?)')
mistake("a typo in a channel name",
  { { "apps/ground_filter/io.lua", '"lidar_driver/front/points"', '"lidar_driver/front/pionts"' } },
  "no deployment declares a channel called lidar_driver/front/pionts (did you mean lidar_driver/front/points?)")
mistake("two channel names that become the same topic",
  { { "deploy/two_apps.lua", 'channel "lidar_driver/front/points"     {', 'channel "lidar_driver.front.points"     {' },
    { "deploy/two_apps.lua", 'deploy "two_apps" {',
      'deploy "two_apps" {\n  channel "lidar_driver/front/points" { model = "PointCloud", transport = "shm" },' } },
  "both become LidarDriverFrontPoints in C++ and /lidar_driver/front/points on zec_direct: rename one")
mistake("more subscribers than the channel has slots", { { "deploy/vehicle.lua", "slots = 4 }", "slots = 2 }" } },
  "slots = 2 is too small in l2 and l3: 3 subscribers connect to it")
mistake("the ASIL B filter reads the QM driver in place, unsealed",
  { { "apps/ground_filter/io.lua", "wake       = true,", "wake       = true, snapshot = false," } },
  "and ground_filter is ASIL B: in l2, l3 and two_apps the channel needs a transport that seals, such as shm_sealed")
mistake("plain C on a network transport", { { "deploy/two_apps.lua", 'repr = "protobuf"', 'repr = "c"' } },
  "logger (grpc) carries protobuf, not c")
mistake("an age check on a model without a time",
  { { "apps/object_tracker/io.lua", 'read = { "mode" } }', 'read = { "mode" }, validation = { max_age = "1s" } }' } },
  "max_age compares a time field with the clock, and LidarStatus has none")
mistake("a CRC check on a channel without a CRC", { { "deploy/vehicle.lua", ", crc = true }", " }" } },
  "ego_input checks a CRC, and chassis_gateway/wheels/speeds carries none in l2 and l3: crc = true on the channel")
mistake("a misspelled seal", { { "platform/transports.lua", "seal = true", "sael = true" } },
  "transport shm_sealed has no option 'sael' (did you mean seal?)")
mistake("two processes share a uid", { { "deploy/two_apps.lua", "uid = 1202", "uid = 1201" } },
  "ground_filter and lidar_driver share uid 1201: an allow rule cannot tell them apart")
mistake("an unknown model name", { { "idl/perception/model.lua", "position  = Vec3,", "position  = Vec4," } },
  "idl/perception/model.lua:10: unknown name 'Vec4'")
mistake("an imported name with a typo", { { "idl/perception/model.lua", "q.Temperature,", "q.Temprature," } },
  "'common/quantities' has no 'Temprature'")
mistake("a missing comma", { { "idl/perception/model.lua", "range = {0, 127} },", "range = {0, 127} } " } },
  "'}' expected")
mistake("a spec that reaches for the operating system",
  { { "deploy/l2.lua", "local vehicle", 'os.execute("true")\nlocal vehicle' } }, "unknown name 'os'")
mistake("a spec that never ends", { { "deploy/l3.lua", "local vehicle", "while true do end\nlocal vehicle" } },
  "the spec runs too long")
mistake("room on a placeholder channel",
  { { "deploy/two_apps.lua", 'repr = "protobuf", transport = "logger" }', 'repr = "protobuf", transport = "logger", '
      .. "history = 1 }" } },
  "history is an option of zec_direct channels; logger (grpc) is a placeholder")
mistake("one publisher, two channels in shared memory",
  { { "deploy/two_apps.lua", 'repr = "protobuf", transport = "logger" }', 'repr = "columns", transport = "shm", '
      .. "slots = 1 }" } },
  "publisher scan_writer writes one buffer, and lidar_driver/front/points and log:lidar_driver/front/points are both "
  .. "on zec_direct in two_apps")
mistake("a field that C++ reserves", { { "idl/perception/model.lua", "valid     = bool,", "class     = bool," } },
  "perception.Point: the field class is reserved in C++")
mistake("two fields that become one name in C++",
  { NESTED[1], NESTED[2], NESTED[3],
    { "idl/perception/model.lua", "  origin  = Vec3,", "  origin  = Vec3,\n  origin_x = q.Length," },
    { "idl/perception/repr.lua", '["origin.x"] = f32,', '["origin.x"] = f32, origin_x = f32,' },
    { "idl/perception/repr.lua", '"origin.x", "origin.y"', '"origin.x", "origin_x", "origin.y"' } },
  "perception.PointCloud.columns: the fields origin.x and origin_x both become origin_x()")

mistake("a bit that is not in a column", { { "idl/perception/repr.lua", "quality = f32", "quality = bit" } },
  "quality: bit packs the elements of a column; a field of its own takes u8")

print(string.format("\n%d test(s), %d failed", ran, failed))
os.exit(failed == 0 and 0 or 1)
