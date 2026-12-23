-- zidl: evaluates every spec file under a root, checks them together, and writes a report or the generated
-- C++ of a deployment. Findings go to stderr, and the exit code is 1. Needs Lua 5.4.
--
--   lua zidl.lua <root> check
--   lua zidl.lua <root> generate <deployment> <outdir>  models.hpp, channels.hpp and <app>/io.hpp
--   lua zidl.lua <root> show <deployment> <file>        one generated file, to stdout
--   lua zidl.lua <root> sizing <deployment>             what an integrator reviews
--   lua zidl.lua <root> flow <deployment> <channel>     who reads each field
--   lua zidl.lua <root> layout <representation>         where every byte goes
--   lua zidl.lua <root> cost <representation> <list>    cache lines per subscriber and layout
--   lua zidl.lua <root> impact <root before>            what a change does to every deployment
--   lua zidl.lua <root> facts <deployment>              the numbers the documentation quotes
package.path = arg[0]:gsub("[^/]+$", "") .. "?.lua;" .. package.path
local check, report, cpp = require "check", require "report", require "cpp"

if _VERSION ~= "Lua 5.4" then
  io.stderr:write("zidl needs Lua 5.4, not " .. _VERSION .. "\n")
  os.exit(2)
end

local function load(root)
  local S = check.load(root)
  if #S.errors > 0 then
    table.sort(S.errors)
    io.stderr:write(table.concat(S.errors, "\n"), "\n")
    os.exit(1)
  end
  return S
end

local function need(value, what)
  if value == nil then
    io.stderr:write("zidl: " .. what .. " is missing\n")
    os.exit(2)
  end
  return value
end

local function deployment(S, name)
  if not S.deployments[need(name, "the deployment")] then
    io.stderr:write("zidl: no deployment is called " .. name .. "\n")
    os.exit(2)
  end
  return name
end

local root, command = arg[1], arg[2]
if not root or not command then
  io.stderr:write("usage: lua zidl.lua <root> <command> [arguments]\n")
  os.exit(2)
end
local S = load(root)
if command == "check" then
  io.write("no findings\n")
elseif command == "generate" then
  cpp.generate(S, deployment(S, arg[3]), need(arg[4], "the output directory"))
elseif command == "show" then
  local text = cpp.files(S, deployment(S, arg[3]))[need(arg[4], "the file")]
  if not text then
    io.stderr:write("zidl: " .. arg[3] .. " generates no " .. arg[4] .. "\n")
    os.exit(2)
  end
  io.write(text)
elseif command == "impact" then
  io.write(report.impact(load(need(arg[3], "the root before")), S))
elseif command == "sizing" or command == "facts" then
  io.write(report[command](S, deployment(S, arg[3])))
elseif command == "flow" or command == "layout" or command == "cost" then
  io.write(report[command](S, need(arg[3], "the argument"), arg[4]))
else
  io.stderr:write("zidl: no command " .. command .. "\n")
  os.exit(2)
end
