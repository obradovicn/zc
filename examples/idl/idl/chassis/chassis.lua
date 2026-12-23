-- idl/chassis/chassis.lua · owner: chassis team
-- A small model needs no more: its plain C layout is its representation in shared memory.
namespace "chassis"
local q = import "common/quantities"

local function per_wheel(kind)                                -- Lua as a macro language
  local fields = {}
  for _, wheel in ipairs { "fl", "fr", "rl", "rr" } do fields[wheel] = kind end
  return fields
end

model "WheelSpeeds" {
  stamp = q.Timestamp,
  speed = model "PerWheel" (per_wheel(q.Speed)),
}
