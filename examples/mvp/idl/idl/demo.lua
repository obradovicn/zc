-- idl/demo.lua: the models of the MVPs of the IDL layer (examples/mvp/*.cpp).
namespace "demo"

local stamp  = time { resolution = "1ns", clock = "vehicle" }
local health = enum { ok = 0, degraded = 1, failed = 2 }
local length = real { unit = "m", range = {-1000, 1000}, precision = 1e-3 }
local speed  = real { unit = "m/s", range = {-100, 100}, precision = 0.01 }

model "Vec3" { x = length, y = length, z = length }

-- Fixed size: 32 bytes in plain C, read in place.
model "WheelSpeed" {
  stamp   = stamp,
  speed   = model "PerWheel" { fl = speed, fr = speed, rl = speed, rr = speed },
  health  = health,
  counter = integer { range = {0, 0xFFFFFFFF} },
}

-- Up to 4096 points, 16 detections and a 64-character source: plain C keeps room for the maximum.
model "Detection" { position = Vec3, confidence = real { range = {0, 1}, precision = 1e-3 }, health = health }

model "PointCloud" {
  stamp      = stamp,
  origin     = Vec3,
  points     = list(Vec3) { max = 4096 },
  detections = list(Detection) { max = 16 },
  source     = text { charset = "ascii", max = 64 },
}

-- Changes rarely: a reader that starts late must still learn the current mode, and the last changes.
model "DriveMode" {
  stamp   = stamp,
  mode    = enum { parked = 0, manual = 1, assisted = 2 },
  counter = integer { range = {0, 0xFFFFFFFF} },
}
