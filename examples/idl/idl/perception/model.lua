-- idl/perception/model.lua · owner: perception interface owner
-- What the data is: kinds, limits, units. No bytes: every model has a plain C layout, and
-- representations can add others.
namespace "perception"
local q = import "common/quantities"

model "Vec3" { x = q.Length, y = q.Length, z = q.Length }

model "Point" {
  position  = Vec3,
  intensity = real    { range = {0, 1}, precision = 1e-4 },   -- reflectivity, normalised
  ring      = integer { range = {0, 127} },                   -- which of the 128 lasers fired
  valid     = bool,                                           -- false: no echo for this firing
}

model "PointCloud" {
  stamp   = q.Timestamp,                                      -- start of the scan
  frame   = text { charset = "ascii", max = 32 },             -- coordinate frame, e.g. "lidar_front"
  points  = list(Point) { max = 128 * 1024 },                 -- 128 lasers x 1024 azimuth steps
  blocked = map(integer { range = {0, 127} }, q.Ratio) { max = 128 }, -- laser -> share blocked by dirt
  quality = optional(q.Ratio),                                -- absent until the self-test has run
}

model "LidarStatus" {
  mode        = enum { standby = 0, scanning = 1, degraded = 2, failed = 3 },
  temperature = q.Temperature,
  scans       = q.Counter,                                    -- scans since power-up
}
