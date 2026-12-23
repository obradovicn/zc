-- apps/ground_filter/io.lua · owner: ground filter team (ASIL B)
app "ground_filter"

subscriber "ground_input" {                                   -- the newest scan, one held: the defaults
  channel    = "lidar_driver/front/points",
  wake       = true,                                          -- sleep until a scan comes
  read       = { "stamp", "points[].position.z", "points[].valid" },
  validation = { max_age = "150ms", range = true },           -- a scan that fails is not used
}
