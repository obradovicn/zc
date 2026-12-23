-- apps/object_tracker/io.lua · owner: tracking team
app "object_tracker"

subscriber "tracker_input" {
  channel    = "lidar_driver/front/points",
  hold       = 2,                                             -- keeps the previous scan for motion
  read       = { "stamp", "points[].position", "points[].intensity", "points[].valid", "quality" },
  validation = { max_age = "150ms" },
}

subscriber "ego_input" {
  channel    = "chassis_gateway/wheels/speeds",
  delivery   = "queue", backlog = 10,                         -- integrates every sample: none may be lost
  validation = { max_age = "30ms", crc = true },
}

subscriber "status_input" { channel = "lidar_driver/front/status", read = { "mode" } }
