-- apps/lidar_driver/io.lua · owner: lidar driver team
-- What the driver publishes. A publisher writes the whole sample: setting every field is its own concern.
app "lidar_driver"

publisher "scan_writer" {                                     -- one write, two channels
  channel = { "lidar_driver/front/points", "log:lidar_driver/front/points" },
  rate    = "10Hz",
}
publisher "status_writer" { channel = "lidar_driver/front/status" }
