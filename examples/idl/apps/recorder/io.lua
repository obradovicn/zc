-- apps/recorder/io.lua · owner: tooling team
app "recorder"

subscriber "record_points" {
  channel = "lidar_driver/front/points", delivery = "queue", backlog = 4,  -- rides out 0.4 s of disk stalls
}
