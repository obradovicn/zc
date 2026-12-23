-- The same apps as in typed, but the reader is developed to ASIL D: it takes snapshots.
deploy "mixed_integrity" {
  channel "chassis/wheel_speed" { model = "WheelSpeed", transport = "shm" },
  process "speed_writer" { integrity = "B", uid = 1001 },
  process "speed_reader" { integrity = "D", uid = 1002 },
}
