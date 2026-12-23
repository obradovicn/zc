-- Both apps developed to ASIL B: the reader reads the writer's struct in place.
deploy "typed" {
  channel "chassis/wheel_speed" { model = "WheelSpeed", transport = "shm" },
  process "speed_writer" { integrity = "B", uid = 1001 },
  process "speed_reader" { integrity = "B", uid = 1002 },
}
