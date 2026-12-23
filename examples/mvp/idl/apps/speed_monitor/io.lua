app "speed_monitor"
subscriber "checked_speeds" {
  channel    = "chassis/wheel_speed",
  delivery   = "queue", backlog = 8,                          -- every sample, in order
  validation = { max_age = "1s", range = true, crc = true },  -- a sample that fails is not given to the code
}
