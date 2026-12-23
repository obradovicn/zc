-- The channel carries a CRC after each sample; the monitor checks it, the age and the ranges.
deploy "checks" {
  channel "chassis/wheel_speed" { model = "WheelSpeed", transport = "shm", crc = true },
  process "speed_writer"  { integrity = "B", uid = 1001 },
  process "speed_monitor" { integrity = "B", uid = 1008 },
}
