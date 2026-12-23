-- Only uid 61002, the uid of speed_reader in this vehicle, may join the channel, and only in its slot.
-- No user of a build machine is expected to have these uids.
deploy "slot_table" {
  channel "chassis/wheel_speed" { model = "WheelSpeed", transport = "shm" },
  process "speed_writer" { integrity = "B", uid = 61001 },
  process "speed_reader" { integrity = "B", uid = 61002 },
}
