-- A vehicle without drive modes: the channel is not declared, so the ends that name it are unconnected.
deploy "base" {
  channel "chassis/wheel_speed" { model = "WheelSpeed", transport = "shm" },
  process "vehicle_state" { integrity = "B",  uid = 1009 },
  process "dashboard"     { integrity = "QM", uid = 1010 },
}
