-- A vehicle with drive modes. They also go to the data logger: protobuf over gRPC, a placeholder.
deploy "premium" {
  channel "chassis/wheel_speed"    { model = "WheelSpeed", transport = "shm" },
  channel "vehicle/drive_mode"     { model = "DriveMode", transport = "shm" },
  channel "log:vehicle/drive_mode" { model = "DriveMode", repr = "protobuf", transport = "logger" },
  process "vehicle_state" { integrity = "B",  uid = 1009 },
  process "dashboard"     { integrity = "QM", uid = 1010 },
}
