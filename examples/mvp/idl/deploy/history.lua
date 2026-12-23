-- The writer keeps the last three changes of the drive mode for readers that start late.
deploy "history" {
  channel "vehicle/drive_mode" { model = "DriveMode", transport = "shm", history = 3 },
  process "mode_writer" { integrity = "B", uid = 1006 },
  process "mode_reader" { integrity = "B", uid = 1007 },
}
