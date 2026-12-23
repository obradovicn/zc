deploy "variable_size" {
  channel "perception/lidar/points" { model = "PointCloud", transport = "shm" },
  process "cloud_writer" { integrity = "QM", uid = 1003 },
  process "cloud_reader" { integrity = "QM", uid = 1004 },
}
