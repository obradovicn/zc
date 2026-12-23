-- deploy/two_apps.lua · owner: system integration
-- The smallest deployment: a lidar driver, a ground filter, and the data logger.
deploy "two_apps" {
  channel "lidar_driver/front/points"     { model = "PointCloud", repr = "columns",  transport = "shm" },
  channel "log:lidar_driver/front/points" { model = "PointCloud", repr = "protobuf", transport = "logger" },
  process "lidar_driver"  { integrity = "QM", uid = 1201 },
  process "ground_filter" { integrity = "B",  uid = 1202 },
}
