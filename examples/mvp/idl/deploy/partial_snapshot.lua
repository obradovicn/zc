-- The cloud as columns. The checker, developed to ASIL B, reads a QM writer: it copies the header and the
-- one column it reads, not the whole cloud.
deploy "partial_snapshot" {
  channel "perception/lidar/points" { model = "PointCloud", repr = "columns", transport = "shm" },
  process "cloud_writer"  { integrity = "QM", uid = 1003 },
  process "cloud_checker" { integrity = "B",  uid = 1005 },
}
