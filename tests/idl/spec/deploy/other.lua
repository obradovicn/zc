deploy "other" {
  channel "test/spare" { model = "Status", transport = "shm", slots = 1 },
  process "source" { integrity = "QM", uid = 61001 },
}
