deploy "features" {
  channel "test/readings"     { model = "Reading", transport = "shm", crc = true },
  channel "net:test/readings" { model = "Reading", repr = "protobuf", transport = "net" },
  channel "test/clouds"       { model = "Cloud", repr = "columns", transport = "shm" },
  channel "test/status"       { model = "Status", transport = "shm", history = 2 },
  process "source" { integrity = "B", uid = 61001 },
  process "peer"   { integrity = "B", uid = 61002 },
  process "guard"  { integrity = "D", uid = 61003 },
}
