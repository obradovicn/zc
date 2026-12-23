-- The integrity of the source: reads in place.
app "peer"
subscriber "reading_in" { channel = "test/readings", validation = { max_age = "1s", range = true, crc = true } }
subscriber "cloud_in"   { channel = "test/clouds", read = { "stamp", "points[].x", "points[].ok", "label" },
                          validation = { range = true } }
subscriber "status_in"  { channel = "test/status", delivery = "queue", backlog = 3 }
subscriber "net_in"     { channel = "net:test/readings" }             -- a placeholder
