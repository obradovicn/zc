-- Above the integrity of the source: takes snapshots.
app "guard"
subscriber "reading_copy" { channel = "test/readings", hold = 2, validation = { range = true } }
subscriber "cloud_copy"   { channel = "test/clouds", read = { "stamp", "points[].x", "weights" },
                            validation = { max_age = "1s", range = true } }
subscriber "status_copy"  { channel = "test/status", delivery = "queue", backlog = 3 }
