app "source"
publisher "reading_out" { channel = { "test/readings", "net:test/readings" } }
publisher "cloud_out"   { channel = "test/clouds" }
publisher "status_out"  { channel = "test/status" }
publisher "spare_out"   { channel = "test/spare" }                    -- only in deployment "other"
