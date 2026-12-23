-- idl/test.lua: models that use every kind, for the tests of zc::idl.
namespace "test"

local stamp = time { resolution = "1ns", clock = "test" }

model "Pose" { x = real { range = {-100, 100}, precision = 0.01 }, y = real { range = {-100, 100}, precision = 0.01 } }

model "Reading" {
  stamp = stamp,
  value = real { range = {0, 100}, precision = 0.01 },
  level = enum { low = 0, mid = 1, high = 2 },
  flag  = bool,
  name  = text { charset = "ascii", max = 8 },
  poses = list(Pose) { max = 4 },
  gains = map(integer { range = {0, 9} }, real { range = {0, 1}, precision = 1e-3 }) { max = 4 },
  extra = optional(integer { range = {-5, 5} }),
}

model "Cloud" {
  stamp   = stamp,
  points  = list(model "Pt" { x = real { range = {-10, 10}, precision = 1e-3 },
                              i = real { range = {0, 1}, precision = 1e-3 }, ok = bool }) { max = 64 },
  label   = text { charset = "ascii", max = 16 },
  weights = map(integer { range = {0, 200} }, real { range = {0, 1}, precision = 1e-3 }) { max = 8 },
}

repr "Cloud.columns" {
  fields = {
    stamp   = u64,
    points  = columns { capacity = 64, order = { "x", "i", "ok" }, fields = { x = f32, i = unorm16, ok = bit } },
    label   = inline_text(16),
    weights = sorted_columns { capacity = 8, key = u8, value = unorm16 },
  },
  hot  = { "stamp", "points" },
  cold = { "label", "weights" },
}

model "Status" { stamp = stamp, count = integer { range = {0, 1000000} } }
