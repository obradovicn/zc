-- idl/demo_columns.lua: PointCloud laid out as columns, for readers that need only some of its fields.
-- A column per field of a point, so that a reader of the heights reads one contiguous array.
namespace "demo"

repr "PointCloud.columns" {
  fields = {
    stamp        = u64,
    ["origin.x"] = f32, ["origin.y"] = f32, ["origin.z"] = f32,
    points       = columns { capacity = 4096, order = { "x", "y", "z" }, fields = { x = f32, y = f32, z = f32 } },
    detections   = columns {
      capacity = 16,
      order    = { "position.x", "position.y", "position.z", "confidence", "health" },
      fields   = { position = { x = f32, y = f32, z = f32 }, confidence = unorm16, health = u8 },
    },
    source       = inline_text(64),
  },
  hot  = { "stamp", "origin.x", "origin.y", "origin.z", "points" },
  cold = { "detections", "source" },
}
