"""Tests for zidl.py: run with  python3 -m unittest test_zidl  (from this directory)."""
import pathlib
import tempfile
import unittest

import zidl

HEADER = "package demo;\n"


def generate(text):
    return zidl.generate(zidl.Parser(HEADER + text).parse(), "test.zidl")


def model(text):
    return zidl.Model(zidl.Parser(HEADER + text).parse())


class Rejects(unittest.TestCase):
    def assertRejected(self, text, fragment):
        with self.assertRaises(zidl.ZidlError) as ctx:
            generate(text)
        self.assertIn(fragment, str(ctx.exception))

    def test_bool_is_not_a_field_type(self):
        self.assertRejected("struct S { bool flag; }", "bool is not allowed")

    def test_unknown_and_duplicate_names(self):
        self.assertRejected("struct S { Missing m; }", "unknown type")
        self.assertRejected("struct S { u8 a; u8 a; }", "declared twice")
        self.assertRejected("struct S { u8 a; } struct S { u8 b; }", "declared twice")

    def test_keywords_cannot_be_names(self):
        self.assertRejected("struct class { u8 a; }", "reserved word")

    def test_enum_values_must_fit_and_be_unique(self):
        self.assertRejected("enum E : u8 { a = 256 }", "does not fit")
        self.assertRejected("enum E : u8 { a = 1, b = 1 }", "repeats")

    def test_variable_parts_cannot_be_arrays_or_nested_directly(self):
        self.assertRejected("struct S { string<4> s[2]; }", "arrays of sequences")
        self.assertRejected("struct S { sequence<string<4>, 2> s; }", "cannot hold sequences")

    def test_topic_names_follow_the_rules(self):
        base = "struct S { u8 a; } topic T : S { name = \"%s\"; subscribers = 1; grant = 1; working = 1; }"
        for bad, why in [("speed", "must start"), ("/speed", "2 to 8"), ("/Chassis/speed", "lowercase"),
                         ("/zc/internal", "reserved"), ("/a//b", "empty segment")]:
            self.assertRejected(base % bad, why)

    def test_pool_below_the_isolation_minimum(self):
        self.assertRejected("struct S { u8 a; } topic T : S { name = \"/a/b\"; subscribers = 2; "
                            "grant = 2; working = 1; pool = 4; }", "isolation minimum")


class Layout(unittest.TestCase):
    def test_natural_alignment_like_the_compiler(self):
        lay = model("struct S { u8 a; u64 b; u16 c; }").layouts["S"]
        self.assertEqual(lay["offsets"], [("a", 0), ("b", 8), ("c", 16)])
        self.assertEqual((lay["size"], lay["align"]), (24, 8))

    def test_sequences_are_two_u32(self):
        lay = model("struct S { u8 a; sequence<u64, 4> b; }").layouts["S"]
        self.assertEqual(lay["offsets"], [("a", 0), ("b", 4)])
        self.assertEqual(lay["size"], 12)

    def test_buffer_covers_fixed_and_worst_case_variable_parts(self):
        code = generate("struct S { u64 t; sequence<u32, 10> v; string<5> s; } "
                        "topic T : S { name = \"/a/b\"; subscribers = 1; grant = 1; working = 1; }")
        # fixed 24 + (3 + 40) + 5 = 72, rounded to the cache line
        self.assertIn("kBufferSize = 128;", code)

    def test_sealed_topics_get_page_sized_buffers(self):
        code = generate("struct S { u8 a; } topic T : S { name = \"/a/b\"; subscribers = 1; "
                        "grant = 1; working = 1; seal = true; }")
        self.assertIn("kBufferSize = 4096;", code)
        self.assertIn("kSealPublished = true;", code)


class Identity(unittest.TestCase):
    def type_id(self, struct):
        code = generate(struct + " topic T : S { name = \"/a/b\"; subscribers = 1; grant = 1; working = 1; }")
        return next(line for line in code.splitlines() if "kTypeId" in line)

    def test_any_change_that_matters_changes_the_type_id(self):
        base = self.type_id("struct S { u32 a; }")
        self.assertEqual(base, self.type_id("struct S { u32 a; }"))
        self.assertNotEqual(base, self.type_id("struct S { u32 b; }"))   # renamed field
        self.assertNotEqual(base, self.type_id("struct S { i32 a; }"))   # other type
        self.assertNotEqual(base, self.type_id("struct S { u32 a[2]; }"))


class Check(unittest.TestCase):
    def test_check_mode_detects_a_stale_header(self):
        with tempfile.TemporaryDirectory() as tmp:
            src = pathlib.Path(tmp, "a.zidl")
            out = pathlib.Path(tmp, "a.hpp")
            src.write_text(HEADER + "struct S { u8 a; }")
            self.assertEqual(zidl.main([str(src), "-o", str(out)]), 0)
            self.assertEqual(zidl.main([str(src), "-o", str(out), "--check"]), 0)
            src.write_text(HEADER + "struct S { u16 a; }")
            self.assertEqual(zidl.main([str(src), "-o", str(out), "--check"]), 1)


if __name__ == "__main__":
    unittest.main()
