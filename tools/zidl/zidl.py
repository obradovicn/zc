#!/usr/bin/env python3
"""zidl: C++ sample types and topic descriptions for zc::direct from a small IDL.

usage: zidl.py INPUT.zidl -o OUTPUT.hpp [--check]

  --check   do not write; exit 1 when OUTPUT is not what INPUT generates

Language (see zc_direct.html in zec_docs, section "IDL"):

  package demo.sensors;                      // C++ namespace demo::sensors

  enum Health : u8 { ok = 0, degraded = 1 }  // fixed underlying type

  struct Vec3 { f32 x; f32 y; f32 z; }

  struct Cloud {
    u64 stamp_ns;
    Vec3 origin;
    u8 flags[4];                             // fixed array
    sequence<Vec3, 4096> points;             // at most 4096, behind the fixed part
    string<64> source;                       // at most 64 bytes of UTF-8
  }

  topic CloudTopic : Cloud {
    name = "/perception/lidar/points";       // naming rules: topic_name.hpp
    subscribers = 2; grant = 2; working = 2; // ring, pool, seal, integrity optional
    integrity = B;                           // QM, A, B, C, D
  }

Every field type is one for which every byte pattern is a valid value, so a
sample from a faulty publisher can be wrong but never undefined: there is no
bool (use u8) and enums are checked by the generated validate().
"""
import argparse
import pathlib
import re
import sys

PRIMITIVES = {  # name: (size, C++ type); alignment == size
    "u8": (1, "std::uint8_t"), "u16": (2, "std::uint16_t"),
    "u32": (4, "std::uint32_t"), "u64": (8, "std::uint64_t"),
    "i8": (1, "std::int8_t"), "i16": (2, "std::int16_t"),
    "i32": (4, "std::int32_t"), "i64": (8, "std::int64_t"),
    "f32": (4, "float"), "f64": (8, "double"), "char": (1, "char"),
}
ENUM_BASES = {"u8", "u16", "u32", "i8", "i16", "i32"}
INTEGRITY = {"QM": "kQM", "A": "kA", "B": "kB", "C": "kC", "D": "kD"}
CPP_KEYWORDS = set("""alignas alignof and asm auto bitand bitor bool break case catch char
char16_t char32_t class compl const constexpr const_cast continue decltype default delete
do double dynamic_cast else enum explicit export extern false float for friend goto if
inline int long mutable namespace new noexcept not nullptr operator or private protected
public register reinterpret_cast return short signed sizeof static static_assert
static_cast struct switch template this thread_local throw true try typedef typeid
typename union unsigned using virtual void volatile wchar_t while xor""".split())
CACHE_LINE = 64
PAGE = 4096
SEQ_SIZE, SEQ_ALIGN = 8, 4  # zc::direct::Seq<T>: two uint32


class ZidlError(Exception):
    pass


# ---------------------------------------------------------------------------------------
# Lexer and parser

TOKEN = re.compile(r"""
    (?P<ws>\s+) | (?P<comment>//[^\n]*|/\*.*?\*/) |
    (?P<string>"[^"\n]*") | (?P<ident>[A-Za-z_][A-Za-z0-9_]*) |
    (?P<number>0x[0-9A-Fa-f]+|\d+) | (?P<punct>[{}();:<>,\[\]=.])""", re.X | re.S)


def tokenize(text):
    pos, line = 0, 1
    while pos < len(text):
        m = TOKEN.match(text, pos)
        if not m:
            raise ZidlError(f"line {line}: unexpected character {text[pos]!r}")
        kind, value = m.lastgroup, m.group()
        if kind not in ("ws", "comment"):
            yield kind, value, line
        line += value.count("\n")
        pos = m.end()
    yield "eof", "", line


class Parser:
    def __init__(self, text):
        self.tokens = list(tokenize(text))
        self.i = 0
        self.package = []
        self.enums, self.structs, self.topics = {}, {}, {}
        self.order = []  # declaration order of enums and structs

    def peek(self):
        return self.tokens[self.i]

    def next(self):
        tok = self.tokens[self.i]
        self.i += 1
        return tok

    def error(self, message, tok=None):
        tok = tok or self.peek()
        return ZidlError(f"line {tok[2]}: {message}")

    def expect(self, value=None, kind=None):
        tok = self.next()
        if (value is not None and tok[1] != value) or (kind is not None and tok[0] != kind):
            raise self.error(f"expected {value or kind}, found {tok[1] or 'end of file'!r}", tok)
        return tok

    def accept(self, value):
        if self.peek()[1] == value:
            self.i += 1
            return True
        return False

    def identifier(self, what):
        tok = self.expect(kind="ident")
        if tok[1] in CPP_KEYWORDS or tok[1] in PRIMITIVES:
            raise self.error(f"{what} {tok[1]!r} is a reserved word", tok)
        return tok[1]

    def number(self):
        tok = self.expect(kind="number")
        return int(tok[1], 0)

    def parse(self):
        while self.peek()[0] != "eof":
            word = self.expect(kind="ident")
            if word[1] == "package":
                self.parse_package()
            elif word[1] == "enum":
                self.parse_enum()
            elif word[1] == "struct":
                self.parse_struct()
            elif word[1] == "topic":
                self.parse_topic()
            else:
                raise self.error(f"expected package, enum, struct or topic, found {word[1]!r}", word)
        if not self.package:
            raise ZidlError("missing 'package' declaration")
        return self

    def declare(self, name, tok):
        if name in self.enums or name in self.structs or name in self.topics:
            raise self.error(f"{name!r} is declared twice", tok)

    def parse_package(self):
        if self.package:
            raise self.error("only one package per file")
        self.package = [self.identifier("package segment")]
        while self.accept("."):
            self.package.append(self.identifier("package segment"))
        self.expect(";")

    def parse_enum(self):
        tok = self.peek()
        name = self.identifier("enum")
        self.declare(name, tok)
        self.expect(":")
        base = self.expect(kind="ident")[1]
        if base not in ENUM_BASES:
            raise self.error(f"enum base must be one of {sorted(ENUM_BASES)}")
        self.expect("{")
        members = []
        while not self.accept("}"):
            member = self.identifier("enumerator")
            self.expect("=")
            members.append((member, self.number()))
            if not self.accept(","):
                self.expect("}")
                break
        if not members:
            raise self.error(f"enum {name} has no enumerators", tok)
        if len({m for m, _ in members}) != len(members) or len({v for _, v in members}) != len(members):
            raise self.error(f"enum {name} repeats an enumerator or a value", tok)
        limit = 1 << (8 * PRIMITIVES[base][0])
        lo, hi = (-limit // 2, limit // 2 - 1) if base.startswith("i") else (0, limit - 1)
        if any(not lo <= v <= hi for _, v in members):
            raise self.error(f"enum {name}: a value does not fit {base}", tok)
        self.enums[name] = {"base": base, "members": members}
        self.order.append(("enum", name))

    def parse_type(self):
        tok = self.expect(kind="ident")
        word = tok[1]
        if word == "sequence":
            self.expect("<")
            elem = self.parse_type()
            if elem["kind"] in ("seq", "str"):
                raise self.error("a sequence cannot hold sequences or strings directly; wrap them in a struct", tok)
            self.expect(",")
            bound = self.number()
            self.expect(">")
            return {"kind": "seq", "elem": elem, "max": self.positive(bound, tok)}
        if word == "string":
            self.expect("<")
            bound = self.number()
            self.expect(">")
            return {"kind": "str", "max": self.positive(bound, tok)}
        if word == "bool":
            raise self.error("bool is not allowed: not every byte is a valid bool; use u8", tok)
        if word in PRIMITIVES:
            return {"kind": "prim", "name": word}
        if word in self.enums:
            return {"kind": "enum", "name": word}
        if word in self.structs:
            return {"kind": "struct", "name": word}
        raise self.error(f"unknown type {word!r} (declare it before use)", tok)

    def positive(self, n, tok):
        if not 0 < n < 2**31:
            raise self.error("a bound must be between 1 and 2^31-1", tok)
        return n

    def parse_struct(self):
        tok = self.peek()
        name = self.identifier("struct")
        self.declare(name, tok)
        self.expect("{")
        fields = []
        while not self.accept("}"):
            ftok = self.peek()
            ftype = self.parse_type()
            fname = self.identifier("field")
            count = None
            if self.accept("["):
                count = self.positive(self.number(), ftok)
                self.expect("]")
                if ftype["kind"] in ("seq", "str"):
                    raise self.error("arrays of sequences or strings are not allowed; wrap them in a struct", ftok)
            self.expect(";")
            if any(f["name"] == fname for f in fields):
                raise self.error(f"field {fname!r} is declared twice", ftok)
            fields.append({"name": fname, "type": ftype, "count": count})
        if not fields:
            raise self.error(f"struct {name} has no fields", tok)
        self.structs[name] = {"fields": fields}
        self.order.append(("struct", name))

    def parse_topic(self):
        tok = self.peek()
        name = self.identifier("topic")
        self.declare(name, tok)
        self.expect(":")
        ttok = self.peek()
        tname = self.expect(kind="ident")[1]
        if tname not in self.structs:
            raise self.error(f"topic type {tname!r} is not a struct", ttok)
        self.expect("{")
        props = {}
        while not self.accept("}"):
            ptok = self.expect(kind="ident")
            key = ptok[1]
            self.expect("=")
            vtok = self.next()
            self.expect(";")
            if key in props:
                raise self.error(f"property {key!r} is set twice", ptok)
            props[key] = (vtok, ptok)
        self.topics[name] = {"type": tname, "props": props, "tok": tok}


# ---------------------------------------------------------------------------------------
# Layout model: must agree with the C++ compiler; the generated header asserts it does.

def align_up(n, a):
    return (n + a - 1) // a * a


class Model:
    def __init__(self, parser):
        self.p = parser
        self.layouts = {}
        for kind, name in parser.order:
            if kind == "struct":
                self.layouts[name] = self.layout(name)

    def size_align(self, t):
        k = t["kind"]
        if k == "prim":
            size = PRIMITIVES[t["name"]][0]
            return size, size
        if k == "enum":
            size = PRIMITIVES[self.p.enums[t["name"]]["base"]][0]
            return size, size
        if k == "struct":
            lay = self.layouts[t["name"]]
            return lay["size"], lay["align"]
        return SEQ_SIZE, SEQ_ALIGN

    def layout(self, name):
        offset, align, fields = 0, 1, []
        for f in self.p.structs[name]["fields"]:
            size, a = self.size_align(f["type"])
            offset = align_up(offset, a)
            fields.append((f["name"], offset))
            offset += size * (f["count"] or 1)
            align = max(align, a)
        return {"size": align_up(offset, align), "align": align, "offsets": fields}

    def dynamic_bytes(self, t):
        """Most bytes the variable parts of one value of type t can take."""
        k = t["kind"]
        if k == "str":
            return t["max"]
        if k == "seq":
            size, a = self.size_align(t["elem"])
            return (a - 1) + t["max"] * (size + self.dynamic_bytes(t["elem"]))
        if k == "struct":
            return sum(self.dynamic_bytes(f["type"]) * (f["count"] or 1)
                       for f in self.p.structs[t["name"]]["fields"])
        return 0

    def canonical(self, t):
        k = t["kind"]
        if k == "prim":
            return t["name"]
        if k == "str":
            return f"str<{t['max']}>"
        if k == "seq":
            return f"seq<{self.canonical(t['elem'])},{t['max']}>"
        if k == "enum":
            e = self.p.enums[t["name"]]
            members = ",".join(f"{m}={v}" for m, v in e["members"])
            return f"enum {self.qualified(t['name'])}:{e['base']}{{{members}}}"
        fields = ";".join(
            f"{self.canonical(f['type'])}{'[%d]' % f['count'] if f['count'] else ''} {f['name']}"
            for f in self.p.structs[t["name"]]["fields"])
        return f"struct {self.qualified(t['name'])}{{{fields}}}"

    def qualified(self, name):
        return ".".join(self.p.package + [name])


def fnv1a64(text):
    h = 14695981039346656037
    for byte in text.encode():
        h = ((h ^ byte) * 1099511628211) & 0xFFFFFFFFFFFFFFFF
    return h


def check_topic_name(name):
    """Same rules as zc/direct/topic_name.hpp."""
    if not name.startswith("/"):
        return "must start with '/'"
    if len(name) > 95:
        return "longer than 95 characters"
    if name.startswith("/zc/"):
        return "the /zc/ prefix is reserved"
    segments = name[1:].split("/")
    for s in segments:
        if not s:
            return "empty segment"
        if len(s) > 32:
            return "segment longer than 32 characters"
        if not re.fullmatch(r"[a-z][a-z0-9_]*", s):
            return f"segment {s!r}: lowercase letter first, then [a-z0-9_]"
    if not 2 <= len(segments) <= 8:
        return "needs 2 to 8 segments"
    return None


# ---------------------------------------------------------------------------------------
# Code generation

def cpp_type(model, t):
    k = t["kind"]
    if k == "prim":
        return PRIMITIVES[t["name"]][1]
    if k in ("enum", "struct"):
        return t["name"]
    if k == "str":
        return "zc::direct::Str"
    return f"zc::direct::Seq<{cpp_type(model, t['elem'])}>"


def needs_validation(model, t):
    k = t["kind"]
    if k in ("seq", "str", "enum"):
        return True
    if k == "struct":
        return any(needs_validation(model, f["type"]) for f in model.p.structs[t["name"]]["fields"])
    return False


def topic_constants(parser, model, name, topic):
    props = topic["props"]

    def get(key, kind, default=None):
        if key not in props:
            if default is None:
                raise ZidlError(f"line {topic['tok'][2]}: topic {name} needs '{key}'")
            return default
        vtok, ptok = props[key]
        if kind == "int":
            if vtok[0] != "number":
                raise ZidlError(f"line {ptok[2]}: '{key}' must be a number")
            return int(vtok[1], 0)
        if kind == "str":
            if vtok[0] != "string":
                raise ZidlError(f"line {ptok[2]}: '{key}' must be a string")
            return vtok[1][1:-1]
        return vtok[1]

    known = {"name", "subscribers", "grant", "working", "ring", "pool", "integrity", "seal"}
    for key, (_, ptok) in props.items():
        if key not in known:
            raise ZidlError(f"line {ptok[2]}: unknown topic property {key!r}")

    topic_name = get("name", "str")
    problem = check_topic_name(topic_name)
    if problem:
        raise ZidlError(f"line {topic['tok'][2]}: topic name {topic_name!r}: {problem}")
    subscribers = get("subscribers", "int")
    grant = get("grant", "int")
    working = get("working", "int")
    if not 1 <= subscribers <= 32 or grant < 1 or working < 1:
        raise ZidlError(f"line {topic['tok'][2]}: topic {name}: subscribers 1..32, grant and working >= 1")
    ring = get("ring", "int", 1 << max(grant - 1, 0).bit_length())
    if ring < grant or ring & (ring - 1) or ring > 0x8000:
        raise ZidlError(f"line {topic['tok'][2]}: topic {name}: ring must be a power of two >= grant")
    integrity = get("integrity", "ident", "QM")
    if integrity not in INTEGRITY:
        raise ZidlError(f"line {topic['tok'][2]}: integrity must be one of {', '.join(INTEGRITY)}")
    seal = get("seal", "ident", "false")
    if seal not in ("true", "false"):
        raise ZidlError(f"line {topic['tok'][2]}: seal must be true or false")
    pool = get("pool", "int", 0)
    if pool and pool < subscribers * grant + working:
        raise ZidlError(f"line {topic['tok'][2]}: pool {pool} is below the isolation minimum "
                        f"{subscribers * grant + working}")

    t = {"kind": "struct", "name": topic["type"]}
    fixed = model.layouts[topic["type"]]["size"]
    need = fixed + model.dynamic_bytes(t)
    buffer = align_up(need, PAGE if seal == "true" else CACHE_LINE)
    if buffer >= 2**32:
        raise ZidlError(f"topic {name}: samples of up to {need} bytes do not fit 32-bit sizes")
    return {"name": topic_name, "subscribers": subscribers, "grant": grant, "working": working,
            "ring": ring, "pool": pool, "integrity": INTEGRITY[integrity], "seal": seal == "true",
            "buffer": buffer, "type_id": fnv1a64(model.canonical(t))}


def generate(parser, source_name):
    model = Model(parser)
    out = []
    w = out.append
    w(f"// Generated by tools/zidl/zidl.py from {source_name}. Do not edit.")
    w("#pragma once")
    w("")
    w("#include <cstddef>")
    w("#include <cstdint>")
    w("#include <string_view>")
    w("")
    w('#include "zc/direct/config/config.hpp"')
    w('#include "zc/direct/config/traits.hpp"')
    w('#include "zc/direct/memory/arena.hpp"')
    w("")
    w(f"namespace {'::'.join(parser.package)} {{")

    for kind, name in parser.order:
        w("")
        if kind == "enum":
            e = parser.enums[name]
            w(f"enum class {name} : {PRIMITIVES[e['base']][1]} {{")
            for member, value in e["members"]:
                w(f"  {member} = {value},")
            w("};")
            continue
        s = parser.structs[name]
        lay = model.layouts[name]
        w(f"struct {name} {{")
        for f in s["fields"]:
            bound = ""
            if f["type"]["kind"] == "seq":
                bound = f"  // at most {f['type']['max']}"
            elif f["type"]["kind"] == "str":
                bound = f"  // at most {f['type']['max']} bytes"
            array = f"[{f['count']}]" if f["count"] else ""
            w(f"  {cpp_type(model, f['type'])} {f['name']}{array};{bound}")
        w("};")
        w(f"static_assert(sizeof({name}) == {lay['size']} && alignof({name}) == {lay['align']},")
        w('              "zidl layout model and compiler disagree");')
        for fname, offset in lay["offsets"]:
            w(f"static_assert(offsetof({name}, {fname}) == {offset});")

    # validate() for every struct that has variable parts or enums, in declaration order
    validated = [name for kind, name in parser.order
                 if kind == "struct" and needs_validation(model, {"kind": "struct", "name": name})]
    for name in validated:
        w("")
        w(f"// Checks what a reader cannot trust in a {name}: variable parts and enum values.")
        w(f"inline bool validate(const {name} &v, const zc::direct::SampleView &view) {{")
        w("  (void)view;")
        for f in parser.structs[name]["fields"]:
            for line in validate_field(model, f, f"v.{f['name']}"):
                w("  " + line)
        w("  return true;")
        w("}")

    for name, topic in parser.topics.items():
        c = topic_constants(parser, model, name, topic)
        w("")
        w(f"struct {name} {{")
        w(f"  using Type = {topic['type']};")
        w(f'  static constexpr std::string_view kName = "{c["name"]}";')
        w(f"  static constexpr std::uint64_t kTypeId = 0x{c['type_id']:016X}ull;")
        w(f"  static constexpr unsigned kSubscribers = {c['subscribers']};")
        w(f"  static constexpr unsigned kGrant = {c['grant']};")
        w(f"  static constexpr unsigned kWorking = {c['working']};")
        w(f"  static constexpr std::uint16_t kRing = {c['ring']};")
        if c["pool"]:
            w(f"  static constexpr unsigned kPool = {c['pool']};")
        w(f"  static constexpr std::size_t kBufferSize = {c['buffer']};")
        w(f"  static constexpr zc::direct::Integrity kIntegrity = zc::direct::Integrity::{c['integrity']};")
        if c["seal"]:
            w("  static constexpr bool kSealPublished = true;")
        if topic["type"] in validated:
            w("  static bool validate(const Type &v, const zc::direct::SampleView &view) {")
            w(f"    return {'::'.join(parser.package)}::validate(v, view);")
            w("  }")
        w("};")

    w("")
    w(f"}} // namespace {'::'.join(parser.package)}")
    w("")
    return "\n".join(out)


def validate_field(model, f, expr):
    """C++ statements that return false when the field (or an element) is invalid."""
    t, count = f["type"], f["count"]
    if count:
        inner = validate_value(model, t, f"{expr}[i]")
        if not inner:
            return []
        return [f"for (std::size_t i = 0; i < {count}; ++i) {{"] + ["  " + s for s in inner] + ["}"]
    return validate_value(model, t, expr)


def validate_value(model, t, expr):
    k = t["kind"]
    if k == "enum":
        e = model.p.enums[t["name"]]
        cases = " && ".join(f"{expr} != {t['name']}::{m}" for m, _ in e["members"])
        return [f"if ({cases})", "  return false;"]
    if k == "struct":
        if needs_validation(model, t):
            return [f"if (!validate({expr}, view))", "  return false;"]
        return []
    if k == "str":
        return [f"if (!view.check({expr}, {t['max']}))", "  return false;"]
    if k == "seq":
        inner = validate_value(model, t["elem"], "e")
        if not inner:
            return [f"if (!view.check({expr}, {t['max']}))", "  return false;"]
        # Read the field once: a second read could see something else.
        return ["{",
                f"  const auto elements = view.view({expr}, {t['max']});",
                "  if (!elements)",
                "    return false;",
                "  for (const auto &e : *elements) {"] + \
               ["    " + s for s in inner] + ["  }", "}"]
    return []


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("input", type=pathlib.Path)
    ap.add_argument("-o", "--output", type=pathlib.Path, required=True)
    ap.add_argument("--check", action="store_true")
    args = ap.parse_args(argv)
    try:
        parser = Parser(args.input.read_text()).parse()
        code = generate(parser, args.input.name)
    except ZidlError as e:
        print(f"{args.input}: {e}", file=sys.stderr)
        return 2
    if args.check:
        current = args.output.read_text() if args.output.exists() else ""
        if current != code:
            print(f"{args.output} is out of date; regenerate it from {args.input}", file=sys.stderr)
            return 1
        return 0
    args.output.write_text(code)
    return 0


if __name__ == "__main__":
    sys.exit(main())
