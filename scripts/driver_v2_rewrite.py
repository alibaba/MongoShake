#!/usr/bin/env python3
"""Mechanical mongo-driver v1 -> v2 rewrite. Idempotent; --apply to write.

Only three transformations, all mechanical:
  1. import path  go.mongodb.org/mongo-driver/...  ->  .../mongo-driver/v2/...
  2. selector     primitive.X  ->  bson.X      (and drop the primitive import)
  3. selector     bsontype.X   ->  bson.X      (and drop the bsontype import)

Symbol rewrites use `gofmt -r`, which is AST-based, so comments and strings are
never touched -- with one measured exception: gofmt drops a trailing comment that
sits directly on a `case` clause whose expression it rewrites. Those are restored
verbatim (see restore_case_comments). Import surgery is line-based: it only edits
lines carrying a driver import path.

Both modes run the *same* transform() over the file text; --apply only decides
whether the result is written back. The dry run therefore reports exactly what
--apply would do, and never touches the working tree.

`gofmt -r` takes ONE rule per invocation (it is a plain string flag, so a second
-r silently replaces the first). The rules are chained instead: each one reads
the previous rule's output on stdin and writes its own on stdout.
"""
import difflib
import os
import re
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
APPLY = "--apply" in sys.argv

# Every primitive symbol the repo uses (measured on the pre-flip head).
# primitive.CompareTimestamp is deliberately NOT here: it has no v2 equivalent.
# Its only remaining use is the compile tripwire in oplog/timestamp_compare_test.go,
# which the flip stage removes by hand (see the plan's semantic residue list).
PRIMITIVE_SYMBOLS = [
    "A", "Binary", "CodeWithScope", "D", "DateTime", "Decimal128", "E",
    "MaxKey", "MinKey", "NewDateTimeFromTime", "NewDecimal128", "NewObjectID",
    "ObjectID", "ObjectIDFromHex", "Regex", "Timestamp", "Undefined",
]
# bsontype constants are NOT a plain rename. v1 names them without a prefix
# (bsontype.Array); v2 merged them into bson WITH a Type prefix (bson.TypeArray).
# The type itself keeps its name: bsontype.Type -> bson.Type.
# Measured repo usage: Array, CodeWithScope, EmbeddedDocument, Null, Type.
BSONTYPE_CONSTANTS = ["Array", "CodeWithScope", "EmbeddedDocument", "Null"]

OLD_PREFIX = "go.mongodb.org/mongo-driver/"
NEW_PREFIX = "go.mongodb.org/mongo-driver/v2/"
DROP_IMPORTS = (
    '"go.mongodb.org/mongo-driver/bson/primitive"',
    '"go.mongodb.org/mongo-driver/v2/bson/primitive"',
    '"go.mongodb.org/mongo-driver/bson/bsontype"',
    '"go.mongodb.org/mongo-driver/v2/bson/bsontype"',
)
BSON_IMPORTS = (
    '"go.mongodb.org/mongo-driver/bson"',
    '"go.mongodb.org/mongo-driver/v2/bson"',
)


def go_files():
    out = subprocess.run(["git", "ls-files", "*.go"], cwd=ROOT,
                         capture_output=True, text=True, check=True).stdout
    # tools/ is a separate module, migrated in a later plan.
    return [p for p in out.splitlines() if p and not p.startswith("tools/")]


def gofmt(text, rule=None):
    """gofmt over stdin/stdout: no file is ever read or written by gofmt itself."""
    args = ["gofmt"]
    if rule is not None:
        args += ["-r", rule]
    proc = subprocess.run(args, input=text, cwd=ROOT,
                          capture_output=True, text=True)
    if proc.returncode != 0:
        raise RuntimeError(f"gofmt {rule or ''} failed: {proc.stderr.strip()}")
    return proc.stdout


def rewrite_rules():
    rules = [(f"primitive.{s}", f"primitive.{s} -> bson.{s}")
             for s in PRIMITIVE_SYMBOLS]
    rules += [(f"bsontype.{s}", f"bsontype.{s} -> bson.Type{s}")
              for s in BSONTYPE_CONSTANTS]
    rules += [("bsontype.Type", "bsontype.Type -> bson.Type")]
    return rules


def rewrite_symbols(text):
    out = text
    for selector, rule in rewrite_rules():
        pkg, sym = selector.split(".")
        # A selector the rewriter could match must appear literally (modulo
        # whitespace) in the source. Skipping absent ones keeps the run cheap;
        # gofmt -r itself still decides what is an expression and what is not.
        if not re.search(rf"\b{pkg}\s*\.\s*{sym}\b", text):
            continue
        out = gofmt(out, rule)
    if out != text:
        out = restore_case_comments(text, out)
    return out


# gofmt -r loses a trailing comment attached directly to a rewritten `case`
# expression, both `// ...` and `/* ... */`. Comments on fields, declarations,
# returns, `default:` and composite-literal cases survive (measured). The symbol
# stage never changes the line count, so line i still corresponds to line i.
CASE_TRAILING = re.compile(r"^(\s*case\b.*?:)[ \t]*(//.*|/\*.*\*/)[ \t]*$")
BARE_CASE = re.compile(r"^\s*case\b.*:[ \t]*$")


def restore_case_comments(before, after):
    bl, al = before.splitlines(), after.splitlines()
    if len(bl) != len(al):
        raise RuntimeError("symbol rewrite changed the line count; "
                           "cannot map comments back onto their lines")
    for i, b in enumerate(bl):
        a = al[i]
        if a == b:
            continue  # the rewrite never touched this line, so nothing was lost
        m = CASE_TRAILING.match(b)
        # Only a bare selector list loses its comment. A case expression holding
        # a string literal keeps it, and the literal could fool the pattern
        # (e.g. `case "http://x":`), so leave those lines alone.
        if not m or '"' in m.group(1) or "`" in m.group(1):
            continue
        if a.rstrip().endswith(m.group(2)):
            continue
        if not BARE_CASE.match(a):
            raise RuntimeError(f"line {i + 1}: cannot restore {m.group(2)!r} "
                               f"onto {a!r}")
        al[i] = a.rstrip() + " " + m.group(2)
    out = "\n".join(al)
    return out + "\n" if after.endswith("\n") else out


def rewrite_imports(text):
    lines = text.splitlines(keepends=True)
    out, in_block, has_bson, dropped = [], False, False, False
    for line in lines:
        stripped = line.strip()
        if stripped.startswith("import ("):
            in_block = True
            out.append(line)
            continue
        if in_block and stripped == ")":
            in_block = False
            out.append(line)
            continue
        if any(d in line for d in DROP_IMPORTS):
            dropped = True
            continue
        if OLD_PREFIX in line and NEW_PREFIX not in line:
            line = line.replace(OLD_PREFIX, NEW_PREFIX)
        if any(b in line for b in BSON_IMPORTS):
            has_bson = True
        out.append(line)
    text = "".join(out)
    # If the file now uses bson.X but has no bson import, add one.
    if dropped and not has_bson and re.search(r"\bbson\.", text):
        text = re.sub(r"(import \(\n)", r'\1\t"go.mongodb.org/mongo-driver/v2/bson"\n',
                      text, count=1)
        if '"go.mongodb.org/mongo-driver/v2/bson"' not in text:
            # single-import form: import "x"  ->  import ( "x" "bson" )
            text = re.sub(r'import ("[^\"]+")\n',
                          r'import (\n\t\1\n\t"go.mongodb.org/mongo-driver/v2/bson"\n)\n',
                          text, count=1)
    return text


def transform(text):
    """The whole mechanical rewrite. Pure: text in, text out, no disk access."""
    return gofmt(rewrite_imports(rewrite_symbols(text)))


def main():
    changed, diffs = [], []
    for rel in go_files():
        path = os.path.join(ROOT, rel)
        with open(path, encoding="utf-8") as fh:
            before = fh.read()
        after = transform(before)
        if after == before:
            continue
        changed.append(rel)
        if APPLY:
            with open(path, "w", encoding="utf-8") as fh:
                fh.write(after)
        else:
            diffs.append("".join(difflib.unified_diff(
                before.splitlines(keepends=True), after.splitlines(keepends=True),
                fromfile=f"a/{rel}", tofile=f"b/{rel}")))
    print(f"{'rewrote' if APPLY else 'would rewrite'} {len(changed)} files")
    for c in changed:
        print(" ", c)
    for d in diffs:
        sys.stdout.write(d)


if __name__ == "__main__":
    main()
