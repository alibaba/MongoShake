#!/usr/bin/env python3
"""Mechanical mongo-driver v1 -> v2 rewrite. Idempotent; --apply to write.

Only three transformations, all mechanical:
  1. import path  go.mongodb.org/mongo-driver/...  ->  .../mongo-driver/v2/...
  2. selector     primitive.X  ->  bson.X      (and drop the primitive import)
  3. selector     bsontype.X   ->  bson.X      (and drop the bsontype import)

Symbol rewrites use `gofmt -r`, which is AST-based, so comments and strings are
never touched -- with one measured exception: gofmt drops a trailing comment that
sits directly on a `case` clause whose expression it rewrites (including on a
continuation line of a multi-line case list). Those are restored verbatim, and a
postcondition raises if any comment text was lost (see restore_case_comments).
Import surgery is line-based and confined to import specs (block form and
single-line form); drop / path-rewrite / has_bson decisions read only the
regex-captured quoted path, never the trailing comment, and the bson import is
inserted at a lexer-identified import line, never by a full-text search. It
raises rather than guess on an aliased primitive/bsontype import, on a dropped
import whose trailing comment would be lost, or when a needed bson import cannot
be placed.

Both modes run the *same* transform() over the file text; --apply only decides
whether the result is written back. The dry run therefore reports exactly what
--apply would do, and never touches the working tree.

`gofmt -r` takes ONE rule per invocation (it is a plain string flag, so a second
-r silently replaces the first). The rules are chained instead: each one reads
the previous rule's output on stdin and writes its own on stdout.
"""
import bisect
import difflib
import os
import re
import shutil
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
# expression, both `// ...` and `/* ... */`, when the clause has a body. This
# includes continuation lines of a multi-line case list and case lists holding
# string literals. Comments on fields, declarations, returns, `default:` and
# composite-literal cases survive (measured). The symbol stage never changes
# the line count, so line i still corresponds to line i.


def lex_spans(text):
    """(start, end, is_comment) spans of the comments and string/rune literals
    in Go source text, in order. Literal content is never code, however much
    it looks like it."""
    i, n = 0, len(text)
    while i < n:
        c = text[i]
        if c == '"' or c == "'":
            start = i
            i += 1
            while i < n and text[i] != c:
                i += 2 if text[i] == "\\" else 1
            i += 1
            yield (start, min(i, n), False)
        elif c == "`":
            start = i
            j = text.find("`", i + 1)
            i = n if j < 0 else j + 1
            yield (start, i, False)
        elif text.startswith("//", i):
            j = text.find("\n", i)
            j = n if j < 0 else j
            yield (i, j, True)
            i = j
        elif text.startswith("/*", i):
            j = text.find("*/", i + 2)
            j = n if j < 0 else j + 2
            yield (i, j, True)
            i = j
        else:
            i += 1


def comment_spans(text):
    """(start, end) spans of the real comments in Go source text.

    Interpreted strings, raw strings and rune literals are skipped, so
    comment-like bytes inside a literal are never mistaken for comments.
    """
    return [(s, e) for s, e, is_comment in lex_spans(text) if is_comment]


def trailing_comment(line):
    """The verbatim comment suffix ending a Go source line, or '' if none.

    Consecutive comments separated only by whitespace form one suffix
    (`/* c1 */ // c2`). A comment with code after it is not trailing.
    """
    spans = comment_spans(line)
    if not spans or line[spans[-1][1]:].strip():
        return ""
    k = len(spans) - 1
    while k > 0 and not line[spans[k - 1][1]:spans[k][0]].strip():
        k -= 1
    return line[spans[k][0]:].rstrip()


def restore_case_comments(before, after):
    # split("\n"), NOT splitlines(): splitlines() also breaks on \v \f
    # \x1c-\x1e \x85 \u2028 \u2029, which are legal inside raw string
    # literals; joining those back with "\n" would rewrite the literal's bytes.
    bl, al = before.split("\n"), after.split("\n")
    # gofmt appends a trailing newline to a file that lacks one; that shows up
    # as one extra empty final element in al only.
    if al and al[-1] == "" and (not bl or bl[-1] != ""):
        al.pop()
    if len(bl) != len(al):
        raise RuntimeError("symbol rewrite changed the line count; "
                           "cannot map comments back onto their lines")
    for i, b in enumerate(bl):
        a = al[i]
        if a == b:
            continue  # the rewrite never touched this line, so nothing was lost
        suffix = trailing_comment(b)
        if not suffix or a.rstrip().endswith(suffix):
            continue
        # A lost trailing comment is only ever observed on a bare case clause
        # (or its continuation line), which ends in ':' after the rewrite.
        # Anything else is an unknown shape: raise instead of guessing.
        if not a.rstrip().endswith(":"):
            raise RuntimeError(f"line {i + 1}: cannot restore {suffix!r} "
                               f"onto {a!r}")
        al[i] = a.rstrip() + " " + suffix
    out = "\n".join(al)
    if after.endswith("\n"):
        out += "\n"
    # Postcondition: every comment text in the input must still be present.
    # This catches losses in constructs the per-line restoration above does
    # not recognise -- a safety net with silent holes is worse than none.
    for s, e in comment_spans(before):
        text = before[s:e]
        if text not in out:
            raise RuntimeError(f"symbol rewrite lost comment {text!r}")
    return out


# Import-spec shapes. Surgery is confined to lines matching these, so a
# comment or string literal carrying a driver path is never touched.
# `alias` also matches a dot import, whose bare selectors are not rewritten.
# `path` is the quoted import path and `comment` the trailing comment; every
# drop / rewrite / has_bson decision reads ONLY `path`, never the comment.
IMPORT_SPEC = re.compile(
    r'^(?:(?P<alias>[A-Za-z_]\w*|\.)[ \t]+)?(?P<path>"[^"\n]*")[ \t]*(?P<comment>//.*|/\*.*\*/)?$')
SINGLE_IMPORT = re.compile(
    r'^import[ \t]+(?:(?P<alias>[A-Za-z_]\w*|\.)[ \t]+)?(?P<path>"[^"\n]*")[ \t]*(?P<comment>//.*|/\*.*\*/)?$')
BLOCK_OPEN = re.compile(r'^import[ \t]*\([ \t]*(?://.*|/\*.*\*/)?$')
BLOCK_CLOSE = re.compile(r'^\)[ \t]*(?://.*|/\*.*\*/)?$')


def literal_interior_lines(text):
    """0-based indices of the lines lying inside a multi-line raw string or
    block comment. Their content is literal text: even a line shaped exactly
    like `import (` or an import spec must not drive the import tracker."""
    line_starts = [0] + [mt.end() for mt in re.finditer("\n", text)]
    interior = set()
    for s, e, _ in lex_spans(text):
        if "\n" not in text[s:e]:
            continue
        first = bisect.bisect_right(line_starts, s) - 1
        last = bisect.bisect_right(line_starts, e - 1) - 1
        interior.update(range(first + 1, last))
        # the closing line counts too when only whitespace follows the closer
        line_end = line_starts[last + 1] - 1 if last + 1 < len(line_starts) else len(text)
        if not text[e:line_end].strip():
            interior.add(last)
    return interior


def rewrite_imports(text):
    # split("\n"), NOT splitlines(): see restore_case_comments.
    lines = text.split("\n")
    interior = literal_interior_lines(text)
    out, in_block, has_bson, dropped = [], False, False, False
    # Insertion anchors are the *real* import lines the lexer identified, kept as
    # indices into `out`. A dropped spec is never appended, so it cannot become an
    # anchor; a full-text search would instead land inside a comment or raw string.
    block_open_idx, single_idx = None, None
    for i, line in enumerate(lines):
        stripped = line.strip()
        if i in interior:
            out.append(line)
            continue
        if not in_block and BLOCK_OPEN.match(stripped):
            in_block = True
            if block_open_idx is None:
                block_open_idx = len(out)
            out.append(line)
            continue
        if in_block and BLOCK_CLOSE.match(stripped):
            in_block = False
            out.append(line)
            continue
        m = IMPORT_SPEC.match(stripped) if in_block else SINGLE_IMPORT.match(stripped)
        if m:
            # Every decision reads ONLY the captured quoted path, never the
            # trailing comment or any other part of the line.
            path = m.group("path")
            if path in DROP_IMPORTS:
                if m.group("alias"):
                    raise RuntimeError(
                        f"cannot drop aliased import {stripped!r}: its selectors "
                        "are not covered by the symbol rules; rewrite by hand")
                if m.group("comment"):
                    raise RuntimeError(
                        f"cannot drop import {stripped!r}: it carries a trailing "
                        f"comment {m.group('comment')!r} that dropping the line "
                        "would silently lose; move the comment by hand")
                dropped = True
                continue
            if OLD_PREFIX in path and NEW_PREFIX not in path:
                # Rewrite inside the path span only; the comment is never touched.
                lead = len(line) - len(line.lstrip())
                s, e = lead + m.start("path"), lead + m.end("path")
                line = line[:s] + path.replace(OLD_PREFIX, NEW_PREFIX) + line[e:]
            if path in BSON_IMPORTS:
                has_bson = True
            if not in_block and single_idx is None:
                single_idx = len(out)
        out.append(line)
    text = "\n".join(out)
    # If the file now uses bson.X but has no bson import, add one at a real anchor.
    if dropped and not has_bson and re.search(r"\bbson\.", text):
        bson_spec = '\t"go.mongodb.org/mongo-driver/v2/bson"'
        placed = False
        if block_open_idx is not None:
            out.insert(block_open_idx + 1, bson_spec)
            placed = True
        elif single_idx is not None:
            sm = SINGLE_IMPORT.match(out[single_idx].strip())
            if sm.group("alias") is None and sm.group("comment") is None:
                # single-import form: import "x"  ->  import ( "x" "bson" )
                out[single_idx:single_idx + 1] = [
                    "import (", "\t" + sm.group("path"), bson_spec, ")"]
                placed = True
        if not placed:
            raise RuntimeError("dropped a primitive/bsontype import but found no "
                               "import block or single import to attach the bson "
                               "import to; add it by hand")
        text = "\n".join(out)
    return text


def transform(text):
    """The whole mechanical rewrite. Pure: text in, text out, no disk access."""
    return gofmt(rewrite_imports(rewrite_symbols(text)))


def main():
    if shutil.which("gofmt") is None:
        sys.exit("gofmt not found on PATH; run: export PATH=/opt/homebrew/bin:$PATH")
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
