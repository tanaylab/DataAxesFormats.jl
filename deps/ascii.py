"""
Lists each line which has a non-ASCII character, in the files named on the standard input, one per line. For each such
character, it prints its code point and where it is. In a `.jl` file, it is in `code`, a `string`, a `comment` or a
`docstring`. In a string, the character is replaced by its escape, which keeps what the code does. In code, it is an
operator or a name, which is replaced by its ASCII form (e.g. `isapprox` for the approximate equality operator). In a
comment or a docstring, it is prose, and is rewritten in ASCII. In a `.md` file, it is in `markdown`, which is prose.
In a file of any other language, it is in `text`. Exits with an error if it finds any.
"""

import sys

# Importing `reflow` would otherwise write `deps/__pycache__`, a file git doesn't index.
sys.dont_write_bytecode = True

from reflow import line_kinds

# The kinds which `line_kinds` gives, by where they put a character.
KIND_PER_LINE_KIND = {
    "string": "string",
    "comment": "comment",
    "docstring": "docstring",
    "docstring_open": "docstring",
    "docstring_close": "docstring",
}


def _code_kind(line: str, column: int) -> str:
    # Where a character at `column` of a code line is: in a string, in a comment, or in the code itself. A `"` opens or
    # closes a string, unless a `\` escapes it. A `#` outside a string starts a comment.
    is_in_string = False
    index = 0
    while index < column:
        character = line[index]
        if is_in_string and character == "\\":
            index += 2
            continue
        if character == '"':
            is_in_string = not is_in_string
        elif character == "#" and not is_in_string:
            return "comment"
        index += 1
    return "string" if is_in_string else "code"


def _line_kind_per_line(path: str, lines: list[str]) -> list[str]:
    # The kind of each line of the file at `path`, which has these `lines`.
    if path.endswith(".jl"):
        return line_kinds(lines)
    if path.endswith(".md"):
        return ["markdown"] * len(lines)
    return ["text"] * len(lines)


def _report_file(path: str) -> int:
    # Prints the lines of the file which have a non-ASCII character, and returns their number. A byte which isn't UTF-8
    # is reported as U+FFFD.
    with open(path, encoding="utf-8", errors="replace") as file:
        lines = file.read().split("\n")
    n_reported_lines = 0
    for line_number, (line, line_kind) in enumerate(zip(lines, _line_kind_per_line(path, lines)), 1):
        characters = []
        for column, character in enumerate(line):
            if ord(character) > 127:
                if line_kind == "code":
                    kind = _code_kind(line, column)
                else:
                    kind = KIND_PER_LINE_KIND.get(line_kind, line_kind)
                characters.append(f"U+{ord(character):04X} ({character}) {kind}")
        if characters:
            n_reported_lines += 1
            print(f"{path}:{line_number}: {', '.join(characters)}")
    return n_reported_lines


def _main() -> None:
    n_lines = 0
    n_files = 0
    for path in sys.stdin.read().split("\n"):
        if path:
            n_file_lines = _report_file(path)
            if n_file_lines > 0:
                n_lines += n_file_lines
                n_files += 1
    if n_lines > 0:
        print(f"ASCII: {n_lines} lines in {n_files} files")
        sys.exit(1)
    print("ASCII: clean!")


_main()
