"""
Rewraps the comments and docstrings of the given Julia files to the line width. With `--check`, it changes nothing,
and lists each line which is still too long. The files to check may be in any language. Exits with an error if it
finds any.
"""

import re
import sys

MAX_LINE_LENGTH = 120

# A line with a run of this many non-space characters is allowed to be too long.
LONG_NAME_LENGTH = 80

BULLET_PATTERN = re.compile(r"^( *)([-*+]|\d+\.) +\S")
LONG_NAME_PATTERN = re.compile(r"\S{%d}" % LONG_NAME_LENGTH)

# Trailing comments which tools read from the line they annotate. A line is allowed to be too long because of them.
MARKERS_PATTERN = re.compile(
    r"( +# (UNTESTED|untested|NOT COMPILED|not compiled|ONLY SEEMS UNTESTED|FLAKY TESTED|NOJET|NOLINT))+$"
)


def line_kinds(lines: list[str]) -> list[str]:
    """
    Classify each line as code, a line inside a (non-doc) string, a comment, a docstring delimiter, or docstring
    content. A docstring is opened by a line which contains only three double quotes.
    """
    kinds = []
    is_in_docstring = False
    is_in_string = False
    for line in lines:
        stripped = line.strip()
        if is_in_docstring:
            if '"""' in line:
                kinds.append("docstring_close")
                is_in_docstring = False
            else:
                kinds.append("docstring")
        elif is_in_string:
            kinds.append("string")
            if line.count('"""') % 2 == 1:
                is_in_string = False
        elif stripped == '"""':
            kinds.append("docstring_open")
            is_in_docstring = True
        elif line.count('"""') % 2 == 1:
            kinds.append("code")
            is_in_string = True
        elif stripped == "#" or stripped.startswith("# "):
            kinds.append("comment")
        else:
            kinds.append("code")
    return kinds


def _indentation(line: str) -> int:
    # The number of spaces the line starts with.
    return len(line) - len(line.lstrip(" "))


def _is_verbatim(stripped: str) -> bool:
    # Lines which are kept as they are, and which end a paragraph or a bullet item.
    return (
        stripped.startswith(("```", "|", "#", "!!!", "<"))
        or (stripped.startswith("$(") and stripped.endswith(")"))
        or BULLET_PATTERN.match(stripped) is not None
    )


def _split_words(text: str) -> list[str]:
    # Split text into words. Code spans, `$(...)` interpolations and `[...](...)` links are never split. JuliaFormatter
    # would join a code span which is split across lines.
    words = []
    word = ""
    index = 0
    while index < len(text):
        character = text[index]
        if character == " ":
            if word:
                words.append(word)
                word = ""
            index += 1
            continue
        end = _atom_end(text, index)
        word += text[index:end]
        index = end
    if word:
        words.append(word)
    return words


def _atom_end(text: str, index: int) -> int:
    # The index just past the atom that starts at the index.
    character = text[index]
    if character == "`":
        ticks = len(text[index:]) - len(text[index:].lstrip("`"))
        close = text.find("`" * ticks, index + ticks)
        if close >= 0:
            return close + ticks
    elif character == "$" and text.startswith("$(", index):
        close = _matching_close(text, index + 1, "(", ")")
        if close >= 0:
            return close + 1
    elif character == "[":
        close = _matching_close(text, index, "[", "]")
        if close >= 0:
            if text.startswith("(", close + 1):
                target_close = _matching_close(text, close + 1, "(", ")")
                if target_close >= 0:
                    return target_close + 1
            return close + 1
    return index + 1


def _matching_close(text: str, index: int, open_bracket: str, close_bracket: str) -> int:
    # The index of the bracket closing the one at the index, skipping code spans, or -1 if there is none.
    depth = 0
    while index < len(text):
        character = text[index]
        if character == "`":
            end = _atom_end(text, index)
            if end > index + 1:
                index = end
                continue
        if character == open_bracket:
            depth += 1
        elif character == close_bracket:
            depth -= 1
            if depth == 0:
                return index
        index += 1
    return -1


def _fill(first_prefix: str, rest_prefix: str, text: str, width: int) -> list[str]:
    # The lines of the text, filled up to the width. The first line starts with the first prefix. The other lines start
    # with the rest prefix.
    filled = []
    current = first_prefix
    has_word = False
    for word in _split_words(text):
        if has_word and len(current) + 1 + len(word) > width:
            filled.append(current)
            current = rest_prefix + word
        elif has_word:
            current += " " + word
        else:
            current += word
        has_word = True
    filled.append(current)
    return filled


def _reflow_markdown(  # pylint: disable=too-many-branches,too-many-statements
    lines: list[str], base_indentation: int, width: int
) -> list[str]:
    # Rewrap each markdown paragraph or bullet item which has a line longer than the width, unless the line is allowed
    # to be long. Everything else is kept as is.
    # Prose is only at the base indentation, or at the indentation of the text of an enclosing bullet item or
    # admonition. Anything indented deeper (e.g. a signature block) is code.
    reflowed = []
    contexts = [base_indentation]
    index = 0
    while index < len(lines):
        line = lines[index]
        stripped = line.strip()
        if not stripped:
            reflowed.append(line)
            index += 1
            continue

        line_indentation = _indentation(line)
        while len(contexts) > 1 and line_indentation < contexts[-1]:
            contexts.pop()

        if stripped.startswith("```"):
            fence = stripped[: len(stripped) - len(stripped.lstrip("`"))]
            reflowed.append(line)
            index += 1
            while index < len(lines):
                reflowed.append(lines[index])
                index += 1
                if lines[index - 1].strip().startswith(fence):
                    break
            continue

        if stripped.startswith("!!!"):
            reflowed.append(line)
            contexts.append(line_indentation + 4)
            index += 1
            continue

        bullet = BULLET_PATTERN.match(line)
        if bullet is not None:
            text_column = bullet.end() - 1
            item_end = index + 1
            while (
                item_end < len(lines)
                and lines[item_end].strip()
                and _indentation(lines[item_end]) == text_column
                and not _is_verbatim(lines[item_end].strip())
            ):
                item_end += 1
            item_lines = lines[index:item_end]
            if _needs_reflow(item_lines, width):
                text_start = text_column - line_indentation
                text = " ".join(item_line.strip() for item_line in item_lines)[text_start:]
                reflowed += _fill(line[:text_column], " " * text_column, text, width)
            else:
                reflowed += item_lines
            contexts.append(text_column)
            index = item_end
            continue

        if _is_verbatim(stripped) or line_indentation != contexts[-1]:
            reflowed.append(line)
            index += 1
            continue

        paragraph_end = index + 1
        while (
            paragraph_end < len(lines)
            and lines[paragraph_end].strip()
            and _indentation(lines[paragraph_end]) == line_indentation
            and not _is_verbatim(lines[paragraph_end].strip())
        ):
            paragraph_end += 1
        paragraph_lines = lines[index:paragraph_end]
        if _needs_reflow(paragraph_lines, width):
            text = " ".join(paragraph_line.strip() for paragraph_line in paragraph_lines)
            reflowed += _fill(" " * line_indentation, " " * line_indentation, text, width)
        else:
            reflowed += paragraph_lines
        index = paragraph_end

    return reflowed


def _needs_reflow(lines: list[str], width: int) -> bool:
    # Whether a line is longer than the width, and has no long name which allows it.
    return any(len(line) > width and LONG_NAME_PATTERN.search(line) is None for line in lines)


def _reflow_comments(lines: list[str]) -> list[str]:
    # Rewrap a run of whole-line comments which share the same indentation. The text after the `# ` is markdown.
    prefix = " " * _indentation(lines[0]) + "#"
    text_start = len(prefix) + 1
    texts = [line[text_start:] for line in lines]
    reflowed = _reflow_markdown(texts, 0, MAX_LINE_LENGTH - len(prefix) - 1)
    return [prefix + " " + text if text else prefix for text in reflowed]


def _reflow_lines(lines: list[str]) -> list[str]:
    # Rewrap the docstrings and the comments of the lines of a Julia file. The code is kept as is.
    kinds = line_kinds(lines)
    reflowed = []
    index = 0
    while index < len(lines):
        kind = kinds[index]
        if kind == "docstring_open":
            reflowed.append(lines[index])
            start = index + 1
            end = start
            while end < len(lines) and kinds[end] == "docstring":
                end += 1
            reflowed += _reflow_markdown(lines[start:end], _indentation(lines[index]), MAX_LINE_LENGTH)
            index = end
        elif kind == "comment":
            end = index + 1
            while (
                end < len(lines) and kinds[end] == "comment" and _indentation(lines[end]) == _indentation(lines[index])
            ):
                end += 1
            reflowed += _reflow_comments(lines[index:end])
            index = end
        else:
            reflowed.append(lines[index])
            index += 1
    return reflowed


def _doctest_lines(lines: list[str], kinds: list[str]) -> list[bool]:
    # Whether each line is Julia output inside a `jldoctest` block of a docstring.
    is_doctest = []
    is_in_doctest = False
    for line, kind in zip(lines, kinds):
        stripped = line.strip()
        if kind != "docstring":
            is_in_doctest = False
            is_doctest.append(False)
        elif stripped.startswith("```"):
            is_in_doctest = stripped.startswith("```jldoctest")
            is_doctest.append(False)
        else:
            is_doctest.append(is_in_doctest)
    return is_doctest


def _is_allowed(line: str, is_doctest: bool) -> bool:
    # Whether the line fits the width, or is allowed to be longer.
    return (
        len(MARKERS_PATTERN.sub("", line)) <= MAX_LINE_LENGTH
        or is_doctest
        or line.strip().startswith("|")
        or LONG_NAME_PATTERN.search(line) is not None
    )


def _read_lines(path: str) -> list[str]:
    # The lines of the file.
    with open(path, "r", encoding="utf-8") as file:
        return file.read().split("\n")


def _reflow_file(path: str) -> None:
    # Rewrap the file in place, if this changes it.
    lines = _read_lines(path)
    reflowed = _reflow_lines(lines)
    if reflowed != lines:
        with open(path, "w", encoding="utf-8") as file:
            file.write("\n".join(reflowed))


def _check_kinds(path: str, lines: list[str]) -> list[str]:
    # The kind of each line of the file at `path`, which has these `lines`. A `.md` file is markdown, as a docstring is.
    if path.endswith(".jl"):
        return line_kinds(lines)
    if path.endswith(".md"):
        return ["docstring"] * len(lines)
    return ["text"] * len(lines)


def _check_file(path: str) -> bool:
    # Prints each line of the file which is too long, and returns whether there are none.
    lines = _read_lines(path)
    is_doctest = _doctest_lines(lines, _check_kinds(path, lines))
    is_ok = True
    for line_number, (line, is_line_doctest) in enumerate(zip(lines, is_doctest), 1):
        if not _is_allowed(line, is_line_doctest):
            print(f"{path}:{line_number}: {len(line)}")
            is_ok = False
    return is_ok


def _main() -> None:
    if sys.argv[1:2] == ["--check"]:
        are_all_ok = True
        for path in sys.argv[2:]:
            are_all_ok = _check_file(path) and are_all_ok
        if not are_all_ok:
            sys.exit(1)
    else:
        for path in sys.argv[1:]:
            _reflow_file(path)


if __name__ == "__main__":
    _main()
