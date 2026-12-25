#  Licensed to the Apache Software Foundation (ASF) under one
#  or more contributor license agreements.  See the NOTICE file
#  distributed with this work for additional information
#  regarding copyright ownership.  The ASF licenses this file
#  to you under the Apache License, Version 2.0 (the
#  "License"); you may not use this file except in compliance
#  with the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing,
#  software distributed under the License is distributed on an
#  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
#  KIND, either express or implied.  See the License for the
#  specific language governing permissions and limitations
#  under the License.

"""Runs the ```python blocks of the Python user guide in docs/python.

The blocks of one page run in order in one namespace, the way a reader pastes them into one
session. When a ```text block directly follows a ```python block, it is the block's printed
output and must match (doctest's ``...`` stands for a varying part, such as a commit time).

An HTML comment on the line before a block changes how it runs:

- ``<!-- docs-test: requires duckdb -->`` skips the block when the module is not installed.
- ``<!-- docs-test: script -->`` runs the block alone in a new interpreter, for code that
  must be a script, such as a ``multiprocessing`` example that spawns workers.
- ``<!-- docs-test: skip <reason> -->`` never runs the block, for code that needs cloud
  credentials or network access.
"""

import doctest
import importlib.util
import io
import os
import re
import subprocess
import sys
import tempfile
from contextlib import redirect_stdout
from dataclasses import dataclass, field
from pathlib import Path
from typing import List, Optional

import pytest

DOCS_DIR = Path(__file__).resolve().parents[2] / "docs" / "python"
PAGES = sorted(DOCS_DIR.glob("*.md"))

_FENCE = re.compile(r"^```(\w*)\s*$")
_DIRECTIVE = re.compile(r"^<!--\s*docs-test:\s*(\w[\w-]*)\s*(.*?)\s*-->\s*$")
_CHECKER = doctest.OutputChecker()
_OPTIONS = doctest.ELLIPSIS | doctest.NORMALIZE_WHITESPACE


@dataclass
class Snippet:
    line: int
    code: str
    directives: List[tuple] = field(default_factory=list)
    expected: Optional[str] = None


def parse_snippets(text: str) -> List[Snippet]:
    lines = text.splitlines()
    snippets: List[Snippet] = []
    directives: List[tuple] = []
    last: Optional[Snippet] = None
    i = 0
    while i < len(lines):
        directive = _DIRECTIVE.match(lines[i])
        fence = _FENCE.match(lines[i])
        if directive:
            directives.append((directive.group(1), directive.group(2)))
            i += 1
            continue
        if not fence or fence.group(1) == "":
            if lines[i].strip():
                directives = []
                last = None
            i += 1
            continue
        start = i + 1
        end = start
        while end < len(lines) and lines[end].strip() != "```":
            end += 1
        body = "\n".join(lines[start:end]) + "\n"
        if fence.group(1) == "python":
            last = Snippet(line=start + 1, code=body, directives=directives)
            snippets.append(last)
        elif fence.group(1) == "text" and last is not None:
            last.expected = body
            last = None
        else:
            last = None
        directives = []
        i = end + 1
    return snippets


def test_parse_snippets_pairs_output_and_directives():
    page = (
        "<!-- docs-test: requires duckdb -->\n```python\nprint(1)\n```\n\n```text\n1\n```\n"
        "Prose.\n\n```text\nnot an output\n```\n```python\npass\n```\n"
    )
    first, second = parse_snippets(page)
    assert (first.code, first.expected, first.directives) == (
        "print(1)\n",
        "1\n",
        [("requires", "duckdb")],
    )
    assert (second.expected, second.directives) == (None, [])


def _check_output(where: str, expected: str, got: str) -> None:
    if not _CHECKER.check_output(expected, got, _OPTIONS):
        pytest.fail(
            f"{where}: printed output differs\n--- expected\n{expected}--- got\n{got}"
        )


@pytest.mark.parametrize("page", PAGES, ids=lambda p: p.name)
def test_docs_page_snippets(
    page: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    snippets = parse_snippets(page.read_text())
    assert snippets, f"{page.name} has no python blocks"
    # Tables the snippets create with tempfile land under the test's own directory.
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    monkeypatch.chdir(tmp_path)
    namespace: dict = {"__name__": "__docs__"}
    for snippet in snippets:
        where = f"{page.name}:{snippet.line}"
        kinds = dict(snippet.directives)
        if "skip" in kinds:
            continue
        required = kinds.get("requires", "").split()
        if any(importlib.util.find_spec(module) is None for module in required):
            continue
        if "script" in kinds:
            script = tmp_path / f"snippet_{snippet.line}.py"
            script.write_text(snippet.code)
            run = subprocess.run(
                [sys.executable, str(script)],
                capture_output=True,
                text=True,
                timeout=600,
                cwd=tmp_path,
                env={**os.environ, "TMPDIR": str(tmp_path)},
            )
            assert run.returncode == 0, f"{where}: script failed\n{run.stderr}"
            got = run.stdout
        else:
            buffer = io.StringIO()
            with redirect_stdout(buffer):
                exec(compile(snippet.code, where, "exec"), namespace)
            got = buffer.getvalue()
        if snippet.expected is not None:
            _check_output(where, snippet.expected, got)
