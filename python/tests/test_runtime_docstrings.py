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

import ast
import inspect
from pathlib import Path

import pytest

import hudi
from hudi import _internal


def _stub_docstrings():
    """(qualified name, docstring) for each public class, method and function documented in the stub.

    Dunder methods are left out: PyO3 exposes no docstring for ``__init__``.
    """
    stub = Path(hudi.__file__).parent / "_internal.pyi"
    docs = []
    for node in ast.parse(stub.read_text()).body:
        if isinstance(node, ast.FunctionDef) and not node.name.startswith("_"):
            if doc := ast.get_docstring(node):
                docs.append((node.name, doc))
        elif isinstance(node, ast.ClassDef):
            if doc := ast.get_docstring(node):
                docs.append((node.name, doc))
            for item in node.body:
                if isinstance(item, ast.FunctionDef) and not item.name.startswith("_"):
                    if doc := ast.get_docstring(item):
                        docs.append((f"{node.name}.{item.name}", doc))
    return docs


STUB_DOCSTRINGS = _stub_docstrings()


def test_stub_documents_the_write_api():
    names = {name for name, _ in STUB_DOCSTRINGS}
    assert {"HudiTable", "HudiTable.upsert", "HudiTable.create"} <= names
    assert len(names) > 50


@pytest.mark.parametrize(
    "name, stub_doc", STUB_DOCSTRINGS, ids=[name for name, _ in STUB_DOCSTRINGS]
)
def test_runtime_docstring_matches_stub(name, stub_doc):
    obj = _internal
    for part in name.split("."):
        obj = getattr(obj, part)
    assert inspect.cleandoc(obj.__doc__ or "") == stub_doc
