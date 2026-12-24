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
    """(qualified name, docstring) for each public class, method and function in the stub.

    An entry without a docstring is kept with an empty one, so it is still compared and
    reported. Dunder methods are left out: PyO3 exposes no docstring for ``__init__``.
    """
    stub = Path(hudi.__file__).parent / "_internal.pyi"
    docs = []
    for node in ast.parse(stub.read_text()).body:
        if isinstance(node, ast.FunctionDef) and not node.name.startswith("_"):
            docs.append((node.name, ast.get_docstring(node) or ""))
        elif isinstance(node, ast.ClassDef) and not node.name.startswith("_"):
            docs.append((node.name, ast.get_docstring(node) or ""))
            for item in node.body:
                if isinstance(item, ast.FunctionDef) and not item.name.startswith("_"):
                    docs.append(
                        (f"{node.name}.{item.name}", ast.get_docstring(item) or "")
                    )
    return docs


STUB_DOCSTRINGS = _stub_docstrings()

# Registered only by the ``testing`` build feature, for the test suite.
TEST_ONLY_FUNCTIONS = {"get_test_table_path", "verify_v9_txns_table"}


def _stub_names():
    """Public names the stub declares: the module's under ``""``, each class's under its name."""
    stub = Path(hudi.__file__).parent / "_internal.pyi"
    names = {"": set()}
    for node in ast.parse(stub.read_text()).body:
        if isinstance(node, (ast.FunctionDef, ast.ClassDef)):
            names[""].add(node.name)
        if isinstance(node, ast.ClassDef):
            names[node.name] = {
                item.name if isinstance(item, ast.FunctionDef) else item.target.id
                for item in node.body
                if isinstance(item, ast.FunctionDef)
                or (
                    isinstance(item, ast.AnnAssign)
                    and isinstance(item.target, ast.Name)
                )
            }
    return names


def test_every_public_stub_entry_has_a_docstring():
    names = {name for name, _ in STUB_DOCSTRINGS}
    assert {"HudiTable", "HudiTable.upsert", "HudiTable.create"} <= names
    assert [name for name, doc in STUB_DOCSTRINGS if not doc] == []


@pytest.mark.parametrize(
    "name, stub_doc", STUB_DOCSTRINGS, ids=[name for name, _ in STUB_DOCSTRINGS]
)
def test_runtime_docstring_matches_stub(name, stub_doc):
    obj = _internal
    for part in name.split("."):
        obj = getattr(obj, part)
    assert inspect.cleandoc(obj.__doc__ or "") == stub_doc


def test_runtime_api_is_in_the_stub():
    stub = _stub_names()
    missing = []
    for name, obj in vars(_internal).items():
        if name.startswith("_") or name in TEST_ONLY_FUNCTIONS:
            continue
        if not callable(obj):
            continue
        if name not in stub[""]:
            missing.append(name)
        elif inspect.isclass(obj):
            missing.extend(
                f"{name}.{attr}"
                for attr in vars(obj)
                if not attr.startswith("_") and attr not in stub[name]
            )
    assert missing == []
