"""The committed notebook must carry the outputs of a real, error-free run."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

NOTEBOOK = Path(__file__).parents[1] / "notebooks" / "pokemon_analysis.ipynb"


@pytest.fixture(scope="module")
def notebook() -> dict:
    return json.loads(NOTEBOOK.read_text())


def test_all_code_cells_were_executed_in_order(notebook):
    counts = [c["execution_count"] for c in notebook["cells"] if c["cell_type"] == "code"]
    assert counts and None not in counts
    assert counts == sorted(counts)


def test_no_cell_has_an_error_output(notebook):
    errors = [
        o for c in notebook["cells"] if c["cell_type"] == "code" for o in c["outputs"]
        if o["output_type"] == "error"
    ]
    assert errors == []


def test_notebook_answers_the_questions_and_hides_local_details(notebook):
    text = NOTEBOOK.read_text()
    for marker in ("evolution_pairs", "type_advantage", "erDiagram"):
        assert marker in text
    for private in ("/home/", "rustfslocal", "localhost"):
        assert private not in text
