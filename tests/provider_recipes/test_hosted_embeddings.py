from __future__ import annotations

import pytest

pytest.importorskip("httpx2")

from examples.recipes import query_embeddings, voyage_embeddings  # noqa: E402


@pytest.mark.asyncio
async def test_query_demo_keeps_roles_in_separate_requests(capsys):
    await query_embeddings.demo()
    assert capsys.readouterr().out.count("with {'query': 1, 'document': 1}") == 2


@pytest.mark.asyncio
async def test_voyage_demo_uses_a_model_per_role_and_restores_order(capsys):
    await voyage_embeddings.demo()
    output = capsys.readouterr().out
    assert "voyage-4-lite received 2 texts as query" in output
    assert "voyage-4-large received 2 texts as document" in output
    assert "Restored order: [1.0, 2.0, 1.0, 2.0]" in output
