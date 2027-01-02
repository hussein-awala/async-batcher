from __future__ import annotations

import pytest
from examples.recipes import rag_index_qdrant


@pytest.mark.asyncio
@pytest.mark.filterwarnings("ignore:Payload indexes have no effect")
async def test_offline_demo_pays_only_for_new_text(monkeypatch, capsys):
    monkeypatch.setattr("sys.argv", ["rag_index_qdrant"])
    await rag_index_qdrant.main()
    output = capsys.readouterr().out.splitlines()
    assert "7 texts" in output[0] and "warranty" in output[0]
    assert "9 texts" in output[1] and "14 days" in output[1]
    assert "30 days" in output[3]
    assert output[4].endswith("nothing")
    assert output[5] == "{'wanted': 0, 'stored': 4, 'removing': 0, 'vectors': 4}"
