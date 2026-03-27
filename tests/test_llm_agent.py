# tests/test_llm_agent.py
import json
import sys
from unittest.mock import patch, MagicMock

sys.path.insert(0, "/Users/ad6/data-platform-v2")

from agents.llm_agent import LLMAgent

COLS = [{"name": "id", "type": "INTEGER"}, {"name": "name", "type": "VARCHAR"}, {"name": "amount", "type": "DOUBLE"}]
ROWS = [{"id": 1, "name": "Alice", "amount": 99.5}, {"id": 2, "name": "Bob", "amount": 150.0}]


def _make_agent(response_text: str) -> LLMAgent:
    agent = LLMAgent()
    agent._call = MagicMock(return_value=response_text)
    return agent


def test_describe_calls_llm():
    agent = _make_agent("This dataset contains sales records.")
    result = agent.describe("sales", COLS, ROWS, 100)
    assert "sales" in agent._call.call_args[0][0]
    assert result == "This dataset contains sales records."


def test_ask_embeds_question():
    agent = _make_agent("The max amount is 150.")
    result = agent.ask("sales", COLS, ROWS, 100, "What is the max amount?")
    prompt = agent._call.call_args[0][0]
    assert "What is the max amount?" in prompt
    assert result == "The max amount is 150."


def test_generate_sql_strips_markdown():
    agent = _make_agent("```sql\nSELECT * FROM sales LIMIT 500\n```")
    sql = agent.generate_sql("sales", COLS, "Show all rows")
    assert "```" not in sql
    assert "SELECT" in sql.upper()


def test_generate_sql_plain():
    agent = _make_agent("SELECT id, name FROM sales LIMIT 500")
    sql = agent.generate_sql("sales", COLS, "Show id and name")
    assert sql == "SELECT id, name FROM sales LIMIT 500"


def test_recommend_chart_bar():
    response = json.dumps({
        "type": "bar", "x": "name", "y": "amount",
        "title": "Amount by Name", "insight": "Bob has the highest amount."
    })
    agent = _make_agent(response)
    chart = agent.recommend_chart("Amount by name?", COLS, ROWS)
    assert chart["type"] == "bar"
    assert chart["x"] == "name"


def test_recommend_chart_invalid_json_fallback():
    agent = _make_agent("not valid json at all")
    chart = agent.recommend_chart("Any question?", COLS, ROWS)
    assert chart["type"] == "table"


def test_recommend_chart_strips_markdown():
    raw = "```json\n" + json.dumps({"type": "pie", "x": "name", "y": "amount", "title": "Pie", "insight": ""}) + "\n```"
    agent = _make_agent(raw)
    chart = agent.recommend_chart("Breakdown?", COLS, ROWS)
    assert chart["type"] == "pie"


def test_ollama_unreachable_returns_message():
    agent = LLMAgent()
    # Patch urllib to simulate connection failure
    import urllib.error
    with patch("urllib.request.urlopen", side_effect=OSError("Connection refused")):
        result = agent._call("test prompt")
    assert "unreachable" in result.lower() or "ollama" in result.lower()


def test_ollama_model_not_found():
    import urllib.error
    mock_err = urllib.error.HTTPError(url="", code=404, msg="Not Found", hdrs=None, fp=None)
    with patch("urllib.request.urlopen", side_effect=mock_err):
        agent = LLMAgent()
        result = agent._call("test")
    assert "not found" in result.lower() or "pull" in result.lower()
