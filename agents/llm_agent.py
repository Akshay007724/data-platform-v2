from __future__ import annotations
import json, os
import urllib.request
import urllib.error

OLLAMA_HOST  = os.getenv("OLLAMA_HOST",  "http://ollama:11434")
OLLAMA_MODEL = os.getenv("OLLAMA_MODEL", "llama3.2")
_TIMEOUT     = 120  # llama3.2 on CPU can take 60-90s


class LLMAgent:
    def __init__(self):
        self.host  = OLLAMA_HOST.rstrip("/")
        self.model = OLLAMA_MODEL

    def _call(self, prompt: str) -> str:
        payload = json.dumps({"model": self.model, "prompt": prompt, "stream": False}).encode()
        req = urllib.request.Request(
            f"{self.host}/api/generate",
            data=payload,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=_TIMEOUT) as resp:
                body = json.loads(resp.read())
                return body.get("response", "").strip()
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return f"Model '{self.model}' not found in Ollama. Run: docker exec data-platform-v2-ollama-1 ollama pull {self.model}"
            return f"Ollama HTTP error {e.code}: {e.reason}"
        except (urllib.error.URLError, OSError, TimeoutError) as e:
            return f"Ollama unreachable ({e}). Run: docker compose up ollama"

    def _ctx(self, dataset_name: str, columns: list[dict], sample_rows: list[dict], row_count: int) -> str:
        col_str = ", ".join(f"{c['name']}({c['type']})" for c in columns[:20])
        rows_str = "\n".join(json.dumps(r) for r in sample_rows[:3])
        return (
            f"Dataset: {dataset_name}\n"
            f"Rows: {row_count}\n"
            f"Columns: {col_str}\n"
            f"Sample rows:\n{rows_str}"
        )

    def describe(self, dataset_name: str, columns: list[dict], sample_rows: list[dict], row_count: int) -> str:
        ctx = self._ctx(dataset_name, columns, sample_rows, row_count)
        prompt = (
            f"{ctx}\n\n"
            "In 3-5 sentences, describe what this dataset is about and its key characteristics. "
            "Be concise and factual."
        )
        return self._call(prompt)

    def ask(self, dataset_name: str, columns: list[dict], sample_rows: list[dict], row_count: int, question: str) -> str:
        ctx = self._ctx(dataset_name, columns, sample_rows, row_count)
        prompt = (
            f"{ctx}\n\n"
            f"Question: {question}\n\n"
            "Answer concisely based on the dataset context above."
        )
        return self._call(prompt)

    def generate_sql(self, dataset_name: str, columns: list[dict], question: str) -> str:
        col_str = ", ".join(f"{c['name']}({c['type']})" for c in columns[:20])
        prompt = (
            f"You are a DuckDB SQL expert. Generate a SELECT query to answer the question.\n"
            f"Dataset: {dataset_name}\n"
            f"Columns: {col_str}\n"
            f"Question: {question}\n\n"
            f"Rules:\n"
            f"- Table name is exactly \"{dataset_name}\" with no schema prefix\n"
            f"- SELECT only, no INSERT/UPDATE/DELETE\n"
            f"- Add LIMIT 500 unless aggregation\n"
            f"- Return ONLY the raw SQL, no markdown, no explanation"
        )
        raw = self._call(prompt)
        # Strip markdown fences
        raw = raw.strip()
        if raw.startswith("```"):
            lines = raw.split("\n")
            lines = [l for l in lines if not l.strip().startswith("```")]
            raw = "\n".join(lines).strip()
        return raw

    def recommend_chart(self, question: str, columns: list[dict], data: list[dict]) -> dict:
        col_str = json.dumps({c["name"]: c["type"] for c in columns})
        sample = json.dumps(data[:5])
        n = len(data)
        prompt = (
            f"Given a query result, recommend the best chart.\n"
            f"Question: {question}\n"
            f"Columns: {col_str}\n"
            f"Sample data (first 5 rows): {sample}\n"
            f"Row count: {n}\n\n"
            f"Return ONLY valid JSON (no markdown):\n"
            f"{{\"type\":\"bar|line|pie|doughnut|scatter|table\",\"x\":\"col_name\",\"y\":\"col_name\","
            f"\"title\":\"short title\",\"insight\":\"one sentence finding\"}}\n\n"
            f"Rules:\n"
            f"- type=line if x is date/time and y is numeric\n"
            f"- type=bar if x is categorical and y is numeric and rows <= 20\n"
            f"- type=pie or doughnut if x is categorical, y is numeric, rows <= 8, values sum to meaningful total\n"
            f"- type=scatter if two numeric columns\n"
            f"- type=table if > 3 columns or no clear x/y pattern\n"
            f"- x and y must be exact column names from the result\n"
            f"- title is max 50 chars"
        )
        raw = self._call(prompt).strip()
        # Strip markdown fences
        if raw.startswith("```"):
            lines = raw.split("\n")
            lines = [l for l in lines if not l.strip().startswith("```")]
            raw = "\n".join(lines).strip()
        try:
            return json.loads(raw)
        except (json.JSONDecodeError, ValueError):
            return {"type": "table", "x": "", "y": "", "title": question[:50], "insight": ""}
