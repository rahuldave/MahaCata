"""The runnable sandbox, Broker Gateway MCP and provcat-ro tour.

Checks that ``tours/sandbox-mcp/run.sh`` executes cleanly (on Linux hosts where
``bwrap`` user namespaces work), cleans up its scratch folder, and produces
output matching every verbatim plain code block in ``docs/sandbox-mcp-tour.md``.
Also checks ``start.sh`` / ``stop.sh`` shell hygiene, probe failure paths, and
doc heading anchors.
"""

from __future__ import annotations

import importlib.util
import os
import re
import shutil
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest

from provrun import probe_bwrap

ROOT = Path(__file__).resolve().parents[3]
TOURS = ROOT / "tours" / "sandbox-mcp"
SCRIPT = TOURS / "run.sh"
PAGE = ROOT / "docs" / "sandbox-mcp-tour.md"
DOCKER_STEPS = ("Step 3:",)
PAGE_DIR = "/tmp/sandbox-mcp-tour"

pytestmark = pytest.mark.skipif(shutil.which("bash") is None, reason="the tour needs bash")


def _env(tour_dir: Path, **extra: str) -> dict[str, str]:
    drop = ("PROVCAT_", "PROVRUN_", "TOUR_", "OTEL_", "LOGFIRE_", "MLFLOW_")
    env = {k: v for k, v in os.environ.items() if not k.startswith(drop)}
    env["TOUR_DIR"] = str(tour_dir)
    env.update(extra)
    return env


class _Normal:
    """Normalize dynamic run IDs, commit hashes and paths consistently across steps."""

    PATTERNS = [
        ("RUN", r"run-\d{8}T\d{6}Z-[0-9a-f]{8}"),
        ("COMMIT", r"commit:[0-9a-f]{64}"),
        ("HEX", r"\b[0-9a-f]{64}\b"),
    ]

    def __init__(self, tour_dir: str) -> None:
        self.tour_dir = tour_dir
        self.seen: dict[str, str] = {}

    def __call__(self, text: str) -> str:
        for d in sorted({self.tour_dir, os.path.realpath(self.tour_dir)}, key=len, reverse=True):
            text = text.replace(d, "<TOUR>")
        text = text.replace("/private<TOUR>", "<TOUR>")
        for kind, pattern in self.PATTERNS:
            text = re.sub(pattern, lambda m, kind=kind: self._name(kind, m.group(0)), text)
        return text

    def _name(self, kind: str, value: str) -> str:
        if value not in self.seen:
            idx = sum(v.startswith(f"<{kind}") for v in self.seen.values()) + 1
            self.seen[value] = f"<{kind}{idx}>"
        return self.seen[value]


def _script_steps(out: str) -> dict[str, str]:
    parts = re.split(r"^==== (.*)$", out, flags=re.M)
    return {parts[i]: parts[i + 1].strip("\n") for i in range(1, len(parts), 2)}


def _blocks(text: str) -> list[str]:
    """Return plain fenced code blocks (no language tag) from Markdown text."""
    blocks, block, fence = [], [], None
    for line in text.splitlines():
        if fence is None and line.startswith("```"):
            fence, block = line.rstrip(), []
        elif fence is not None and line.rstrip() == "```":
            if fence == "```":
                blocks.append("\n".join(block).strip("\n"))
            fence = None
        elif fence is not None:
            block.append(line)
    return blocks


def _page_steps(page: str) -> dict[str, str]:
    return {
        title: "\n\n".join(_blocks(body))
        for title, body in re.findall(r"^## (Step \d+:[^\n]*)\n(.*?)(?=^## |\Z)", page, flags=re.M | re.S)
    }


def _heading_ids(page: str) -> set[str]:
    from smalldocs.markdown import render, split_front_matter

    meta, body = split_front_matter(page)
    env = {"title": meta.get("title")}
    render(body, env)
    return {h["id"] for h in env.get("headings", [])}


def _load_tour_steps_module():
    spec = importlib.util.spec_from_file_location("sandbox_mcp_tour_steps", TOURS / "tour_steps.py")
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope="module")
def offline_run(tmp_path_factory: pytest.TempPathFactory) -> tuple[subprocess.CompletedProcess[str], Path]:
    probe = probe_bwrap()
    if not probe.ok:
        pytest.skip(f"bwrap unavailable in this test environment: {probe.error}")
    tour_dir = tmp_path_factory.mktemp("sandbox_mcp_tour") / "tour dir"
    done = subprocess.run(
        ["bash", str(SCRIPT)],
        cwd=ROOT,
        env=_env(tour_dir),
        capture_output=True,
        text=True,
        timeout=180,
    )
    return done, tour_dir


def test_offline_tour_runs_and_cleans_up(offline_run: tuple[subprocess.CompletedProcess[str], Path]) -> None:
    done, tour_dir = offline_run
    assert done.returncode == 0, done.stdout[-3000:] + done.stderr[-3000:]
    assert not tour_dir.exists()


def test_doc_page_matches_offline_script_output(offline_run: tuple[subprocess.CompletedProcess[str], Path]) -> None:
    done, tour_dir = offline_run
    script = _script_steps(done.stdout)
    page = {t: b for t, b in _page_steps(PAGE.read_text(encoding="utf-8")).items() if not t.startswith(DOCKER_STEPS)}
    assert list(page) == list(script)
    shown_normal, ran_normal = _Normal(PAGE_DIR), _Normal(str(tour_dir))
    for title in script:
        assert shown_normal(page[title]) == ran_normal(script[title]), title


def test_doc_page_shows_docker_step_command() -> None:
    script_text = SCRIPT.read_text(encoding="utf-8")
    assert 'step "Step 3: Run the same worker in hardened Docker"' in script_text
    page_steps = _page_steps(PAGE.read_text(encoding="utf-8"))
    docker_step = page_steps["Step 3: Run the same worker in hardened Docker"]
    cmds = [line[2:] for line in docker_step.splitlines() if line.startswith("$ ")]
    assert cmds == ['uv run python tours/sandbox-mcp/tour_steps.py run-docker "$TOUR_DIR"']


def test_doc_page_code_table_paths_exist() -> None:
    text = PAGE.read_text(encoding="utf-8")
    table = text.split("## Where each step lives in the code", 1)[1]
    paths = re.findall(r"`((?:packages|examples|tours)/[^`]+)`", table)
    assert paths
    missing = [p for p in paths if not (ROOT / p).exists()]
    assert missing == []


def test_links_into_sandbox_mcp_tour_land_on_a_heading() -> None:
    ids = _heading_ids(PAGE.read_text(encoding="utf-8"))
    linked = {
        p.name: set(re.findall(r"sandbox-mcp-tour(?:\.md|\.html|/)?#([^)\s\"'>]+)", p.read_text(encoding="utf-8")))
        for p in sorted((ROOT / "docs").rglob("*.md"))
        if "_site" not in p.parts
    }
    assert {n: a - ids for n, a in linked.items() if a - ids} == {}


@pytest.mark.parametrize("bad_args", [["--bogus"], ["--docker", "--bogus"], [""]])
def test_run_sh_rejects_bad_arguments(tmp_path: Path, bad_args: list[str]) -> None:
    done = subprocess.run(
        ["bash", str(SCRIPT), *bad_args],
        cwd=ROOT,
        env=_env(tmp_path / "tour"),
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert done.returncode == 1
    assert "unknown arguments" in done.stderr


def test_tour_steps_probe_failure_uses_error_field(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    mod = _load_tour_steps_module()
    bad_bwrap = SimpleNamespace(ok=False, error="userns disabled")
    bad_docker = SimpleNamespace(ok=False, error="daemon offline")
    monkeypatch.setattr(mod, "probe_bwrap", lambda: bad_bwrap)
    monkeypatch.setattr(mod, "probe_docker", lambda: bad_docker)

    for fn in (mod.cmd_run_bwrap, mod.cmd_broker_mcp, mod.cmd_provcat_ro):
        with pytest.raises(RuntimeError, match="userns disabled"):
            fn(tmp_path)
    with pytest.raises(RuntimeError, match="daemon offline"):
        mod.cmd_run_docker(tmp_path)


@pytest.mark.parametrize("shell", ["bash", "zsh"])
def test_start_and_stop_round_trip_and_guards(tmp_path: Path, shell: str) -> None:
    if shutil.which(shell) is None:
        pytest.skip(f"{shell} not installed")
    tour_dir = tmp_path / "rt-tour"
    env = _env(
        tour_dir,
        OTEL_EXPORTER_OTLP_ENDPOINT="http://127.0.0.1:4318",
        MLFLOW_TRACKING_URI="http://127.0.0.1:5000",
    )
    # 1. Start with multiple telemetry vars (verifies zsh without SH_WORD_SPLIT),
    #    mutate TOUR_DIR and cd away before stop.sh, verify original dir is still removed and env restored.
    cmd = (
        "source tours/sandbox-mcp/start.sh > /dev/null; "
        'if [ -n "${OTEL_EXPORTER_OTLP_ENDPOINT:-}" ] || [ -n "${MLFLOW_TRACKING_URI:-}" ]; then '
        'echo "telemetry vars not cleared"; exit 1; fi; '
        'mkdir -p "$TOUR_DIR/ro" && printf hi > "$TOUR_DIR/ro/f.txt"; '
        'chmod 0444 "$TOUR_DIR/ro/f.txt" && chmod 0555 "$TOUR_DIR/ro"; '
        'TOUR_DIR="/tmp/wrong-mutated-dir"; '
        "source tours/sandbox-mcp/stop.sh; "
        'if [ "${OTEL_EXPORTER_OTLP_ENDPOINT:-}" != "http://127.0.0.1:4318" ] || '
        '[ "${MLFLOW_TRACKING_URI:-}" != "http://127.0.0.1:5000" ]; then '
        'echo "telemetry vars not restored"; exit 1; fi'
    )
    done = subprocess.run([shell, "-c", cmd], cwd=ROOT, env=env, capture_output=True, text=True, timeout=30)
    assert done.returncode == 0, done.stdout + done.stderr
    assert not tour_dir.exists()

    # 2. Double start in the same shell is refused cleanly.
    double_cmd = (
        "source tours/sandbox-mcp/start.sh > /dev/null; "
        "if source tours/sandbox-mcp/start.sh 2>&1; then echo 'should have failed'; exit 1; fi; "
        "source tours/sandbox-mcp/stop.sh"
    )
    done2 = subprocess.run(
        [shell, "-c", double_cmd],
        cwd=ROOT,
        env=_env(tmp_path / "double"),
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert done2.returncode == 0, done2.stdout + done2.stderr
    assert not (tmp_path / "double").exists()

    # 3. Existing non-tour directory is refused and untouched.
    non_tour = tmp_path / "keep-me"
    non_tour.mkdir()
    (non_tour / "note.txt").write_text("keep", encoding="utf-8")
    done3 = subprocess.run(
        [shell, "-c", "source tours/sandbox-mcp/start.sh"],
        cwd=ROOT,
        env=_env(non_tour),
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert done3.returncode != 0
    assert "not a tour folder" in done3.stderr
    assert (non_tour / "note.txt").read_text(encoding="utf-8") == "keep"

    # 4. Symlink with trailing slash pointing to a dir with marker is refused by both start.sh and stop.sh.
    target = tmp_path / "real-target"
    target.mkdir()
    (target / ".sandbox-mcp-tour").write_text("", encoding="utf-8")
    (target / "precious.txt").write_text("do-not-delete", encoding="utf-8")
    link = tmp_path / "sym-tour"
    link.symlink_to(target)
    sym_env = _env(link)
    sym_env["TOUR_DIR"] = f"{link}/"
    done4 = subprocess.run(
        [shell, "-c", "source tours/sandbox-mcp/start.sh"],
        cwd=ROOT,
        env=sym_env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert done4.returncode != 0
    done5 = subprocess.run(
        [shell, "-c", "source tours/sandbox-mcp/stop.sh"],
        cwd=ROOT,
        env=sym_env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert "no tour" in done5.stderr
    assert (target / "precious.txt").read_text(encoding="utf-8") == "do-not-delete"
