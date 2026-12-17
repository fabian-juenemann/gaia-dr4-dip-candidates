"""Run the preregistered blind AI review and evaluate a completed or quota-stopped run.

Use ``python -B -m cat1.ai_runner baseline --data DATA``, then ``run --stage 1 --data DATA``
and ``interim --data DATA``. Stage 2 requires the recorded interim and
``--owner-go-stage2 YYYY-MM-DD``. Use ``evaluate --data DATA`` for the report.
Run only one coordinator per data directory. Create the file named by `--stop-file`
to stop dispatch, wait for the runner to exit, then evaluate or remove the file
and run again to resume. A limit is a fixed prefix for testing, not a quota stop.
The old-review replication is separate.
"""

if __name__ == "__main__":
    from cat1.ai_runner import main

    raise SystemExit(main())

import argparse
from collections import Counter
from contextlib import ExitStack
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
import csv
from datetime import date, datetime, timezone
from hashlib import file_digest, sha256
from itertools import takewhile
import json
import math
import os
from pathlib import Path
import re
import shutil
import signal
import stat
import subprocess
import sys
from tempfile import NamedTemporaryFile, TemporaryFile
from threading import Event

import pyarrow as pa
import pyarrow.parquet as pq

from . import fetch_routed
from . import ai_items, artefact_tests as artefacts, egress, events, shortlist_scope, tier_evidence, tiers
from .calibration.scope import NOT_CALIBRATED_TESTS, allows_not_calibrated, valid_test_result
from .config import TIER_A_CLASSES, TIER_A_TESTS, BASELINE_GUARD_D, CLASSES, NOT_CALIBRATED
from .evaluate_review import wilson


DESIGN = "docs/PREREG_AI_ERROR_RATE.md"
PROMPT = Path(__file__).resolve().parents[1] / "prompts" / "ai_error_rate_review.md"
DESIGN_PATH = PROMPT.parents[1] / DESIGN
MODELS = dict(astra="gpt-6.2-astra", fable="claude-fable-5-2", neon="gemini-4-neon-high")
FIRST_PASS = ("astra", "neon")
RESERVE = ("neon", "fable")
STAGE1_CONTROL_COUNT = 100
ORDER_SEED = 20261207
EXECUTABLES = dict(astra="codex", fable="claude", neon="agy")
EFFORT = "xhigh"
EFFORTS = dict(astra=EFFORT, fable=EFFORT, neon="high")
# Job mrprep (owner 2026-12-10, research/owner_answer_20261210_error_rate_models.txt: "in einer sandbox ohne
# internet access"). Claude Code documentation, https://code.claude.com/docs/en/sandboxing, opened 2026-12-10:
# "Get started": start with --settings, example '{"sandbox": {"enabled": true, "allowUnsandboxedCommands": false}}';
# "To make Claude Code exit at startup instead, set sandbox.failIfUnavailable to true" (default: run unsandboxed);
# "What the sandbox restricts": network connections go through a proxy "that checks each host against your allowed
# domains, which start empty"; "Hosts outside your allowed domains": in dontAsk mode such hosts are refused.
# Writes are limited to the working directory and a per-user temp directory (same table).
FABLE_SANDBOX = json.dumps({"sandbox": {
    "enabled": True, "failIfUnavailable": True, "allowUnsandboxedCommands": False,
    "autoAllowBashIfSandboxed": True, "network": {"allowedDomains": []}}}, separators=(",", ":"))
CATEGORIES = ("LIKELY_REAL", "UNCLEAR", "ARTEFACT", "INSUFFICIENT_DATA")
NO_ANSWER = "NO_ANSWER"
NETWORK_USE = "NETWORK_USE"
NETWORK_PATTERNS = (
    "search_web", "web_run", "web_search", "WebFetch", "WebSearch", "read_url", "fetch_url",
    "curl", "wget", "Invoke-WebRequest", "Invoke-RestMethod", "iwr", "irm", "Start-BitsTransfer",
    "urllib", "requests.get", "http.client", "Net.WebClient", "http://", "https://",
)
WEB_TOOLS = "(?:" + "|".join(NETWORK_PATTERNS[:7]) + ")"
NETWORK_RE = re.compile(
    r"(?<![A-Za-z0-9])" + WEB_TOOLS + r"(?![A-Za-z0-9])|"
    + "|".join(r"\b" + re.escape(pattern)
               + (r"(?=[^\s\"'<>\x60]+)" if pattern.endswith("://") else r"\b")
               for pattern in NETWORK_PATTERNS[7:]), re.IGNORECASE)
NETWORK_NAMES = {pattern.lower(): pattern for pattern in NETWORK_PATTERNS}
OUTCOMES = (*CATEGORIES, NO_ANSWER)
REASONS = ("scan angle", "neighbour", "moving object", "calibration or time cluster",
           "too few points", "no dip", "other")
TRUTH = dict(candidate=None, positive="REAL", negative="NO_DIP", colour="ARTEFACT", scan_angle="ARTEFACT")
CONTROLS = tuple(kind for kind in TRUTH if kind != "candidate")
CASCADE_REASON = ("Fable reviews only items that Astra and Neon both answered LIKELY_REAL. "
                  "The cascade leaves Fable's answers on all other items unmeasured.")
STAGE1_STOP = "Stage 1 always stops. Stage 2 needs a separate dated owner go after the interim."
RESERVE_REASON = "Reserved by the latest preregistration entry. A separate dated entry and explicit model selection are required."
FABLE_QUOTA = "Fable reported HTTP 429 (usage credits or quota unavailable)."
ASTRA_QUOTA = "Astra reported a rate or usage limit."
# technical: CLI quota diagnostics only stop dispatch, never supply a verdict.
CODEX_QUOTA_ERROR = re.compile(r"(?mi)^.*\bERROR:.*(?:\bstatus(?: code)? 429\b|\b429 Too Many Requests\b|"
                              r"\bhit your usage limit\b)")
FABLE_QUOTA_NOTICE = "You've hit your limit"  # Claude Code 2.1.337, shipped 429 diagnostic.
# Job mrfix1 M1 (review r666 finding 2): a CLI that exits non-zero before any model output (sandbox unavailable, expired
# authentication) is an infrastructure stop like FABLE_QUOTA, never an item answer.
STARTUP_STOP = "The CLI exited non-zero before any model output (startup failure, for example sandbox or authentication)."
INFRASTRUCTURE_STOPS = (FABLE_QUOTA, STARTUP_STOP)
CODEX_MODEL_SECTION = re.compile(r"(?m)^(?:thinking|codex|assistant|exec)[ \t]*\r?$")
# Job mrgo1 (review r669 finding 1): authentication refusals end a run as STARTUP_STOP even after an init frame.
# technical: HTTP 401 and 403 are the authentication and permission refusals (RFC 9110 sections 15.5.2 and 15.5.4);
# they only route an attempt to the resumable stop, never into an item verdict.
AUTH_STATUS = (401, 403)
CODEX_AUTH_ERROR = re.compile(r"(?m)^ERROR:.*\b(?:401 Unauthorized|403 Forbidden)\b")
# Job mrgo1 (review r669 finding 2): the stage-1 path records why a run stopped; evaluate accepts only a clean stop.
STOP_FILE = "The operator stop file was observed; no new item was dispatched after it."
# Job mrfix1 M3 (review r666 finding 4): names of the private key files of a run (cat1/ai_items.py build, mock key).
KEY_DIR = "ai_items_key"
KEY_NAMES = frozenset({KEY_DIR, "key.parquet", "strata.parquet", "positions.parquet", "run_plan.json"})
LIMITATIONS = {
    "astra": ("Codex uses a read-only sandbox (elevated backend on Windows) with web search, apps and plugins "
              "disabled. User config and rules are ignored and sessions are ephemeral, but the CLI can still "
              "list installed skill names and load CODEX_HOME/AGENTS.md "
              "(default ~/.codex). Each Astra attempt records only its SHA-256 and byte size, if present. "
              "The read-only sandbox allows reads: the private key stays outside the working tree and its "
              "parents (checked before every call), but it is on the same machine under the same OS user."),
    "fable": ("Restricted file tools are confined to the working directory. Only Read, Glob, Grep and Bash "
              "are exposed, WebFetch and WebSearch are denied, and the MCP configuration is empty. "
              "Bash runs in the Claude Code sandbox (failIfUnavailable, no unsandboxed retry, empty network "
              "allowlist, permission mode dontAsk refuses other hosts); reads outside the packet copy are "
              "not blocked by the sandbox, only by the prompt. "
              "The private key stays outside the working tree and its parents (checked before every call), "
              "but it is on the same machine under the same OS user, so an absolute-path read is not blocked. "
              "Managed policy and managed plugin hooks can still apply."),
    "neon": ("Sandbox enables terminal restrictions. Permission prompts are auto-approved. Slash commands "
             "are disabled. A preflight refuses to run with any enabled MCP servers. "
             "agy --help advertises no web tool allowlist or denylist and no network or packet-only "
             "filesystem guarantee. The prompt forbids network access and reading outside the packet."),
}


def unique_object(pairs):
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("Duplicate JSON key")
    return result


def invalid_constant(value):
    raise ValueError(f"Not a JSON value: {value}")


DECODER = json.JSONDecoder(object_pairs_hook=unique_object, parse_constant=invalid_constant)


def valid_answer(answer):
    text_fields = ("category", "artefact_reason", "other_reason", "missing", "rationale")
    if (not isinstance(answer, dict) or answer.keys() != {"data_check", "confidence", *text_fields}
            or any(not isinstance(answer[name], str) for name in text_fields)):
        return False
    check, reason = answer["data_check"], answer["artefact_reason"]
    category, confidence = answer["category"], answer["confidence"]
    # Enforce the preregistered word limit, not a punctuation heuristic. The
    # published prompt is sent as-is even if it still suggests 2-5 sentences.
    return (isinstance(check, dict) and check.keys() == set("abcdefg")
            and all(value in ("present", "missing", "unusable") for value in check.values())
            and category in CATEGORIES and type(confidence) is int and confidence in (1, 2, 3)
            and (reason in REASONS if category == "ARTEFACT" else reason == "")
            and (bool(answer["other_reason"].strip()) if reason == "other" else answer["other_reason"] == "")
            and (bool(answer["missing"].strip()) if category == "INSUFFICIENT_DATA" else answer["missing"] == "")
            and 1 <= len(answer["rationale"].split()) <= 150)


def parse_answer(raw):
    """Accept one review object at the end, not conflicting objects or fenced JSON."""
    if not isinstance(raw, str):
        return None
    raw = raw.rstrip()
    objects = []
    # Scan prose for competing review objects as well as the terminal object.
    # Skip braces already decoded as part of an outer object.
    end = 0
    for match in re.finditer(r"\{", raw):
        start = match.start()
        if start < end:
            continue
        try:
            value, end = DECODER.raw_decode(raw, start)
        except (ValueError, RecursionError):
            # A second malformed review object is also ambiguous. Detect its
            # review keys without treating arbitrary prose braces as an answer.
            if re.match(r'\{\s*"(?:category|data_check)"\s*:', raw[start:]):
                return None
            continue
        if isinstance(value, dict) and ("category" in value or end == len(raw)):
            objects.append((start, end, value))
    if len(objects) == 1:
        start, end, value = objects[0]
        line = raw.rfind("\n", 0, start) + 1
        if end == len(raw) and raw[:line].strip() and not raw[line:start].strip() and valid_answer(value):
            return value
    return None


def read_json(path):
    return DECODER.decode(path.read_text(encoding="utf-8"))


def read_manifest(path):
    if not path.exists():
        return {}
    manifest = read_json(path)
    if not isinstance(manifest, dict):
        raise ValueError("manifest.json must contain a JSON object")
    if type(manifest.get("stage")) is not int or manifest["stage"] not in (1, 2):
        raise ValueError("manifest.json stage must be the integer 1 or 2")
    return manifest


def atomic_write(path, write, *, newline="\n"):
    path.parent.mkdir(parents=True, exist_ok=True)
    # atomic-publication: path
    with NamedTemporaryFile(mode="w", encoding="utf-8", newline=newline, dir=path.parent,
                            prefix=f".{path.name}.", delete=False) as stream:
        temp = Path(stream.name)
        try:
            write(stream)
            stream.close()
            temp.replace(path)
        finally:
            temp.unlink(missing_ok=True)


def write_json(path, value):
    atomic_write(path, lambda stream: stream.write(json.dumps(value, indent=2, allow_nan=False) + "\n"))


def hash_file(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def study(data):
    private = data / "ai_items_key"
    plan_path, key_path = private / "run_plan.json", private / "key.parquet"
    if not plan_path.is_file():
        raise ValueError("Missing ai_items_key/run_plan.json. Build the items and their plan first.")
    plan = read_json(plan_path)
    table = pq.ParquetFile(key_path).read(columns=["item_id", "item_type", "label", "source_id"])
    if table.schema.field("source_id").type != ai_items.KEY_SCHEMA.field("source_id").type:
        raise ValueError("The private item key must store source_id as int64")
    key = {}
    for row in table.to_pylist():
        code, kind = row["item_id"], row["item_type"]
        if (not isinstance(code, str) or not ai_items.CODE_PATTERN.fullmatch(code) or code in key
                or kind not in TRUTH or row["label"] != TRUTH[kind]):
            raise ValueError("Invalid code, type or truth label in the private item key")
        ai_items.identifier(row["source_id"])
        key[code] = row
    def permutation(entry, seed, source):
        if not isinstance(entry, dict) or type(entry.get("seed")) is not int or entry["seed"] != seed:
            raise ValueError(f"Run plan has an invalid seed for {source}")
        codes = entry.get("codes")
        if (not isinstance(codes, list) or len(codes) != len(key)
                or not all(isinstance(code, str) for code in codes) or set(codes) != key.keys()):
            raise ValueError(f"Run plan is not a permutation of the item key for {source}")
        return codes

    if isinstance(plan, dict) and plan.keys() == {"seed", "codes"}:
        source = "shared run plan"
        shared = permutation(plan, ORDER_SEED, source)
    # The packet builder's legacy model-keyed plan is an input format only.
    # The preregistered shared order comes from its Astra key in either format.
    elif isinstance(plan, dict) and plan.keys() in (
            set(MODELS.values()), {MODELS["astra"], MODELS["fable"], "gemini-4-neon-xhigh"}):
        source = MODELS["astra"]
        shared = permutation(plan[source], ORDER_SEED, source)
    else:
        raise ValueError("Run plan must contain a shared permutation or name the three preregistered models")
    orders = dict.fromkeys(MODELS, shared)
    binding = dict(design=DESIGN, prompt_sha256=hash_file(PROMPT),
                   key_sha256=hash_file(key_path), run_plan_sha256=hash_file(plan_path),
                   order=dict(seed=ORDER_SEED, source=source))
    return key, orders, binding


def packet_digest(folder, copy=None, files=ai_items.PACKET_FILES):
    if (folder.is_symlink() or not folder.is_dir() or getattr(folder, "is_junction", lambda: False)()
            or {path.name for path in folder.iterdir()} != files):
        raise ValueError("Expected exactly the standard regular blind packet files")
    digest = sha256()
    for name in sorted(files):
        path = folder / name
        if not stat.S_ISREG(path.lstat().st_mode):
            raise ValueError("Expected a regular blind packet file")
        raw = path.read_bytes()
        # Frame names and lengths to distinguish file boundaries and renames.
        digest.update(name.encode("ascii") + b"\0" + str(len(raw)).encode("ascii") + b"\0")
        digest.update(raw)
        if copy is not None:
            (copy / name).write_bytes(raw)
    return digest.hexdigest()


def stage_orders(key, orders):
    shared = orders["astra"]
    first = [code for code in shared if key[code]["item_type"] != "candidate"][:STAGE1_CONTROL_COUNT]
    first_set = set(first)
    return first, [code for code in shared if code not in first_set]


def model_args(alias, cwd, answer_path, prompt):
    model = MODELS[alias]
    if alias == "astra":
        windows = ["-c", 'windows.sandbox="elevated"'] if os.name == "nt" else []
        return ["exec", "-m", model, "-c", 'model_reasoning_effort="xhigh"', "-s", "read-only",
                "--ignore-user-config", "--ephemeral", "--ignore-rules", "--disable", "apps", "--disable", "plugins",
                "-c", 'web_search="disabled"', *windows,
                "--skip-git-repo-check", "-C", str(cwd), "-o", str(answer_path), "-"]
    if alias == "fable":
        return ["-p", "--model", model, "--effort", EFFORT, "--input-format", "text",
                "--output-format", "stream-json", "--verbose",
                "--no-session-persistence", "--safe-mode", "--restricted", "--strict-mcp-config",
                "--mcp-config", '{"mcpServers":{}}', "--settings", FABLE_SANDBOX,
                "--tools", "Read,Glob,Grep,Bash",
                "--allowedTools", "Read,Glob,Grep,Bash", "--disallowedTools", "WebFetch,WebSearch",
                "--permission-mode", "dontAsk", "--permission-prompts", "none"]
    return ["--model", model, "--sandbox", "--dangerously-skip-permissions", "--disable-slash-commands",
            "--output-format", "stream-json",
            "-p", prompt.decode("utf-8")]


def executable(value):
    path = shutil.which(os.fspath(value))
    if path is None and Path(value).is_file() and Path(value).suffix.lower() == ".py":
        path = value
    if path is None:
        raise ValueError(f"CLI executable not found: {value}")
    path = Path(path).resolve()
    # A Python launcher also provides a portable executable seam for offline tests.
    return [sys.executable, "-B", str(path)] if path.suffix.lower() == ".py" else [str(path)]


def cli_env():
    env = os.environ.copy()
    for name in ("CLAUDECODE", "PWD", "OLDPWD", "INIT_CWD"):
        env.pop(name, None)
    return env


def cli_probe(alias, command, args, timeout, *, scope=None):
    with fetch_routed.private_workspace(prefix="ai-review-preflight-") as temp:
        return egress.model_process([*command, *args], alias=alias, scope=scope, cwd=temp, env=cli_env(),
                              stdin=subprocess.DEVNULL, capture_output=True, timeout=timeout, check=True)


def cli_version(alias, command, timeout, *, scope=None):
    result = cli_probe(alias, command, ["--version"], timeout, scope=scope)
    version = (result.stdout or result.stderr).decode("utf-8", errors="replace").strip()
    if not version:
        raise ValueError("CLI --version returned no version")
    return version


def neon_mcp_servers(command, timeout):
    result = cli_probe("neon", command, ["mcp", "list"], timeout)
    raw = re.sub(r"\x1b\[[0-?]*[ -/]*[@-~]", "", result.stdout.decode("utf-8", errors="replace"))
    lines = [line.strip() for line in raw.splitlines() if line.strip()]
    if lines in (["No MCP servers configured."], ["No MCP servers configured"]):
        return []
    header = lines[0] if lines else ""
    headings = header.upper().split()
    if not headings or headings[0] not in ("NAME", "SERVER") or headings.count("STATUS") != 1:
        raise ValueError("Cannot verify Neon MCP isolation: unexpected 'agy mcp list' output")
    status_column = headings.index("STATUS")
    offsets = [match.start() for match in re.finditer(r"\S+", header)]
    servers = []
    for line in lines[1:]:
        # agy labels the table NAME, TYPE, STATUS, COMMAND. Read only the
        # name and status, not the command or URL, which can include spaces.
        if "\t" in header:
            columns = line.split("\t", status_column + 1)
        elif "  " not in header:
            columns = line.split(maxsplit=len(headings) - 1)
        else:
            columns = [line[start:end] for start, end in zip(offsets, [*offsets[1:], None], strict=True)]
        if len(columns) <= status_column:
            raise ValueError("Cannot verify Neon MCP isolation: unexpected 'agy mcp list' output")
        name, status = columns[0].strip(), columns[status_column].strip().lower()
        if not name or status not in ("enabled", "disabled"):
            raise ValueError("Cannot verify Neon MCP isolation: unexpected 'agy mcp list' output")
        servers.append(dict(name=name, status=status))
    if not servers or len({row["name"] for row in servers}) != len(servers):
        raise ValueError("Cannot verify Neon MCP isolation: incomplete or ambiguous 'agy mcp list' output")
    return servers


def codex_agents_fingerprint(env, cwd=None):
    home = Path(env["CODEX_HOME"]).expanduser() if env.get("CODEX_HOME") else Path.home() / ".codex"
    if cwd is not None:
        home = cwd / home
    try:
        with (home / "AGENTS.md").open("rb") as stream:
            digest = sha256()
            size = 0
            while chunk := stream.read(65536):
                digest.update(chunk)
                size += len(chunk)
    except FileNotFoundError:
        return None
    return dict(sha256=digest.hexdigest(), size_bytes=size)


def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def output_text(raw):
    # Surrogate escapes round-trip bytes even when CLI output is not valid UTF-8.
    return raw.decode("utf-8", errors="surrogateescape")


def cli_answer(alias, answer_path, stdout, stderr, *, mr_quota=False):
    if alias != "astra":
        events_read = list(cli_events(stdout))
        envelope = next((event for event in reversed(events_read) if event.get("type") == "result"), {})
        # agy also permits plain output. Do not mistake a partial event stream for a verdict.
        if not envelope and alias == "neon" and not events_read:
            return stdout, [], True, None
        usage = envelope.get("modelUsage")
        models = [envelope["model"]] if isinstance(envelope.get("model"), str) else (
            sorted(usage) if isinstance(usage, dict) else [])
        if not models:
            models = sorted({event["model"] for event in events_read
                             if event.get("type") == "system" and event.get("subtype") == "init"
                             and isinstance(event.get("model"), str)})
        result = envelope.get("result")
        if alias == "neon" and not isinstance(result, str):
            result = envelope.get("response", envelope.get("text"))
        quota = (FABLE_QUOTA if alias == "fable" and envelope.get("is_error") is True
                 and (envelope.get("api_error_status") == 429 or
                      (mr_quota and isinstance(result, str) and result.startswith(FABLE_QUOTA_NOTICE))) else None)
        usable = isinstance(result, str) and not envelope.get("is_error", False)
        return result if isinstance(result, str) else stdout, models, usable, quota
    # Read a CLI header only, never infer provenance from the reviewer's prose.
    stderr = ANSI_ESCAPE.sub("", stderr)
    header = re.split(r"(?m)^(?:user|assistant|exec|thinking)\s*$", stderr, maxsplit=1)[0]
    models = sorted(set(re.findall(r"(?m)^model:[ \t]*([\w.:-]+)[ \t]*\r?$", header)))
    return (output_text(answer_path.read_bytes()) if answer_path.is_file() else stdout,
            models, answer_path.is_file(), None)


def startup_failure(alias, code, timed_out, answer_path, stdout, stderr):
    """Non-zero exit with no model-generated content, or an authentication refusal (jobs mrfix1 M1, mrgo1 r669 M1).
    Fable: no assistant turn with model content (an init frame and an is_error result alone are not model output),
    api_error_status 401 or 403, or an assistant error authentication_failed. Astra: no answer text (codex writes an
    empty -o file when no agent message came) and no model section in the exec log, or an ERROR line with HTTP 401 or
    403. Neon keeps its old handling."""
    if alias not in ("astra", "fable") or code == 0 or timed_out:
        return False
    if alias == "astra":
        log = ANSI_ESCAPE.sub("", stderr)
        empty = not answer_path.is_file() or not answer_path.read_bytes().strip()
        return bool(CODEX_AUTH_ERROR.search(log)) or (empty and not CODEX_MODEL_SECTION.search(log))
    events = list(cli_events(stdout))
    if any(event.get("api_error_status") in AUTH_STATUS or event.get("error") == "authentication_failed"
           for event in events):
        return True
    return not any(model_content(event) for event in events)


def model_content(event):
    """An assistant frame the model wrote: Claude Code marks its own error notes with an error field and the
    model name <synthetic>."""
    message = event.get("message")
    return (event.get("type") == "assistant" and not event.get("error") and isinstance(message, dict)
            and message.get("model") != "<synthetic>" and bool(message.get("content")))


def require_key_unreachable(root, data):
    """Refuse a model working tree from which the private key is reachable by walking the tree or its parents:
    the tree must lie outside the data root, hold no key file, and no parent may directly hold one."""
    root, data = Path(root).resolve(), Path(data).resolve()
    if root == data or data in root.parents or root in data.parents:
        raise ValueError(f"Model working tree {root} overlaps the data root; key files would be readable")
    hits = [path for path in root.rglob("*") if path.name in KEY_NAMES]
    hits += [parent / name for parent in root.parents for name in KEY_NAMES if (parent / name).exists()]
    if hits:
        raise ValueError(f"Private key file readable from the model working tree: {hits[0]}")


def without_prompt(text, prompt):
    return text.replace("\r\n", "\n").replace(prompt.decode("utf-8").replace("\r\n", "\n").strip(), "")


def json_output(text):
    try:
        return DECODER.decode(text.strip()) if text.lstrip().startswith(("{", "[")) else None
    except (ValueError, RecursionError):
        return None  # It may instead be a text log or JSON Lines.


def json_events(text):
    value = json_output(text)
    if value is not None:
        yield value
    else:
        for line in text.splitlines():
            if (value := json_output(line)) is not None:
                yield value


def cli_events(text):
    # A standalone review object is not a CLI event.
    for frame in json_events(text):
        for event in frame if isinstance(frame, list) else (frame,):
            if isinstance(event, dict) and (isinstance(event.get("type"), str)
                    or {"transcript_path", "message", *TOOL_CONTAINERS} & event.keys()):
                yield event


TOOL_CONTAINERS = {"tool_use", "tool_uses", "tool_call", "tool_calls", "toolUse", "toolUses", "toolCall", "toolCalls",
                   "function_call", "functionCall", "permission_denials"}
TOOL_TYPES = TOOL_CONTAINERS | {"command_execution", "mcp_tool_call", "tool_invocation",
                                "server_tool_use", "web_search_call"}
TOOL_OUTPUTS = {"result", "results", "output", "outputs", "response", "tool_result", "function_response",
                "aggregated_output", "stdout", "stderr"}


def json_tool_lines(value, tool=False):
    if isinstance(value, list):
        for part in value:
            yield from json_tool_lines(part, tool)
    elif isinstance(value, dict):
        role, kind = value.get("role"), value.get("type")
        if (role in ("user", "system", "developer", "tool") or
                isinstance(kind, str) and kind in TOOL_OUTPUTS - {"result"}):
            return
        tool = tool or (isinstance(kind, str) and (kind in TOOL_TYPES or kind.lower() in NETWORK_NAMES))
        for name, part in value.items():
            if name not in TOOL_OUTPUTS:
                yield from json_tool_lines(part, tool or name in TOOL_CONTAINERS)
    elif tool and isinstance(value, str):
        yield from value.splitlines()


INLINE_EXEC = re.compile(r"^[ \t]*exec[ \t]*:", re.IGNORECASE)
DIRECT_TOOL = r"(?:exec|mcp(?:__[a-z0-9_]+)?|(?:[a-z0-9]+_+)*" + WEB_TOOLS + r"(?:_+[a-z0-9]+)*)"
DIRECT_TOOL_LINE = re.compile(r"^[ \t]*" + DIRECT_TOOL + r"[ \t]*:", re.IGNORECASE)
TOOL_LINE = re.compile(
    r"^[ \t]*(?:(?:(?:calling|running|executing|using)[ \t]+tool|tool[ _-]?(?:call|use|invocation)|tool|"
    r"command(?:[ _-]execution)?|cmd|shell|bash|powershell|" + DIRECT_TOOL + r")[ \t]*:|\$[ \t]+)", re.IGNORECASE
)
TRANSCRIPT_LINE = re.compile(
    r"^[ \t]*(?:(?:agy|session)[ \t]+)?transcript(?:[ \t]+path)?"
    r"(?:[ \t]+(?:saved|written)[ \t]+(?:to|at))?[ \t]*:[ \t]*(.+?)[ \t]*$", re.IGNORECASE
)
ANSI_ESCAPE = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")
EXEC_HEADERS = {"exec", "tool call", "tool use", "command"}
PROSE_HEADERS = {"user", "assistant", "codex", "thinking", "tokens used"}
EXEC_RESULT = re.compile(r"^\s*(?:succeeded|exited|failed)\b.*:\s*$", re.IGNORECASE)
FENCE = re.compile(r"^[ \t]{0,3}(\x60{3,}|~{3,})(.*)$")


def text_tool_lines(text, *, codex=False):
    """Scan CLI log frames, including multi-line commands, without reading prose as calls."""
    section, fence = "log", None
    for line in text.splitlines():
        # An unclosed fence in prose or command output cannot hide the next CLI frame.
        marker = line.rstrip().lower()
        if marker in PROSE_HEADERS or marker.startswith("tokens used:"):
            section = "answer" if marker in {"codex", "assistant"} else "prose"
            fence = None
        elif codex and (line.rstrip() == "exec" or (section == "log" and not fence and marker in EXEC_HEADERS)):
            section = "command"
            fence = None
        elif section == "command":
            if EXEC_RESULT.fullmatch(line):
                section = "output"
            elif line.strip():
                yield line
        else:
            match = FENCE.match(line)
            if fence:
                if match and match[1][0] == fence[0] and len(match[1]) >= len(fence) and not match[2].strip():
                    fence = None
            elif match and match[1][0] not in match[2]:
                fence = match[1]
            elif section != "answer":
                value = json_output(line)
                if value is not None:
                    yield from json_tool_lines(value)
                elif DIRECT_TOOL_LINE.match(line) or (section == "log" and TOOL_LINE.match(line)):
                    yield line
                    # A diagnostic label is one line, not a multiline Codex exec frame.
                    if codex and INLINE_EXEC.match(line):
                        section = "command"


MAX_TRANSCRIPT_BYTES = 16 * 1024 * 1024
SENSITIVE_PART = re.compile(
    r"auth|cred|login|token|key|secret|^(?:\.(?:codex|claude|aws|ssh|gemini|env|config)|\.?gcloud)", re.IGNORECASE
)
TRANSCRIPT_SUFFIXES = {".json", ".jsonl", ".ndjson", ".log", ".txt", ".md"}


def reported_transcript(cwd, stdout, stderr):
    """Read only local text paths from CLI stderr or top-level event metadata."""
    metadata_types = ("system", "result", "session", "metadata")
    paths = [event.get("transcript_path") for event in json_events(stdout) if isinstance(event, dict)
             and event.get("type") in metadata_types]
    paths += [event.get("transcript_path") for event in json_events(stderr) if isinstance(event, dict)
              and event.get("type") in (*metadata_types, None)]
    paths += [match[1] for line in stderr.splitlines() if (match := TRANSCRIPT_LINE.fullmatch(line))]
    cwd = cwd.resolve()
    for reported in paths:
        if not isinstance(reported, str):
            continue
        reported = reported.strip(" \t\"'\x60")
        if not reported or reported.startswith(("\\\\", "//")) or "://" in reported:
            continue
        try:
            path = cwd / Path(reported).expanduser()
            if (Path(os.path.abspath(path)).is_relative_to(cwd)
                    or any(SENSITIVE_PART.search(part) or ":" in part for part in path.parts[1:])):
                continue
            resolved = path.resolve(strict=True)
            if (resolved.drive.startswith("\\\\") or resolved.is_relative_to(cwd)
                    or any(SENSITIVE_PART.search(part) for part in resolved.parts[1:])
                    or resolved.suffix.lower() not in TRANSCRIPT_SUFFIXES):
                continue
            info = resolved.stat()
            if not stat.S_ISREG(info.st_mode) or info.st_size > MAX_TRANSCRIPT_BYTES:
                continue
            with resolved.open("rb") as stream:
                raw = stream.read(MAX_TRANSCRIPT_BYTES + 1)
            if len(raw) <= MAX_TRANSCRIPT_BYTES:
                return output_text(raw)
        except (OSError, ValueError, RuntimeError):
            continue
    return None


def audit_network(alias, cwd, prompt, stdout, stderr, _raw):
    stdout, stderr = (ANSI_ESCAPE.sub("", without_prompt(value, prompt)) for value in (stdout, stderr))
    transcript = reported_transcript(cwd, stdout, stderr) if alias == "neon" else None
    if alias == "astra":
        # Codex stdout is the final message. Only stderr carries log frames.
        sources = [("stderr", "Codex exec log", stderr, True)]
    else:
        events_read = list(cli_events(stdout))
        sources = [("stdout", "stream-json" if events_read else "plain output", stdout, False),
                   ("stderr", "CLI diagnostics", stderr, True)]
    if transcript is not None:
        sources.append(("transcript", "CLI-reported transcript",
                        ANSI_ESCAPE.sub("", without_prompt(transcript, prompt)), True))
    audit = dict(network_audit={source: framing for source, framing, _, _ in sources})
    for source, framing, value, text_log in sources:
        if framing == "plain output":
            continue
        structured = json_output(value)
        if structured is not None:
            lines = json_tool_lines(structured)
        elif text_log:
            lines = text_tool_lines(value, codex=alias == "astra")
        else:
            lines = (line for frame in json_events(value) for line in json_tool_lines(frame))
        for line in lines:
            if (match := NETWORK_RE.search(line)) and "network_hit" not in audit:
                audit.update(flag=NETWORK_USE, network_hit=dict(
                    source=source, pattern=NETWORK_NAMES[match[0].lower()], line=line[:300]))
    return audit


CODEX_TOKENS = re.compile(
    r"(?mi)^tokens used(?:[ \t]*\r?\n|[ \t]*:)[ \t]*"
    r"([0-9]{1,3}(?:,[0-9]{3})+|[0-9]{1,3}(?:\.[0-9]{3})+|[0-9]+)[ \t]*\r?$"
)


def codex_tokens(stderr):
    totals = CODEX_TOKENS.findall(stderr)
    return int(totals[-1].replace(",", "").replace(".", "")) if totals else None


def stop_process(process):
    if os.name == "posix":
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    elif os.name == "nt" and process.poll() is None:
        taskkill = Path(os.environ.get("SystemRoot", r"C:\Windows")) / "System32" / "taskkill.exe"
        try:
            subprocess.run([str(taskkill), "/PID", str(process.pid), "/T", "/F"],
                           capture_output=True, timeout=5, check=False)
        except (OSError, subprocess.TimeoutExpired):
            pass
    process.kill()


class StopRequest:
    def __init__(self, path):
        self.path = Path(path) if path is not None else None
        self.observed = Event()
        self.abort = Event()
        self.fable_quota = Event()
        self.astra_quota = Event()
        self.infrastructure = Event()

    def requested(self):
        if self.path is not None and not self.observed.is_set() and self.path.exists():
            self.observed.set()
        return self.observed.is_set()

    def blocked(self):
        return (self.abort.is_set() or self.fable_quota.is_set() or self.astra_quota.is_set()
                or self.infrastructure.is_set() or self.requested())


class DispatchStopped(Exception):
    """A stop was observed before the subprocess was started."""


class Attempt:
    """Start in dispatch order, then collect asynchronously. A retry gets a new copy."""

    def __init__(self, alias, command, version, packet, packet_hash, prompt, number, stop, *, stage,
                 files=ai_items.PACKET_FILES, data=None, scope=None):
        self.temp = ExitStack()
        self.stdout = self.stderr = self.process = None
        self.alias = alias
        self.prompt = prompt
        self.scope = scope
        try:
            root = Path(self.temp.enter_context(fetch_routed.private_workspace(prefix="ai-review-")))
            self.cwd = cwd = root / "packet"
            cwd.mkdir()
            self.answer_path = root / "answer.txt"
            self.record = dict(model_requested=MODELS[alias], cli_version=version, effort=EFFORTS[alias],
                               prompt_sha256=sha256(prompt).hexdigest(), packet_sha256=packet_digest(packet, cwd, files),
                               attempt=number, stage=stage)
            if self.record["packet_sha256"] != packet_hash:
                raise ValueError(f"Packet changed before a model call: {alias}/{packet.name}")
            if data is not None:
                require_key_unreachable(root, data)
            args = model_args(alias, cwd, self.answer_path, prompt)
            self.record["args"] = args
            self.stdin = prompt if alias in ("astra", "fable") else None
            self.stdout, self.stderr = TemporaryFile(), TemporaryFile()
            env = cli_env()
            if alias == "astra":
                self.record["codex_home_agents"] = codex_agents_fingerprint(env, cwd)
            if stop.blocked():
                raise DispatchStopped
            self.record["start_utc"] = utc_now()
            self.process = egress.model_process([*command, *args], background=True, alias=alias, scope=scope, cwd=cwd, env=env,
                                            stdin=subprocess.PIPE if self.stdin is not None else subprocess.DEVNULL,
                                            stdout=self.stdout, stderr=self.stderr, start_new_session=os.name == "posix")
        except BaseException:
            self.close()
            raise

    def close(self):
        if self.process is not None:
            if self.process.poll() is None:
                stop_process(self.process)
                self.process.wait()
            if self.process.stdin is not None:
                self.process.stdin.close()
        for stream in (self.stdout, self.stderr):
            if stream is not None:
                stream.close()
        self.temp.close()

    def finish(self, timeout):
        try:
            timed_out = False
            try:
                self.process.communicate(input=self.stdin, timeout=timeout)
            except subprocess.TimeoutExpired:
                timed_out = True
                stop_process(self.process)
                self.process.communicate()
            end = utc_now()
            self.stdout.seek(0)
            self.stderr.seek(0)
            stdout, stderr = output_text(self.stdout.read()), output_text(self.stderr.read())
            raw, models, usable, infrastructure_stop = cli_answer(
                self.alias, self.answer_path, stdout, stderr, mr_quota=self.scope is not None)
            code = self.process.returncode
            if (self.scope is not None and self.alias == "astra" and code != 0
                    and CODEX_QUOTA_ERROR.search(ANSI_ESCAPE.sub("", without_prompt(stderr, self.prompt)))):
                infrastructure_stop = ASTRA_QUOTA
            if infrastructure_stop is None and startup_failure(self.alias, code, timed_out, self.answer_path,
                                                               stdout, stderr):
                infrastructure_stop = STARTUP_STOP
            parsed = parse_answer(raw) if usable and code == 0 and not timed_out else None
            audit = audit_network(self.alias, self.cwd, self.prompt, stdout, stderr, raw)
            if self.alias == "astra":
                self.record["tokens_used"] = codex_tokens(ANSI_ESCAPE.sub("", without_prompt(stderr, self.prompt)))
            return dict(self.record, end_utc=end, exit_code=code, timed_out=timed_out,
                        model_reported=models[0] if len(models) == 1 else None, models_reported=models,
                        raw_answer=raw, parsed_answer=parsed, stdout=stdout, stderr=stderr,
                        infrastructure_stop=infrastructure_stop, **audit)
        finally:
            self.close()


def item_category(attempts):
    parsed = attempts[-1]["parsed_answer"]
    if parsed is None and len(attempts) < 2:
        return None
    if any(attempt.get("flag") == NETWORK_USE for attempt in attempts):
        return NETWORK_USE
    return parsed["category"] if parsed else NO_ANSWER


def valid_audit(attempt, alias):
    coverage = attempt.get("network_audit")
    expected = {"stderr": "Codex exec log"} if alias == "astra" else {"stderr": "CLI diagnostics"}
    if not isinstance(coverage, dict):
        return False
    if alias != "astra":
        if coverage.get("stdout") not in ("stream-json", "plain output"):
            return False
        expected["stdout"] = coverage["stdout"]
    if alias == "neon" and "transcript" in coverage:
        expected["transcript"] = "CLI-reported transcript"
    if coverage != expected:
        return False
    if "flag" not in attempt and "network_hit" not in attempt:
        return True
    hit = attempt.get("network_hit")
    return (attempt.get("flag") == NETWORK_USE and isinstance(hit, dict) and hit.get("source") in coverage
            and hit.get("pattern") in NETWORK_PATTERNS and isinstance(hit.get("line"), str)
            and 0 < len(hit["line"]) <= 300)


def load_records(out, key, prompt_hash, first, *, aliases=("astra",)):
    records = {alias: {} for alias in MODELS}
    for alias, model in MODELS.items():
        for path in (out / alias).glob("*.json"):
            if alias not in aliases:
                raise ValueError(f"{alias} records do not belong to this run")
            code = path.stem
            record = read_json(path)
            if code not in key or not isinstance(record, dict) or record.get("code") != code:
                raise ValueError(f"Unexpected item record: {alias}/{code}")
            attempts = record.get("attempts")
            if not isinstance(attempts, list) or len(attempts) not in (1, 2):
                raise ValueError(f"Invalid attempt history: {alias}/{code}")
            hashes = set()
            stage = 1 if alias == "astra" and code in first else 2
            for number, attempt in enumerate(attempts, 1):
                if not isinstance(attempt, dict) or "parsed_answer" not in attempt:
                    raise ValueError(f"Invalid attempt record: {alias}/{code}")
                parsed = attempt.get("parsed_answer")
                digest = attempt.get("packet_sha256")
                if (type(attempt.get("attempt")) is not int or attempt["attempt"] != number
                        or attempt.get("model_requested") != model or attempt.get("infrastructure_stop") is not None
                        or type(attempt.get("stage")) is not int or attempt["stage"] != stage
                        or type(attempt.get("exit_code")) is not int or not valid_audit(attempt, alias)
                        or attempt.get("effort") != EFFORTS[alias] or attempt.get("prompt_sha256") != prompt_hash
                        or not isinstance(digest, str) or re.fullmatch(r"[0-9a-f]{64}", digest) is None
                        or (parsed is not None and (number != len(attempts) or attempt.get("exit_code") != 0
                                                    or attempt.get("timed_out") is not False
                                                    or not valid_answer(parsed)))):
                    raise ValueError(f"Inconsistent attempt record: {alias}/{code}")
                hashes.add(digest)
            category = item_category(attempts)
            if (len(hashes) != 1 or record.get("category") != category
                    or record.get("final") is not (category is not None)):
                raise ValueError(f"Inconsistent item result: {alias}/{code}")
            records[alias][code] = record
    return records


def category(records, alias, code):
    record = records[alias].get(code, {})
    return record.get("category") if record.get("final") else None


def pair_judged(records, code):
    return all(category(records, alias, code) is not None for alias in FIRST_PASS)


def audit_excluded(records, code, aliases):
    return any(category(records, alias, code) == NETWORK_USE for alias in aliases)


def network_use_counts(records, infrastructure=()):
    counts_by_stage = {str(stage): dict.fromkeys(MODELS, 0) for stage in (1, 2)}
    for alias, items in records.items():
        for item in items.values():
            for attempt in item["attempts"]:
                if attempt.get("flag") == NETWORK_USE:
                    counts_by_stage[str(attempt["stage"])][alias] += 1
    for attempt in infrastructure:
        if attempt.get("flag") == NETWORK_USE:
            counts_by_stage["2"]["fable"] += 1
    return counts_by_stage


def infrastructure_records(out):
    for path in (out / "infrastructure" / "fable").glob("*.json"):
        attempt = read_json(path)
        if (not isinstance(attempt, dict) or not valid_audit(attempt, "fable")
                or attempt.get("infrastructure_stop") not in INFRASTRUCTURE_STOPS):
            raise ValueError(f"Invalid Fable infrastructure record: {path.name}")
        yield attempt


def two_model_accepts(records, code):
    return all(category(records, alias, code) == "LIKELY_REAL" for alias in FIRST_PASS)


def cascade(orders, records):
    decisions, eligible = {}, []
    # Only the ready prefix of the restricted permutation can be dispatched.
    # Later items must not overtake an item whose eligibility is pending.
    blocked = False
    for code in orders["fable"]:
        astra, neon = (category(records, alias, code) for alias in FIRST_PASS)
        ready = astra is not None and neon is not None
        selected = astra == neon == "LIKELY_REAL" if ready else None
        reason = ("Both first-pass models answered LIKELY_REAL." if selected else
                  "A first-pass call was flagged NETWORK_USE." if ready and NETWORK_USE in (astra, neon) else
                  "At least one first-pass model did not answer LIKELY_REAL." if ready else
                  "Waiting for final records from both first-pass models.")
        decisions[code] = dict(astra=astra, neon=neon, send_to_fable=selected, reason=reason,
                               fable=category(records, "fable", code))
        blocked |= not ready
        if selected and not blocked:
            eligible.append(code)
    if not records["fable"].keys() <= set(eligible):
        raise ValueError("Existing Fable records do not belong to the ready cascade prefix")
    return dict(items=decisions, fable_ready_order=eligible)


def fully_judged(item):
    return item["send_to_fable"] is False or (item["send_to_fable"] is True and item["fable"] is not None)


def judged_prefix(codes, ready):
    # A later resolved rejection must not enter the denominator ahead of
    # an earlier acceptance still waiting for Fable (or a missing gate).
    return list(takewhile(ready, codes))


def run_model(alias, pending, records, data, out, command, version, prompt, packet_hashes,
              workers, timeout, stop, *, stage, owner_go_stage2=None, packets=None, files=ai_items.PACKET_FILES,
              scope=None):
    if stop.blocked():
        return
    packets = data / "ai_items_packets" if packets is None else packets
    with fetch_routed.private_workspace(prefix="ai-review-") as preflight:
        require_key_unreachable(preflight, data)

    def start(code, number):
        if not stop.blocked():
            try:
                return Attempt(alias, command, version, packets / code,
                               packet_hashes[code], prompt, number, stop, stage=stage, files=files, data=data,
                               scope=scope)
            except DispatchStopped:
                pass
            except BaseException:
                stop.abort.set()
                raise

    def finish(code, first, history):
        try:
            attempt = first
            while attempt is not None:
                record = attempt.finish(timeout)
                if owner_go_stage2 is not None:
                    record["owner_go_stage2"] = owner_go_stage2
                if record["infrastructure_stop"]:
                    {FABLE_QUOTA: stop.fable_quota, ASTRA_QUOTA: stop.astra_quota}.get(
                        record["infrastructure_stop"], stop.infrastructure).set()
                    stamp = record["start_utc"].replace(":", "")
                    write_json(out / "infrastructure" / alias / f"{stamp}-{code}.json", dict(record, code=code))
                    return
                history.append(record)
                result = item_category(history)
                item = dict(code=code, final=result is not None, category=result, attempts=history)
                write_json(out / alias / f"{code}.json", item)
                records[code] = item
                if item["final"]:
                    return
                attempt = start(code, 2)
        except BaseException:
            stop.abort.set()
            raise

    with ThreadPoolExecutor(max_workers=workers) as pool:
        active = set()
        for code in pending:
            if len(active) == workers:
                done, active = wait(active, return_when=FIRST_COMPLETED)
                for future in done:
                    future.result()
            history = list(records.get(code, {}).get("attempts", ()))
            first = start(code, len(history) + 1)
            if first is None:
                break
            active.add(pool.submit(finish, code, first, history))
        for future in active:
            future.result()


def owner_date(value):
    if not isinstance(value, str) or re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value) is None:
        raise ValueError("Stage 2 requires --owner-go-stage2 YYYY-MM-DD")
    try:
        date.fromisoformat(value)
    except ValueError as error:
        raise ValueError("Invalid owner go date, expected YYYY-MM-DD") from error
    return value


def checked_packets(data, key):
    packets = data / "ai_items_packets"
    if packets.is_symlink() or getattr(packets, "is_junction", lambda: False)():
        raise ValueError("Blind packets must not be a symlink or junction")
    hashes = {code: packet_digest(packets / code) for code in key}
    ai_items.check_packet_leaks(packets, data / "ai_items_key" / "key.parquet")
    return hashes


def model_manifest(executables, aliases):
    return {alias: dict(requested=MODELS[alias], effort=EFFORTS[alias], cli=os.fspath(executables[alias]),
                        limitations=LIMITATIONS[alias]) for alias in aliases}


def run(data, executables, *, stage=1, owner_go_stage2=None, workers=3, limit=None, timeout=900, stop_file=None):
    if type(stage) is not int or stage not in (1, 2):
        raise ValueError("Stage must be 1 or 2")
    if stage == 2:
        owner_date(owner_go_stage2)
    elif owner_go_stage2 is not None:
        raise ValueError("The owner go authorizes stage 2 only")
    data = Path(data).resolve()
    stop = StopRequest(stop_file)
    key, orders, binding = study(data)
    first, remaining = stage_orders(key, orders)
    out = data / "ai_review_runs"
    manifest_path = out / "manifest.json"
    frozen, baseline_hash = load_baseline(out, key, binding)
    previous = read_manifest(manifest_path)
    if previous:
        check_binding(previous, binding, baseline_hash)
    if stage == 1 and previous.get("stage") == 2:
        raise ValueError("Stage 2 has started. Resume with --stage 2.")
    if previous.get("stage") == 2 and previous.get("owner_go_stage2") != owner_go_stage2:
        raise ValueError("Stage 2 resume requires the original owner go date")
    prompt = PROMPT.read_bytes()
    if sha256(prompt).hexdigest() != binding["prompt_sha256"]:
        raise ValueError("Prompt changed while opening the run")
    packet_hashes = checked_packets(data, key)
    if packet_hashes != frozen["packet_sha256"]:
        raise ValueError("Packet changed since the baseline was scored")
    first_set = set(first)
    records = load_records(out, key, binding["prompt_sha256"], first_set)
    check_attempt_bindings(records, frozen, previous)
    if stage == 2:
        if (previous.get("stage") not in (1, 2) or not first
                or not all(category(records, "astra", code) is not None for code in first)
                or (previous["stage"] == 1 and previous.get("status") not in {"complete", "stopped"})):
            raise ValueError("Stage 2 requires a complete stage 1")
        load_interim(out, key, first, records, binding, frozen, baseline_hash, required=True)
    manifest = dict(inputs=binding, baseline_sha256=baseline_hash, stage=stage, workers_per_model=workers,
                    limit=limit, timeout_seconds=timeout, status="running",
                    stop_file=os.fspath(stop.path) if stop.path is not None else None,
                    models=model_manifest(executables, ("astra",)),
                    refused_models={MODELS[alias]: RESERVE_REASON for alias in RESERVE},
                    network_audit_patterns=list(NETWORK_PATTERNS))
    if stage == 2:
        manifest["owner_go_stage2"] = owner_go_stage2
    else:
        manifest["continuation"] = STAGE1_STOP
    write_json(manifest_path, manifest)
    selected = first if stage == 1 else remaining
    queued = pending(records, "astra", selected[:limit])
    try:
        if queued and not stop.blocked():
            command = executable(executables["astra"])
            version = cli_version("astra", command, min(timeout, 30))
            run_model("astra", queued, records["astra"], data, out, command, version,
                      prompt, packet_hashes, workers, timeout, stop, stage=stage, owner_go_stage2=owner_go_stage2)
    except BaseException:
        write_json(manifest_path, dict(manifest, status="failed"))
        raise
    complete = not pending(records, "astra", selected)
    status = "stopped" if stop.blocked() else "complete" if complete else "incomplete"
    if status == "stopped":
        manifest["stop_reason"] = STARTUP_STOP if stop.infrastructure.is_set() else STOP_FILE if stop.requested() else None
    write_json(manifest_path, dict(manifest, status=status))


def pending(records, alias, codes):
    return [code for code in codes if category(records, alias, code) is None]


def check_binding(manifest, binding, baseline_hash):
    if manifest.get("inputs") != binding or manifest.get("baseline_sha256") != baseline_hash:
        raise ValueError("Manifest does not match the recorded baseline, prompt, key and plan")


def check_attempt_bindings(records, frozen, manifest):
    for alias, items in records.items():
        for code, record in items.items():
            for attempt in record["attempts"]:
                if attempt["packet_sha256"] != frozen["packet_sha256"][code]:
                    raise ValueError(f"Packet changed since a recorded call: {alias}/{code}")
                if attempt["stage"] == 2 and (manifest.get("stage") != 2 or
                        attempt.get("owner_go_stage2") != owner_date(manifest.get("owner_go_stage2"))):
                    raise ValueError("Stage 2 attempt does not match the recorded owner go date")


def rate(count, size):
    low, high = wilson(count, size) if size else (None, None)
    return dict(count=count, denominator=size, share=count / size if size else None,
                wilson95_low=low, wilson95_high=high, reason=None if size else "No items in group.")


def counts(values):
    observed = Counter(values)
    size = observed.total()
    return {answer: dict(count=observed[answer], denominator=size,
                         share=observed[answer] / size if size else None,
                         reason=None if size else "No items in group.") for answer in OUTCOMES}


def agreement(votes, aliases):
    # Cohen's kappa uses only rows with two actual answers. NO_ANSWER is a run outcome.
    left, right = aliases
    usable = [(row[left], row[right]) for row in votes if row[left] in CATEGORIES and row[right] in CATEGORIES]
    size = len(usable)
    result = dict(value=None, observed_agreement=None, chance_agreement=None, denominator=size,
                  excluded_no_answer=len(votes) - size, reason="No controls with all requested answers.")
    if not size:
        return result
    left_counts, right_counts = (Counter(column) for column in zip(*usable))
    observed_num = sum(a == b for a, b in usable)
    chance_num = sum(left_counts[answer] * right_counts[answer] for answer in CATEGORIES)
    chance_den = size**2
    numerator = observed_num * size - chance_num
    denominator = chance_den - chance_num
    return dict(result, value=numerator / denominator if denominator else None,
                observed_agreement=observed_num / size, chance_agreement=chance_num / chance_den,
                reason=None if denominator else "Chance agreement is one.")


CSV_FIELDS = ("stage", "measure", "subject", "item_type", "outcome", "count", "denominator", "share",
              "wilson95_low", "wilson95_high", "value", "excluded_no_answer", "reason",
              "code", "source_id", "models", "design")


def rule_accepts(rule_class, tests, *, calibration):
    if (rule_class not in CLASSES or tests.keys() != set(range(1, len(artefacts.NAMES) + 1))
            or any(not valid_test_result(number, row["result"], calibration) for number, row in tests.items())):
        raise ValueError("A rule decision requires a valid class and all six artefact outcomes")
    return rule_class in TIER_A_CLASSES and all(
        row["result"] != artefacts.FAILED for number, row in tests.items()
        if number != 5 or calibration.k5 is not None)


def _control_evidence_available(root):
    """Return True iff full control evidence products exist; raise ValueError on corrupt existing files."""
    paths = {
        "lc": root / "events" / "lightcurve.parquet",
        "scans": root / "tests" / "scans.parquet",
        "tests": root / "tests" / "tests.parquet",
        "sources": root / "events" / "sources.parquet",
    }
    cols = {}
    for name, path in paths.items():
        if path.is_file():
            try:
                cols[name] = set(pq.read_schema(path).names)
            except (pa.ArrowInvalid, OSError) as exc:
                raise ValueError(f"Corrupt or unreadable control evidence Parquet {path}: {exc}") from exc
    return (
        len(cols) == len(paths)
        and {"test4_mask_result", "test4_mask_reason"} <= cols["lc"]
        and {"scan_index", "neighbour_result", "moving_object_result", "time_cluster_result"} <= cols["scans"]
        and {"pre_f5_result", "pre_f5_reason"} <= cols["tests"]
        and {"mark_basis", "uncertain_mark_candidates"} <= cols["sources"]
    )


def _counterfactual_control_class(root, sid, event, tests, *, calibration, has_evidence):
    """Route non-release control classification through tiers.classify_counterfactual (fail closed)."""
    n_scans = event["n_distinct_scans"]
    ep_ev, pre_inputs = None, None
    if type(n_scans) is int and n_scans >= 2 and has_evidence:
        ev_inputs = artefacts.read_evidence_inputs(
            root, sid, event_sign="dip", provenance_verified=True,
            verified_source_failed=any(tests[i]["result"] == artefacts.FAILED for i in TIER_A_TESTS),
        )
        outside4 = artefacts.g_coverage_outcome(
            calibration.g_coverage, "K4", ev_inputs["phot_g_mean_mag"], g_edges=calibration.g_edges,
        )
        cal_status = (
            artefacts.PASSED
            if (calibration.g_coverage is not None and outside4 is None and tests[4]["result"] != NOT_CALIBRATED)
            else NOT_CALIBRATED
        )
        ep_ev = tier_evidence.evaluate_episode_evidence(ev_inputs | {"calibration_status": cal_status})
        pre_f5 = artefacts.read_pre_f5_outcomes(root, sid, calibration=calibration)
        pre_tests = {
            i: {"result": (artefacts.NOT_TESTABLE if i == 1 and res == NOT_CALIBRATED else res), "reason": rsn}
            for i, (res, rsn) in pre_f5.items()
        }
        pre_inputs = tiers.PreAmendmentInputs("dip", n_scans, event["g_event_depth"], event["recurrence"], pre_tests)
    elif type(n_scans) is int and n_scans >= 2 and tests[1]["result"] == NOT_CALIBRATED:
        pre_tests = tests | {1: {"result": artefacts.NOT_TESTABLE, "reason": tests[1].get("reason", "")}}
        pre_inputs = tiers.PreAmendmentInputs("dip", n_scans, event["g_event_depth"], event["recurrence"], pre_tests)
    return tiers.classify_counterfactual(
        n_scans,
        tests,
        g_event_depth=event["g_event_depth"],
        recurrence=event["recurrence"],
        episode_evidence=ep_ev,
        pre_inputs=pre_inputs,
    ).candidate_class


def precomputed_rules(data, key):
    """Use the original six tests only for items with unchanged event marks."""
    decisions = {}
    calibration, digest = artefacts.read_calibration(data)
    artefacts.require_class_calibration(calibration, digest)
    for kind in ("positive", "negative", "candidate"):
        cohort = {code: row["source_id"] for code, row in key.items() if row["item_type"] == kind}
        if not cohort:
            continue
        root = data if kind == "candidate" else data / "controls" / kind
        artefacts.check_test_calibration(root, digest, calibration)
        sids = ("source_id", set(cohort.values()))
        test_fields = dict(source_id=artefacts.I, test_number=artefacts.I, test_name=artefacts.S, result=artefacts.S)
        tests_path = root / "tests" / "tests.parquet"
        if tests_path.is_file() and "reason" in pq.read_schema(tests_path).names:
            test_fields["reason"] = artefacts.S
        rule_rows = artefacts.index(artefacts.read_rows(root, "tests/tests", test_fields, ids=sids),
                                    "source_id", "test_number")
        if any(not 1 <= i <= len(artefacts.NAMES) or row["test_name"] != artefacts.NAMES[i - 1]
               or not valid_test_result(i, row["result"], calibration)
               for (_, i), row in rule_rows.items()):
            raise ValueError("Invalid preregistered artefact outcome")
        candidate = kind == "candidate"
        if candidate:
            # Cost-bearing blind AI baseline step: match cat1.ai_items via cat1.shortlist_scope.
            classes = artefacts.index(shortlist_scope.read_shortlist_classes(
                root / "tables" / "classes.parquet", data_root=root), "source_id")
            has_evidence = False
        else:
            classes = artefacts.index(artefacts.read_rows(
                root, "events/sources", {
                    "source_id": artefacts.I, "n_distinct_scans": "integer",
                    "g_event_depth": artefacts.F, "recurrence": artefacts.S,
                }, ids=sids), "source_id")
            has_evidence = _control_evidence_available(root)
        for code, sid in cohort.items():
            tests = {i: rule_rows.get((sid, i)) for i in range(1, len(artefacts.NAMES) + 1)}
            if sid not in classes or any(row is None for row in tests.values()):
                raise ValueError(f"Missing rule inputs for {kind} item {code}")
            if candidate:
                rule_class = classes[sid]["candidate_class"]
            else:
                # Both control rosters use the same dip counterfactual as the candidate rules.
                rule_class = _counterfactual_control_class(
                    root, sid, classes[sid], tests, calibration=calibration, has_evidence=has_evidence)
            decisions[code] = rule_accepts(rule_class, tests, calibration=calibration)
    return decisions


def _scan_outcomes_from_rows(sid, scan_rows, *, outside4=None, outside5=None, af_active=False):
    records = []
    for row in scan_rows:
        ev = DECODER.decode(row["details_json"]) if isinstance(row.get("details_json"), str) else {}
        n_transits = ev.get("neighbour") or ()
        n_res, n_reason = ((row["neighbour_result"], row.get("neighbour_reason") or "") if "neighbour_result" in row else
                           artefacts.scan_result((x["result"], x["reason"]) for x in n_transits) if n_transits else
                           (artefacts.NOT_TESTABLE, row.get("neighbour_reason") or "Missing per-scan neighbour outcomes."))
        has_paired = (row["has_paired_astrometry"] if "has_paired_astrometry" in row else
                      all(x.get("epoch_al_offset_arcsec") is not None for x in n_transits) if n_transits and any("epoch_al_offset_arcsec" in x for x in n_transits) else
                      False if any("paired epoch astrometry" in (x.get("reason") or "").lower() for x in n_transits) else None)
        m_res = (row["moving_object_result"] if "moving_object_result" in row else
                 artefacts.moving_object(*zip(*((x["result"], x["reason"]) for x in ev["moving_object"]), strict=True))[0] if ev.get("moving_object") else
                 artefacts.NOT_TESTABLE)
        tc_res = (row["time_cluster_result"] if "time_cluster_result" in row else
                  artefacts.apply_g_coverage((*artefacts.scan_result((x["result"], x["reason"]) for x in ev["time_cluster"]), {}), outside4)[0]
                  if ev.get("time_cluster") else artefacts.NOT_TESTABLE)
        af_res = (None if not af_active else row["af_coherence_result"] if "af_coherence_result" in row else
                  artefacts.apply_g_coverage((*artefacts.scan_result((x["result"], x["reason"]) for x in ev["af_coherence"]), {}), outside5)[0]
                  if ev.get("af_coherence") else artefacts.NOT_TESTABLE)
        records.append(dict(
            source_id=int(sid), scan_index=int(row["scan_index"]), neighbour_result=n_res,
            moving_object_result=m_res, time_cluster_result=tc_res, af_coherence_result=af_res,
            neighbour_reason=n_reason,
            option2_no_paired_astrometry=bool(n_res == artefacts.NOT_TESTABLE and (has_paired is False or "paired epoch astrometry" in n_reason.lower())),
            has_paired_astrometry=None if has_paired is None else bool(has_paired),
        ))
    return records


def evaluate_injected_evidence(sid, curve, scan_rows, *, phot_g_mean_mag, calibration_status,
                               outside4=None, outside5=None, af_active=False,
                               mark_basis="REPLAYED_DETECTOR_MARKS", uncertain_mark_candidates=(),
                               provenance_verified=True, pooled_calibration_failed=False):
    """Forward exact injected replay masks, post-coverage scans, and uncertain marks into tier_evidence."""
    uncertain, transits = list(uncertain_mark_candidates), []
    win_basis = mark_basis in tier_evidence.WINDOW_MARK_BASES
    for r in curve:
        marked, valid = bool(r["marked"]), (None if r.get("valid") is None else bool(r["valid"]))
        if marked and (valid is not True or not events.valid_g(r.get("g_time"), r.get("g_flux"), r.get("g_flux_error"))):
            uncertain.append(dict(transit_id=int(r["transit_id"]), selection_basis=mark_basis,
                                  defect="invalid_photometry", reason="Marked injected transit has invalid G photometry."))
        transits.append(dict(
            source_id=int(sid), transit_id=int(r["transit_id"]), marked=marked, valid=valid,
            g_time=r.get("g_time"), g_flux=r.get("g_flux"), g_flux_error=r.get("g_flux_error"), g_mag=r.get("g_mag"),
            in_window=(None if r.get("in_window") is None else bool(r["in_window"])) if win_basis else bool(r.get("in_window", False)),
            test4_mask_result=r.get("test4_mask_result"),
        ))
    mag_val = artefacts.scalar(phot_g_mean_mag) if phot_g_mean_mag is not None else math.nan
    return tier_evidence.evaluate_episode_evidence(dict(
        source_id=int(sid), transits=transits,
        scan_outcomes=_scan_outcomes_from_rows(sid, scan_rows, outside4=outside4, outside5=outside5, af_active=af_active),
        mark_basis=mark_basis, provenance_verified=bool(provenance_verified),
        phot_g_mean_mag=float(mag_val) if math.isfinite(mag_val) else None, event_sign="dip",
        calibration_status=NOT_CALIBRATED if outside4 is not None else calibration_status,
        pooled_calibration_failed=bool(pooled_calibration_failed), uncertain_mark_candidates=uncertain,
    ))


def injected_rules(data, key, injected, *, run_class=None, g7_record_path=None):
    """Replay the same six tests at the injected marks, using only existing products."""
    from . import moving_objects as mo

    if not injected:
        return {}, {}
    root = data / "controls" / "negative"
    calibration, digest = artefacts.read_calibration(data)
    artefacts.require_class_calibration(calibration, digest)
    artefacts.check_test_calibration(data, digest, calibration)
    hosts, original_marks, _, host_curves, _, positions = artefacts.event_inputs(root)
    artefacts.apply_scan_law(root, [r for curve in host_curves.values() for r in curve], original_marks)
    reference, _, _, reference_curves, _, coords = artefacts.event_inputs(data, candidate=True)
    if hosts.keys() & reference.keys():
        raise ValueError("Injection hosts must be distinct from reference candidates")
    gaps = artefacts.PhotoGaps(*artefacts.load_gaps(data, artefacts.read_log(data), candidate=True))
    reference_af = artefacts.reference_af_metadata(data, reference)

    def reference_mask(sid, row):
        return artefacts.transit_mask(row, gaps, coords.get(sid, {}).get("phot_g_mean_mag"),
                                      af=reference_af.get(sid, {}).get(row["transit_id"]))

    round_references = []
    marks = artefacts.candidate_test4_marks(data, reference, reference_curves)
    context, _ = artefacts.cluster_population(reference_curves, marks, coords, reference_mask,
                                              round_references=round_references)
    private_key = artefacts.index(artefacts.read_rows(data / "ai_items_key", "key", {
        "item_id": artefacts.S, "transit_ids": artefacts.LI, "injection_record": artefacts.S}), "item_id")
    selected = {key[code]["source_id"]: hosts[key[code]["source_id"]] for code in injected}
    af_rule = artefacts.configured_af_rule(calibration)
    af_active = calibration.k5 is not None
    spurious, phot_flags = artefacts.angle_evidence(root, hosts, candidate=False)
    xpc = artefacts.xp_sharing(root, hosts, candidate=False)
    field = artefacts.load_product(root, "field", artefacts.FIELD, selected, "target_source_id")
    af = artefacts.load_product(root, "af", {**artefacts.KEY, **artefacts.AF_FIELDS}, selected, "source_id")
    for row in artefacts.read_log(root) or ():
        if row["product"] == "field" and row["status"] == "EMPTY" and row["source_id"] in selected:
            field.setdefault(row["source_id"], [])
    moving = mo.load_moving_results(root, run_class=run_class, g7_record_path=g7_record_path)
    astrometry = artefacts.index(artefacts.read_rows(root, "esa/source", {"source_id": artefacts.I,
        **dict.fromkeys(artefacts.FIELD_AST, artefacts.F)}, optional=True) or [], "source_id")
    vectors = dict(zip(selected, artefacts.sky_vectors(selected, positions), strict=True))
    active_names = [name for name in artefacts.NAMES
                    if name != "af_coherence" or af_active]
    kinds = ("colour", "scan_angle")
    untestable = {kind: dict.fromkeys(active_names, 0) for kind in kinds}
    # Keep the existing zero-valued K4/K5/K6 counters for older baseline readers.
    uncovered = {kind: {name: 0 for number, name in enumerate(artefacts.NAMES, 1)
                        if (number in NOT_CALIBRATED_TESTS - {1}
                            or allows_not_calibrated(number, calibration))} for kind in kinds}
    decisions = {}
    for code in injected:
        sid, kind = key[code]["source_id"], key[code]["item_type"]
        tids = private_key[code]["transit_ids"]
        blind = ai_items.check_transits_csv((data / "ai_items_packets" / code / "transits.csv").read_bytes())
        original = artefacts.index(host_curves[sid], "transit_id")
        if (tids is None or len(tids) != len(blind) or len(tids) != len(original) or set(tids) != original.keys()
                or any(row["transit_index"] != i for i, row in enumerate(blind))):
            raise ValueError(f"Injected packet transit map does not match the host: {code}")
        marked_blind = sorted((r for r in blind if r["marked"]), key=lambda r: (r["time_tcb"] is None, r["time_tcb"], tids[r["transit_index"]]))
        scans = dict(zip((r["transit_index"] for r in marked_blind),
                         tier_evidence.scan_indices(r["time_tcb"] for r in marked_blind), strict=True))
        times = [r["time_tcb"] for r in marked_blind]
        n_scans = len(set(scans.values()))
        if n_scans < 2:
            raise ValueError(f"Injected item lacks two marked scans: {code}")
        metadata = artefacts.index(af.get(sid, []), "transit_id")

        def mask(source_id, row):
            return artefacts.transit_mask(row, gaps, positions.get(source_id, {}).get("phot_g_mean_mag"),
                                          af=metadata.get(row["transit_id"]))

        curve, marked, masked = [], [], set()
        for tid, row in zip(tids, blind, strict=True):
            orig, time = original[tid], row["time_tcb"]
            if ai_items.finite(orig["g_time"]) != time or orig["valid"] is not row["valid_g"]:
                raise ValueError(f"Injected transit differs from the mapped host transit: {code}")
            # An injected mark overrides the host's old window. Keep the existing guard,
            # measured/validated angles and per-CCD evidence, not the host's old depth.
            transit = dict(orig, **{name: row[name] for name in (
                *ai_items.FLUXES, "transit_acq_flags", "transit_proc_flags")})
            mask_res, mask_reason = mask(sid, transit)
            if row["valid_g"] and mask_res == artefacts.FAILED:
                masked.add(tid)
            transit.update(marked=bool(row["marked"]), valid=bool(row["valid_g"]), in_window=False,
                           test4_mask_result=mask_res, test4_mask_reason=mask_reason,
                           baseline=bool(row["valid_g"] and not row["marked"] and
                                         all(time < t - BASELINE_GUARD_D or time > t + BASELINE_GUARD_D for t in times) and
                                         tid not in masked),
                           scan_index=scans.get(row["transit_index"]))
            transit.update({f"{band}_time": time for band in ai_items.BANDS})
            curve.append(transit)
            if row["marked"]:
                marked.append(transit)
        for row, (ra, dec, _) in zip(marked, events.positions(astrometry.get(sid), marked), strict=True):
            row.update(ra=ra, dec=dec)
        depth = artefacts.scalar(events.depth_values(curve, marked, [], masked=masked)["g_event_depth"])
        af_rows = {row["transit_id"]: artefacts.af_arrays(row, original[row["transit_id"]]["phot_ccd_proc_flags"])
                   for row in af.get(sid, []) if row["transit_id"] in original}
        marked_af = [row["transit_id"] for row in marked if row["transit_id"] in af_rows]
        if marked_af:
            # AF is G-band evidence. Replay the packet's multiplicative dip on the CCD fluxes,
            # not on the uncertainties, flags or baseline, so Test 5 sees the same injection.
            record = DECODER.decode(private_key[code]["injection_record"] or "null")
            injected_depth = record.get("depth") if isinstance(record, dict) else None
            if type(injected_depth) not in (int, float) or not 0 < injected_depth < 1:
                raise ValueError(f"Missing or invalid depth for replaying the AF injection: {code}")
            for tid in marked_af:
                flux, *rest = af_rows[tid]
                af_rows[tid] = (flux * (1 - injected_depth), *rest)
        geometry_shared = set()
        scan_tests, scan_rows = artefacts.scan_tests(
            sid, marked, field.get(sid), positions.get(sid, {}), depth, af_rows,
            artefacts.clean_baseline_flux(curve, af_rows, metadata, af_rule), moving, context,
            mask, metadata, af_rule, target_xyz=vectors[sid], round_references=round_references,
            curve=curve, geometry_shared=geometry_shared,
            additional_af_error=events.additional_flux_error("af", events.baseline_magnitude(curve, "g")),
            calibration=calibration,
        )
        tests = artefacts.source_photometry(
            curve, depth, esa_row=spurious.get(sid), target=positions.get(sid),
            phot_proc_flag=phot_flags.get(sid), geometry_shared=geometry_shared,
            xpc=xpc.get(sid, ()), calibration=calibration, masked=masked,
        )
        tests.update(scan_tests)
        numbered = {i: {"result": tests[name][0], "reason": tests[name][1]} for i, name in enumerate(artefacts.NAMES, 1)}
        for name, result in tests.items():
            if name in untestable[kind]:
                untestable[kind][name] += result[0] == artefacts.NOT_TESTABLE
            if name in uncovered[kind]:
                uncovered[kind][name] += result[0] == NOT_CALIBRATED
        n_ep = len(tier_evidence.structural_episode_bounds(curve))
        recurrence = "REPEATED" if n_ep >= 2 else "ONE_EPISODE" if n_ep else None
        target_g = artefacts.scalar(positions.get(sid, {}).get("phot_g_mean_mag"))
        outside4 = artefacts.g_coverage_outcome(calibration.g_coverage, "K4", target_g, g_edges=calibration.g_edges)
        outside5 = (artefacts.g_coverage_outcome(calibration.g_coverage, "K5", target_g, g_edges=calibration.g_edges)
                    if af_active else None)
        cal_status = artefacts.PASSED if (calibration.g_coverage is not None and outside4 is None) else NOT_CALIBRATED
        ep_ev = evaluate_injected_evidence(
            sid, curve, scan_rows, phot_g_mean_mag=target_g, calibration_status=cal_status,
            outside4=outside4, outside5=outside5, af_active=af_active,
        )
        k1_state = ("enabled" if calibration.dpac_reproduced is True else
                    "dropped" if calibration.dpac_reproduced is False else "pending")
        pre_inputs = None
        if numbered[1]["result"] == NOT_CALIBRATED:
            t1_unres = tests["scan_angle"][2].get("test_1b", {}).get("unrestricted_result")
            t1_pre = t1_unres if t1_unres in artefacts.RESULTS else artefacts.NOT_TESTABLE
            pre_tests = numbered | {1: {"result": t1_pre, "reason": numbered[1]["reason"]}}
            pre_inputs = tiers.PreAmendmentInputs("dip", n_scans, depth, recurrence, pre_tests)
        decision = tiers.classify_counterfactual(
            n_scans,
            numbered,
            g_event_depth=depth,
            recurrence=recurrence,
            episode_evidence=ep_ev,
            pre_inputs=pre_inputs,
            k1_state=k1_state,
        )
        decisions[code] = rule_accepts(decision.candidate_class, numbered, calibration=calibration)
    return decisions, {artefacts.NOT_TESTABLE: untestable, NOT_CALIBRATED: uncovered}


def c1_decisions(data, controls):
    """Read the frozen classifier's emitted labels, never rethreshold its probabilities."""
    rows = artefacts.index(artefacts.read_rows(
        data, "classifier/scores-blind", {"item_id": artefacts.S, "label": artefacts.S}), "item_id")
    if rows.keys() != set(controls) or any(row["label"] not in ("LIKELY_REAL", "NOT_LIKELY_REAL") for row in rows.values()):
        raise ValueError("Frozen c1 scores must contain one preregistered decision per control")
    return {code: row["label"] == "LIKELY_REAL" for code, row in rows.items()}


def control_groups(key, codes):
    groups = {kind: [code for code in codes if key[code]["item_type"] == kind] for kind in CONTROLS}
    injected = groups["colour"] + groups["scan_angle"]
    return dict(groups, injected=injected, non_real=groups["negative"] + injected)


def acceptance_rates(groups, accepts):
    return {kind: rate(sum(accepts(code) for code in codes), len(codes)) for kind, codes in groups.items()}


def baseline(data, *, run_class=None, g7_record_path=None):
    """Freeze the rule and c1 measurements without opening any model record."""
    data = Path(data).resolve()
    out = data / "ai_review_runs"
    key, orders, binding = study(data)
    path = out / "baseline.json"
    if path.exists():
        frozen, _ = load_baseline(out, key, binding)
        return frozen["comparison"]
    if ((out / "manifest.json").exists() or (out / "interim.json").exists()
            or any(any((out / alias).glob("*.json")) for alias in MODELS) or (out / "reserve").exists()):
        raise ValueError("Baseline must be written before any model run")
    calibration, digest = artefacts.read_calibration(data)
    artefacts.require_class_calibration(calibration, digest)
    hashes = checked_packets(data, key)
    controls = [code for code in orders["astra"] if key[code]["item_type"] != "candidate"]
    injected, diagnostics = injected_rules(
        data, key, [code for code in controls if key[code]["item_type"] in ("colour", "scan_angle")],
        run_class=run_class, g7_record_path=g7_record_path,
    )
    rules = precomputed_rules(data, key) | injected
    c1 = c1_decisions(data, controls)
    groups = control_groups(key, controls)
    comparison = dict(rules=acceptance_rates(groups, rules.__getitem__), c1=acceptance_rates(groups, c1.__getitem__))
    write_json(path, dict(inputs=binding, calibration_sha256=digest, written_utc=utc_now(),
                          packet_sha256=hashes, rules=rules, c1=c1,
                          comparison=comparison,
                          injection_not_testable_counts=diagnostics.get(artefacts.NOT_TESTABLE, {}),
                          injection_not_calibrated_counts=diagnostics.get(NOT_CALIBRATED, {})))
    return comparison


def load_baseline(out, key, binding):
    path = out / "baseline.json"
    if not path.is_file():
        raise ValueError("Run baseline before any language model calls or evaluation")
    calibration, digest = artefacts.read_calibration(out.parent)
    artefacts.require_class_calibration(calibration, digest)
    raw = path.read_bytes()
    frozen = DECODER.decode(raw.decode("utf-8"))
    if not isinstance(frozen, dict) or frozen.get("calibration_sha256") != digest:
        raise ValueError("Baseline calibration differs from the verified receipt")
    controls = [code for code in key if key[code]["item_type"] != "candidate"]
    try:
        if (frozen["inputs"] != binding or frozen["rules"].keys() != key.keys()
                or frozen["c1"].keys() != set(controls) or frozen["packet_sha256"].keys() != key.keys()
                or any(type(value) is not bool for name in ("rules", "c1") for value in frozen[name].values())
                or any(not re.fullmatch(r"[0-9a-f]{64}", digest) for digest in frozen["packet_sha256"].values())
                or frozen["comparison"] != {name: acceptance_rates(control_groups(key, controls), frozen[name].__getitem__)
                                            for name in ("rules", "c1")}):
            raise ValueError
    except (AttributeError, KeyError, TypeError, ValueError) as error:
        raise ValueError("Invalid baseline or baseline does not match the private key and plan") from error
    return frozen, sha256(raw).hexdigest()


def scored_prefix(records, alias, order):
    return judged_prefix(order, lambda code: category(records, alias, code) is not None)


def clean_codes(records, judged, aliases):
    return [code for code in judged if not audit_excluded(records, code, aliases)]


def astra_comparison(key, judged, records, frozen):
    clean = clean_codes(records, judged, ("astra",))
    scripts, ai = control_groups(key, judged), control_groups(key, clean)

    def astra(code):
        return category(records, "astra", code) == "LIKELY_REAL"

    return dict(rules=acceptance_rates(scripts, frozen["rules"].__getitem__),
                c1=acceptance_rates(scripts, frozen["c1"].__getitem__),
                astra=acceptance_rates(ai, astra),
                rules_and_astra=acceptance_rates(ai, lambda code: frozen["rules"][code] and astra(code)))


def stage1_summary(key, first, records, binding, frozen, baseline_hash):
    judged = scored_prefix(records, "astra", first)
    groups = control_groups(key, first[len(judged):])
    return dict(inputs=binding, baseline_sha256=baseline_hash, stage=1, planned_controls=STAGE1_CONTROL_COUNT,
                selected_controls=len(first), judged_controls=len(judged),
                not_judged_counts={kind: len(codes) for kind, codes in groups.items()},
                network_excluded_controls=len(judged) - len(clean_codes(records, judged, ("astra",))),
                network_use_counts=network_use_counts(records)["1"], reason=STAGE1_STOP,
                comparison=astra_comparison(key, judged, records, frozen))


def load_interim(out, key, first, records, binding, frozen, baseline_hash, *, required=False):
    path = out / "interim.json"
    if not path.is_file():
        if required:
            raise ValueError("Stage 2 requires the recorded interim. Run interim first.")
        return None
    report = read_json(path)
    if report != stage1_summary(key, first, records, binding, frozen, baseline_hash):
        raise ValueError("Interim report does not match the frozen baseline and current stage-1 results")
    return report


def reporting_state(data):
    key, orders, binding = study(data)
    first, remaining = stage_orders(key, orders)
    out = data / "ai_review_runs"
    frozen, baseline_hash = load_baseline(out, key, binding)
    manifest = read_manifest(out / "manifest.json")
    check_binding(manifest, binding, baseline_hash)
    if manifest.get("status") not in {"complete", "stopped"}:
        raise ValueError("Run incomplete: evaluate only after completion or a clean quota stop")
    if manifest["status"] == "stopped" and manifest.get("stop_reason") != STOP_FILE:
        raise ValueError("Run stopped without a recorded clean reason (stop file); resume a startup stop first")
    first_set = set(first)
    records = load_records(out, key, binding["prompt_sha256"], first_set)
    check_attempt_bindings(records, frozen, manifest)
    if manifest["stage"] == 2:
        owner_date(manifest.get("owner_go_stage2"))
    if (manifest["stage"] == 2 or manifest["status"] == "complete") and pending(records, "astra", first):
        raise ValueError("Incomplete stage 1: missing final Astra records")
    if manifest["status"] == "complete" and manifest["stage"] == 2 and pending(records, "astra", remaining):
        raise ValueError("Run marked complete but missing final Astra records")
    return out, key, first, remaining, manifest, records, frozen, baseline_hash


def interim(data):
    """Write the aggregate-only stage-1 report, including after a partial quota stop."""
    out, key, first, _, manifest, records, frozen, baseline_hash = reporting_state(Path(data).resolve())
    if manifest["stage"] != 1:
        raise ValueError("Interim must precede stage 2")
    report = stage1_summary(key, first, records, manifest["inputs"], frozen, baseline_hash)
    write_json(out / "interim.json", report)
    return report


def evaluate(data):
    """Report the stage-1 look and, once authorized, the final Astra-only design."""
    out, key, first, remaining, manifest, records, frozen, baseline_hash = reporting_state(Path(data).resolve())
    stage = manifest["stage"]
    early = load_interim(out, key, first, records, manifest["inputs"], frozen, baseline_hash, required=stage == 2)
    if early is None:
        early = stage1_summary(key, first, records, manifest["inputs"], frozen, baseline_hash)
    judged = scored_prefix(records, "astra", first + remaining if stage == 2 else first)
    clean = clean_codes(records, judged, ("astra",))
    excluded = set(judged) - set(clean)
    comparison = astra_comparison(key, judged, records, frozen)
    totals = Counter(row["item_type"] for row in key.values())
    counts_judged = Counter(key[code]["item_type"] for code in judged)
    counts_excluded = Counter(key[code]["item_type"] for code in excluded)
    not_judged = {kind: totals[kind] - counts_judged[kind] for kind in TRUTH}
    flagged = network_use_counts(records, infrastructure_records(out))
    table = []
    subjects = [(0, frozen["comparison"]), (1, early["comparison"])]
    if stage == 2:
        subjects.append((2, comparison))
    for phase, results in subjects:
        for subject, groups in results.items():
            table.extend(dict(stats, stage=phase, measure="recognition_rate" if kind == "positive" else
                              "false_acceptance_rate", subject=subject, item_type=kind,
                              outcome="LIKELY_REAL" if subject == "astra" else "accepted")
                         for kind, stats in groups.items())
    answer_shares = {}
    for kind in TRUTH:
        share = counts(category(records, "astra", code) for code in clean if key[code]["item_type"] == kind)
        answer_shares[kind] = share
        table.extend(dict(stats, stage=stage, measure="answer_share", subject="astra", item_type=kind, outcome=answer)
                     for answer, stats in share.items())
        table.append(dict(stage=stage, measure="not_judged_count", item_type=kind, outcome="NOT_JUDGED",
                          count=not_judged[kind], denominator=totals[kind]))
        table.append(dict(stage=stage, measure="network_excluded_count", item_type=kind, outcome=NETWORK_USE,
                          count=counts_excluded[kind], denominator=totals[kind]))
    labels = []
    if stage == 2:
        ready = set(judged)
        for code in sorted(key):
            row = key[code]
            if row["item_type"] != "candidate":
                continue
            if code not in ready:
                label = "NOT_JUDGED"
            elif code in excluded:
                label = NETWORK_USE
            elif frozen["rules"][code] and category(records, "astra", code) == "LIKELY_REAL":
                label = "AI_REVIEW_PASSED"
            else:
                continue
            labels.append(dict(code=code, source_id=str(row["source_id"]), label=label,
                               models=[MODELS["astra"]], design=DESIGN))
            table.append(dict(stage=stage, measure="candidate_label", subject="rules_and_astra", item_type="candidate",
                              outcome=label, code=code, source_id=str(row["source_id"]), models=MODELS["astra"],
                              design=DESIGN))
    flagged = {phase: counts_ for phase, counts_ in flagged.items() if int(phase) <= stage}
    table.extend(dict(stage=phase, measure="network_use_count", subject=alias, models=MODELS[alias],
                      outcome=NETWORK_USE, count=count)
                 for phase, by_model in flagged.items() for alias, count in by_model.items())
    result = dict(design=DESIGN, stage=stage, model_names={"astra": MODELS["astra"]},
                  primary_rule="rules_and_astra", stage1=early, baseline=frozen["comparison"],
                  comparison=comparison, rates={name: comparison[name] for name in ("astra", "rules_and_astra")},
                  run_status=manifest["status"], item_counts={kind: totals[kind] for kind in TRUTH},
                  not_judged_counts=not_judged, network_use_counts=flagged,
                  network_excluded_counts={kind: counts_excluded[kind] for kind in TRUTH},
                  control_answer_shares={"astra": {kind: answer_shares[kind] for kind in CONTROLS}},
                  candidates=dict(answer_shares={"astra": answer_shares["candidate"]}, labels=labels,
                                  passed_count=sum(row["label"] == "AI_REVIEW_PASSED" for row in labels)),
                  refused_models=manifest["refused_models"],
                  interpretation=("This measures one model, Astra, alone and combined with the rules. "
                                  "The control false acceptance rate is a lower bound for candidates because "
                                  "controls are usually clearer and injections cover only the chosen artefact types. "
                                  "Wilson 95 percent intervals cover binomial sampling only. Stopped runs use the "
                                  "completed prefix. NETWORK_USE excludes items only from measures using the flagged "
                                  "model. A human-measured rate is not supplied by this run."))
    if stage == 1:
        result["stage2_not_run_reason"] = STAGE1_STOP
    else:
        result["owner_go_stage2"] = manifest["owner_go_stage2"]

    def write_csv(stream):
        writer = csv.DictWriter(stream, CSV_FIELDS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(table)

    atomic_write(out / "metrics.csv", write_csv, newline="")
    write_json(out / "metrics.json", result)
    return result


def reserve_authorization(models):
    """Require a separately dated design amendment as well as an explicit CLI request."""
    raw = DESIGN_PATH.read_bytes()
    changes = raw.decode("utf-8").replace("\r\n", "\n").split("## Changes", 1)[-1]
    entries = re.split(r"(?m)^- ([0-9]{4}-[0-9]{2}-[0-9]{2}),", changes)
    if not any("one model first, the others later if needed" in entry for entry in entries[2:-1:2]):
        raise ValueError(RESERVE_REASON)
    authorized = set(re.findall(r"(?m)^[ \t]+Reserve model authorization: `([^\n`]+)`[ \t]*$", entries[-1]))
    if not set(models) <= authorized:
        raise ValueError(RESERVE_REASON)
    return dict(date=owner_date(entries[-2]), design_sha256=sha256(raw).hexdigest(),
                models=sorted(authorized))


def reserve_metrics(key, order, records, decision, infrastructure):
    """Use only the relevant model's flags for a standalone rate."""
    def rates(codes, accepts):
        return acceptance_rates(control_groups(key, codes), accepts)

    def accepts(alias, code):
        return category(records, alias, code) == "LIKELY_REAL"

    judged = {alias: scored_prefix(records, alias, order) for alias in FIRST_PASS}
    single = {alias: clean_codes(records, judged[alias], (alias,)) for alias in FIRST_PASS}
    paired = clean_codes(records, judged_prefix(order, lambda code: pair_judged(records, code)), FIRST_PASS)
    complete = judged_prefix(order, lambda code: fully_judged(decision["items"][code]))
    joint = clean_codes(records, complete, MODELS)
    seen = clean_codes(records, [code for code in complete if category(records, "fable", code) is not None], ("fable",))
    return dict(
        rates={alias: rates(single[alias], lambda code: accepts(alias, code)) for alias in FIRST_PASS}
        | dict(two_model_ai=rates(paired, lambda code: two_model_accepts(records, code)),
               unanimous=rates(joint, lambda code: all(accepts(alias, code) for alias in MODELS))),
        control_answer_shares={
            alias: {kind: counts(category(records, alias, code) for code in codes)
                    for kind, codes in control_groups(key, clean).items()}
            for alias, clean in (("astra", single["astra"]), ("neon", single["neon"]), ("fable", seen))
        },
        astra_neon_agreement=agreement(
            [{alias: category(records, alias, code) for alias in FIRST_PASS} for code in paired], FIRST_PASS),
        network_use_counts=network_use_counts(records, infrastructure),
        fable_scope=CASCADE_REASON,
    )


def run_reserve(data, executables, models, *, workers=3, limit=None, timeout=900, stop_file=None):
    """Keep the former cascade available as a separately authorized controls-only study."""
    selected = tuple(alias for alias in RESERVE if MODELS[alias] in models)
    if not selected or len(selected) != len(models):
        raise ValueError("Explicitly select each reserve model by its exact name, at most once")
    authorization = reserve_authorization(models)
    data = Path(data).resolve()
    main_out, key, first, remaining, main, primary, frozen, baseline_hash = reporting_state(data)
    binding = main["inputs"]
    path = main_out / "interim.json"
    if not path.is_file():
        raise ValueError("Reserve calls require the recorded Astra interim")
    load_interim(main_out, key, first, primary, binding, frozen, baseline_hash, required=True)
    order = [code for code in first + remaining if key[code]["item_type"] != "candidate"]
    out = main_out / "reserve"
    manifest_path = out / "manifest.json"
    previous = read_manifest(manifest_path)
    if previous:
        check_binding(previous, binding, baseline_hash)
    hashes = checked_packets(data, key)
    if hashes != frozen["packet_sha256"]:
        raise ValueError("Packet changed since the baseline was scored")
    records = load_records(out, {code: key[code] for code in order}, binding["prompt_sha256"], set(), aliases=RESERVE)
    control_codes = set(order)
    records["astra"] = {code: record for code, record in primary["astra"].items() if code in control_codes}
    for alias in RESERVE:
        if any(record["attempts"][0]["packet_sha256"] != hashes[code] for code, record in records[alias].items()):
            raise ValueError("A reserve packet changed since a recorded call")
    prompt = PROMPT.read_bytes()
    if sha256(prompt).hexdigest() != binding["prompt_sha256"]:
        raise ValueError("Prompt changed while opening the run")
    stop = StopRequest(stop_file)
    manifest = dict(inputs=binding, baseline_sha256=baseline_hash, stage=2, status="running",
                    reserve_authorization=authorization, models=model_manifest(executables, selected),
                    refused_models={MODELS[alias]: "Not explicitly selected" for alias in RESERVE
                                    if alias not in selected},
                    network_audit_patterns=list(NETWORK_PATTERNS))
    previous_neon = previous.get("models", {}).get("neon", {})
    if "neon" in selected and "mcp_servers" in previous_neon:
        manifest["models"]["neon"]["mcp_servers"] = previous_neon["mcp_servers"]
    write_json(manifest_path, manifest)
    cli_info = {}

    def preflight(alias):
        if alias == "neon":
            manifest["models"]["neon"].pop("mcp_servers", None)
        command = executable(executables[alias])
        if alias == "neon":
            servers = neon_mcp_servers(command, min(timeout, 30))
            manifest["models"]["neon"]["mcp_servers"] = servers
            enabled = [row["name"] for row in servers if row["status"] == "enabled"]
            if enabled:
                raise ValueError("Neon refused: enabled MCP servers (" + ", ".join(enabled) + ")")
        cli_info[alias] = command, cli_version(alias, command, min(timeout, 30))

    def dispatch(alias, codes):
        queued = pending(records, alias, codes)
        if queued and not stop.blocked():
            command, version = cli_info[alias]
            run_model(alias, queued, records[alias], data, out, command, version,
                      prompt, hashes, workers, timeout, stop, stage=2)

    neon_codes = order[:limit] if "neon" in selected else []
    try:
        cascade({"fable": order}, records)
        if not stop.blocked():
            if pending(records, "neon", neon_codes):
                preflight("neon")
            possible = any(category(records, "astra", code) == "LIKELY_REAL"
                           and category(records, "neon", code) in (None, "LIKELY_REAL") for code in neon_codes)
            # A limit on new Neon dispatch must not hide an already-eligible item beyond that prefix.
            already_eligible = any(two_model_accepts(records, code) and category(records, "fable", code) is None
                                   for code in order)
            if "fable" in selected and limit != 0 and (possible or already_eligible):
                preflight("fable")
            write_json(manifest_path, manifest)
        dispatch("neon", neon_codes)
        decision = cascade({"fable": order}, records)
        if "fable" in selected:
            dispatch("fable", decision["fable_ready_order"][:limit])
        decision = cascade({"fable": order}, records)
        write_json(out / "cascade.json", decision)
        write_json(out / "metrics.json", reserve_metrics(key, order, records, decision, infrastructure_records(out)))
    except BaseException:
        write_json(manifest_path, dict(manifest, status="failed"))
        raise
    complete = (("neon" not in selected or not pending(records, "neon", order)) and
                ("fable" not in selected or all(fully_judged(item) for item in decision["items"].values())))
    if stop.fable_quota.is_set():
        manifest["infrastructure_stop"] = dict(model="fable", reason=FABLE_QUOTA, records="infrastructure/fable")
    status = "stopped" if stop.blocked() else "complete" if complete else "incomplete"
    write_json(manifest_path, dict(manifest, status=status))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="action", required=True)
    baseline_parser = commands.add_parser("baseline", help="freeze the offline rule and c1 results before any model calls")
    baseline_parser.add_argument("--run-class", choices=("PROBE", "RELEASE"), default=None,
                                 help="Run class override (PROBE or RELEASE; defaults to RUN_CLASS)")
    baseline_parser.add_argument("--g7-record", type=Path, default=None,
                                 help="Optional bound G7 in-gap acceptance JSON record for RELEASE runs")
    run_parser = commands.add_parser("run", help="run or resume blind Astra calls")
    commands.add_parser("interim", help="write the aggregate stage-1 interim report")
    commands.add_parser("evaluate", help="evaluate a completed or quota-stopped run")
    reserve_parser = commands.add_parser("reserve", help="run explicitly authorized reserve models on controls")
    reserve_parser.add_argument("--model", choices=[MODELS[alias] for alias in RESERVE], action="append", required=True)
    for command in commands.choices.values():
        command.add_argument("--data", type=Path, required=True)
    run_parser.add_argument("--stage", type=int, choices=(1, 2), default=1,
                            help="1: first 100 controls (default); 2: remaining controls and candidates")
    run_parser.add_argument("--owner-go-stage2", metavar="YYYY-MM-DD", help="dated owner approval after the interim")
    for command in (run_parser, reserve_parser):
        for alias, name in EXECUTABLES.items():
            command.add_argument(f"--{name}", default=name, help=f"{alias} CLI executable path")
        command.add_argument("--workers", type=int, default=3, help="concurrent item calls per model")
        command.add_argument("--limit", type=int, help="process only this fixed prefix")
        command.add_argument("--timeout", type=float, default=900, help="seconds per attempt")
        command.add_argument("--stop-file", type=Path, metavar="PATH",
                             help="stop launching calls when PATH exists, then let active calls finish")
    args = parser.parse_args(argv)
    try:
        if args.action in ("run", "reserve"):
            if (args.workers < 1 or (args.limit is not None and args.limit < 0)
                    or not math.isfinite(args.timeout) or args.timeout <= 0):
                parser.error("Require workers >= 1, limit >= 0, and a finite positive timeout")
            executables = {alias: getattr(args, name) for alias, name in EXECUTABLES.items()}
            options = dict(workers=args.workers, limit=args.limit, timeout=args.timeout, stop_file=args.stop_file)
            if args.action == "run":
                run(args.data, executables, stage=args.stage, owner_go_stage2=args.owner_go_stage2, **options)
            else:
                run_reserve(args.data, executables, args.model, **options)
        elif args.action == "baseline":
            report = baseline(args.data, run_class=args.run_class, g7_record_path=args.g7_record)
            print(json.dumps(report, indent=2, allow_nan=False))
        elif args.action == "interim":
            report = interim(args.data)
            print(json.dumps(report, indent=2, allow_nan=False))
        else:
            evaluate(args.data)
    except (ValueError, OSError, subprocess.SubprocessError) as error:
        parser.exit(1, f"{parser.prog}: {error}\n")
    return 0
