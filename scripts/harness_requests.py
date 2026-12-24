#!/usr/bin/env python3
"""What Claude Code and Codex really send to their model when ``mmr triggers run`` starts them: the tools, and anything of this person.

    PYTHONPATH=. uv run python scripts/harness_requests.py [claude] [codex]

Each is started exactly as the runner starts it, but told to ask a server on this machine, which writes the
request down and refuses it: nothing leaves the machine and nothing is paid for. The harness is given no login.
Run it after an update of either: what they add of their own (directories, a time zone, an address, new tools)
changes without a word. The status is 1 if a name, a number of an account or a path of this person is in a request
(what kind of thing it is is printed, and not the thing), and 2 if one that was asked for could not be looked at.
"""

from __future__ import annotations

import getpass
import http.server
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
from pathlib import Path
from typing import Any, Dict, List, Tuple

from trader.triggers import private, runner

TOOL_SERVER = '''import json, sys
for line in sys.stdin:
    asked = json.loads(line)
    if asked.get("id") is None: continue
    said = {"initialize": {"protocolVersion": asked.get("params", {}).get("protocolVersion"), "capabilities": {"tools": {}}, "serverInfo": {"name": "mmr", "version": "1"}},
            "tools/list": {"tools": [{"name": "mmr", "description": "x", "inputSchema": {"type": "object", "properties": {"command": {"type": "string"}}}}]}}.get(asked["method"], {})
    print(json.dumps({"jsonrpc": "2.0", "id": asked["id"], "result": said}), flush=True)
'''


def recorded(name: str) -> List[Tuple[str, str]]:
    """``(path, body)`` of every request that it made, started in an empty directory of nobody's."""
    seen: List[Tuple[str, str]] = []

    class Server(http.server.BaseHTTPRequestHandler):
        def log_message(self, *_: Any) -> None:
            pass

        def do_POST(self) -> None:
            raw = self.rfile.read(int(self.headers.get('Content-Length') or 0))
            if self.headers.get('Content-Encoding') == 'zstd':
                raw = subprocess.run(['zstd', '-dc'], input=raw, capture_output=True).stdout
            seen.append((self.path, raw.decode(errors='replace')))
            self.send_response(400)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(b'{"error":{"type":"invalid_request_error","message":"written down"}}')

    server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Server)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    here = f'http://127.0.0.1:{server.server_address[1]}'
    environment = {key: value for key, value in os.environ.items() if not key.startswith(('ANTHROPIC', 'OPENAI', 'CLAUDE'))}
    kept, nowhere = Path(tempfile.mkdtemp(prefix='mmr-')), tempfile.mkdtemp(prefix='mmr-', dir='/tmp')
    try:
        (kept / 'server.py').write_text(TOOL_SERVER)
        line = runner.HARNESSES[name].argv({'model': '', 'max_usd': 1.0, 'environment': environment}, [sys.executable, str(kept / 'server.py')], kept)
        if name == 'claude':
            environment |= {'ANTHROPIC_BASE_URL': here, 'CLAUDE_CODE_OAUTH_TOKEN': 'nobody'}
        else:
            environment['NOBODY'] = 'x'
            line[-1:-1] = ['-c', 'model_provider="here"', '-c', f'model_providers.here={{name="here", base_url="{here}/v1", env_key="NOBODY", wire_api="responses"}}']
        subprocess.run(line, input='hello', text=True, capture_output=True, cwd=nowhere, env=environment, timeout=60)
    except subprocess.TimeoutExpired:
        pass
    finally:
        server.shutdown()
        shutil.rmtree(kept, ignore_errors=True), shutil.rmtree(nowhere, ignore_errors=True)
    return seen


def of_this_person() -> Dict[str, str]:
    def git(key: str) -> str:
        return subprocess.run(['git', 'config', '--global', key], capture_output=True, text=True).stdout.strip()
    return {'the name of the login': getpass.getuser(), 'the name in git': git('user.name'), 'the address in git': git('user.email')}


def tools(body: Dict[str, Any]) -> List[str]:
    lists = [body.get('tools') or [], *(each.get('tools') or [] for each in body.get('input') or [] if isinstance(each, dict))]
    return [each.get('name', '?') + (f' ({", ".join(inner.get("name", "?") for inner in each["tools"])})' if each.get('tools') else '') for some in lists for each in some]


def main(names: List[str]) -> int:
    status = 0
    for name in names or list(runner.HARNESSES):
        if not shutil.which(name):
            print(f'{name}: not installed: NOT CHECKED')
            status = max(status, 2 if names else 0)
            continue
        requests = recorded(name)
        if not requests:
            print(f'{name}: no request came: NOT CHECKED')
            status = max(status, 2)
            continue
        body = json.loads(max(requests, key=lambda each: len(each[1]))[1])
        found = [what for what, value in of_this_person().items() if value and any(re.search(rf'(?<!\w){re.escape(value)}(?!\w)', text, re.IGNORECASE) for _, text in requests)]
        for mark, what in (('<paper account>', 'a number of an account'), ('<live account>', 'a number of an account'), ('<not shown>', 'a login, a password or a key'), ('<a person>', 'a name'),
                           ('<an address>', 'an address'), ('~', 'a home directory')):
            times = sum(private.without(text).count(mark) - text.count(mark) for _, text in requests)
            if times > 0:
                found.append(f'{what} ({times} times)')
        print(f'{name}: {len(requests)} requests; tools: {"; ".join(tools(body)) or "none"}; ' + (f'FOUND {"; ".join(found)}' if found else 'nothing of this person'))
        status = max(status, int(bool(found)))
    return status


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
