"""python -m parcelroll.watch: notify when a running county's log has not changed for WATCH_STALL_MINUTES (default 30).
Run on a schedule (e.g. every 15 min). A run counts as running when the last "== " line of its log is a start line."""

import json
import os
import time

from parcelroll import notify
from parcelroll.config import data_root, load_env


def running(log):
    """True when the log's last '== ' line is '== ST/county year=... started ...'."""
    with open(log, "rb") as f:
        f.seek(max(0, f.seek(0, 2) - 65536))
        lines = f.read().decode("utf-8", "replace").splitlines()
    marks = [line for line in lines if line.startswith("== ")]
    return bool(marks) and " started " in marks[-1]


def main():
    load_env()
    logs = data_root() / "logs"
    state_path = logs / "watch.json"
    state = json.loads(state_path.read_text(encoding="utf-8")) if state_path.exists() else {}
    stall = float(os.environ.get("WATCH_STALL_MINUTES", 30)) * 60
    sent = []
    for log in sorted(logs.glob("*_*.log")):
        name, changed = log.stem, log.stat().st_mtime
        if name in state and changed > state[name]:
            sent.append(notify.send(f"{notify.label(name)}: run active again", "Log activity has resumed."))
            del state[name]
        elif name not in state and running(log) and time.time() - changed > stall:
            minutes = (time.time() - changed) // 60
            sent.append(notify.send(f"{notify.label(name)}: run stalled",
                                    f"No log activity for {minutes:.0f} minutes and the run has not completed. The process "
                                    "may have stopped or the machine may have restarted.", "urgent"))
            state[name] = changed
    state_path.write_text(json.dumps(state, indent=2), encoding="utf-8")
    for thread in filter(None, sent):
        thread.join()


if __name__ == "__main__":
    main()
