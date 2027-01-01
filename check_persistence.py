"""Windows-only diagnostic for Hermes. Exercise the real startup hook in disposable processes."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile


def check_child():
    import ctypes
    import faulthandler
    import gc
    from types import SimpleNamespace

    sys.path.insert(0, str(Path.cwd()))
    from gateway.run_startup import GatewayStartupMixin

    case = sys.argv[2]
    root = Path(os.environ["HERMES_HOME"])
    logs = root / ("blocked-log-dir" if case == "blocked" else "logs")
    if case == "blocked":
        logs.write_text("not a directory")
    if case == "missing":
        sys.stderr = None
    runner = object.__new__(GatewayStartupMixin)
    runner.config = SimpleNamespace(log_dir=str(logs))
    runner._start_install_faulthandler()
    gc.collect()
    status = {
        "attached": bool(ctypes.windll.kernel32.GetConsoleWindow()),
        "tty": sys.stderr is not None and sys.stderr.isatty(),
        "fd": sys.stderr.fileno() if sys.stderr is not None else None,
        "enabled": faulthandler.is_enabled(),
    }
    (root / "ready.json").write_text(json.dumps(status))
    # Same deliberate SIGABRT as CPython's test_faulthandler.test_sigabrt.
    # It suppresses OS error dialogs and runs exclusively in this disposable child.
    faulthandler._sigabrt()


def observe(case, root):
    env = os.environ.copy()
    env.update(HERMES_HOME=str(root), HOME=str(root), USERPROFILE=str(root),
               HERMES_DISABLE_LAZY_INSTALLS="1", PYTHONNOUSERSITE="1")
    env.pop("PYTHONFAULTHANDLER", None)
    if case != "foreground":
        env["HERMES_GATEWAY_DETACHED"] = "1"
    else:
        env.pop("HERMES_GATEWAY_DETACHED", None)
    cmd = [sys.executable, str(Path(__file__).resolve()), "--child", case]
    if case == "hidden":
        startup = subprocess.STARTUPINFO()
        startup.dwFlags |= subprocess.STARTF_USESHOWWINDOW
        startup.wShowWindow = subprocess.SW_HIDE
        ret = subprocess.run(cmd, env=env, timeout=90, startupinfo=startup,
                             creationflags=subprocess.CREATE_NEW_CONSOLE)
    else:
        with (root / "stdio.log").open("wb") as stdio:
            ret = subprocess.run(cmd, env=env, timeout=90, stdin=subprocess.DEVNULL,
                                 stdout=stdio, stderr=stdio)
    marker = root / "ready.json"
    if not marker.is_file():
        error = root / "stdio.log"
        kind = error.read_text(errors="replace").strip().splitlines()[-1].split(":")[0] if error.is_file() and error.stat().st_size else "no stderr"
        raise RuntimeError(f"{case}: child exited {ret.returncode} before handler check ({kind[:75]})")
    info = json.loads(marker.read_text())
    def captured(path):
        body = path.read_bytes() if path.is_file() else b""
        return b"Fatal Python error: Aborted" in body and b"in check_child" in body
    info.update(case=case, exit=ret.returncode, stderr_trace=captured(root / "stdio.log"),
                file_trace=captured(root / "logs" / "gateway_faulthandler.log"))
    return info


def main():
    assert sys.platform == "win32"
    print("Runtime", sys.version, flush=True)
    expected = sys.argv[1]
    records = {}
    for case in ("redirected", "hidden", "foreground", "missing", "blocked"):
        with tempfile.TemporaryDirectory() as folder:
            info = observe(case, Path(folder))
        print(json.dumps(info, sort_keys=True), flush=True)
        records[case] = info
    assert all(r["enabled"] and r["exit"] == 3 for r in records.values()), records
    assert records["hidden"]["attached"] and records["hidden"]["tty"] and records["hidden"]["fd"] == 2
    for case, row in records.items():
        file_expected = case == "missing" or (case in ("hidden", "redirected") and expected == "fixed")
        stderr_expected = case in ("foreground", "blocked") or (case == "redirected" and expected == "baseline")
        assert row["file_trace"] == file_expected and row["stderr_trace"] == stderr_expected, row
    outcome = "Reproduced missing detached hidden-console trace" if expected == "baseline" else "Verified detached trace persistence"
    print(outcome + ". All five routing checks matched.")
    with open(os.environ["GITHUB_STEP_SUMMARY"], "a", encoding="utf-8") as report:
        report.write(f"**{outcome}** on `{os.environ['REVISION']}` (CPython {sys.version.split()[0]}).\n\n")
        report.write("| Mode | Handler enabled | Exit | Trace in stderr file | Trace in fault log |\n|---|---|---|---|---|\n")
        for mode, row in records.items():
            report.write(f"| {mode} | {row['enabled']} | {row['exit']} | {row['stderr_trace']} | {row['file_trace']} |\n")


if __name__ == "__main__":
    if sys.argv[1] == "--child":
        check_child()
    else:
        main()
