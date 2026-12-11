"""End to end: real builds and runs in Docker, one per way a submission can go.

The reference exchange is the good submission; small broken programs and
damaged copies of it cover each failure. Takes about two minutes, mostly
compiling. Skipped when Docker is not available.
"""
import dataclasses
import shutil
import subprocess

import pytest

from conftest import REPO_ROOT, make_zip
from pipeline import archive, runner, store

if shutil.which("docker") is None or subprocess.run(["docker", "info"], capture_output=True).returncode != 0:
    pytest.skip("Docker is not available", allow_module_level=True)

REFERENCE = REPO_ROOT / "reference-exchange"
REFERENCE_FILES = ["main.cpp", "Server.cpp", "Server.h", "OrderBook.cpp", "OrderBook.h"]


@pytest.fixture(scope="module")
def settings():
    s = runner.Settings(rate=2000, sessions=4, threads=1, duration=3, warmup=1, runs=1,
                        start_timeout=3, build_timeout=120)
    runner.build_images(s)
    return s


def reference(**changes):
    """The reference exchange's sources, with (old, new) text replacements applied."""
    files = {name: (REFERENCE / name).read_text() for name in REFERENCE_FILES}
    for name, (old, new) in changes.items():
        name = name.replace("_", ".")
        assert files[name].count(old) == 1, f"{old!r} not found once in {name}"
        files[name] = files[name].replace(old, new)
    return files


def evaluate(files, settings, sid="0000000000000000"):
    return runner.evaluate(make_zip(files), sid, settings)


def no_containers_left():
    p = subprocess.run(["docker", "ps", "-aq", "--filter", f"label={runner.LABEL}"],
                       capture_output=True, text=True)
    return p.stdout.strip() == ""


# --- Submissions that work, in each of the three build styles ---------------

def test_plain_sources_are_built_and_scored(settings):
    outcome = evaluate(reference(), settings)
    assert outcome.status == store.SCORED, outcome
    assert 0 < outcome.results["p50_us"] <= outcome.results["p99_us"] <= outcome.results["max_us"]
    assert outcome.results["trades"] > 0
    assert no_containers_left()


def test_the_fastest_of_several_runs_is_kept(settings):
    outcome = runner.evaluate(make_zip(reference()), "0000000000000000", dataclasses.replace(settings, runs=2))
    assert outcome.status == store.SCORED, outcome
    p99s = [float(p) for p in outcome.results["runs_p99_us"].split()]
    assert len(p99s) == 2 and outcome.results["p99_us"] == min(p99s)


def test_a_makefile_project_is_built_with_make(settings):
    files = reference()
    files["Makefile"] = "exchange: *.cpp *.h\n\tg++ -std=c++17 -O2 -o exchange main.cpp Server.cpp OrderBook.cpp\n"
    assert evaluate({f"my-exchange/{k}": v for k, v in files.items()}, settings).status == store.SCORED


def test_a_cmake_project_is_built_with_cmake(settings):
    files = reference()
    files["CMakeLists.txt"] = ("cmake_minimum_required(VERSION 3.16)\nproject(exchange CXX)\n"
                               "add_executable(exchange main.cpp Server.cpp OrderBook.cpp)\n")
    assert evaluate(files, settings).status == store.SCORED


# --- Build failures ---------------------------------------------------------

def test_a_compile_error_fails_the_build_with_the_compiler_message(settings):
    outcome = evaluate({"main.cpp": "int main() { return missing_name; }\n"}, settings)
    assert (outcome.status, outcome.stage, outcome.reason) == (store.FAILED, "build", "the build failed")
    assert "missing_name" in outcome.log


def test_the_build_has_no_network(settings):
    files = {"Makefile": "exchange:\n\twget -q -T 5 -O exchange http://example.com/\n"}
    outcome = evaluate(files, settings)
    assert (outcome.status, outcome.stage) == (store.FAILED, "build")
    assert "wget" in outcome.log


def test_a_build_without_the_program_fails(settings):
    outcome = evaluate({"Makefile": "all:\n\techo nothing to do\n"}, settings)
    assert (outcome.stage, outcome.reason) == ("build", "the build failed")
    assert "did not produce ./exchange" in outcome.log


def test_a_build_that_runs_too_long_is_stopped(settings):
    outcome = evaluate({"Makefile": "exchange:\n\tsleep 60\n"}, dataclasses.replace(settings, build_timeout=3))
    assert (outcome.stage, outcome.reason) == ("build", "the build took longer than 3 s")
    assert no_containers_left()


# --- Failures found by the correctness replay -------------------------------

def test_an_exchange_that_never_listens(settings):
    outcome = evaluate({"main.cpp": "#include <unistd.h>\nint main() { for (;;) pause(); }\n"}, settings)
    assert (outcome.stage, outcome.reason) == ("correctness", "nothing accepted connections on port 9000 within 3 s")
    assert no_containers_left()


def test_an_exchange_that_exits_at_once(settings):
    outcome = evaluate({"main.cpp": "#include <cstdio>\nint main() { std::puts(\"bye\"); return 3; }\n"}, settings)
    assert (outcome.stage, outcome.reason) == ("correctness", "the exchange exited with code 3 before accepting connections")
    assert "bye" in outcome.log


def test_an_exchange_that_crashes_while_being_tested(settings):
    files = reference(Server_cpp=("++stats_.messages_received;",
                                  "if (++stats_.messages_received == 2000) _exit(7);"))
    outcome = evaluate(files, settings)
    assert (outcome.stage, outcome.reason) == ("correctness", "the exchange exited with code 7 while being tested")
    assert no_containers_left()


def test_an_exchange_that_uses_too_much_memory(settings):
    # volatile, so the compiler cannot drop writes nothing reads back.
    hog = "#include <unistd.h>\nint main() { volatile char* p = new char[256 << 20]; " \
          "for (int i = 0; i < (256 << 20); i += 4096) p[i] = 1; for (;;) pause(); }\n"
    outcome = evaluate({"main.cpp": hog}, dataclasses.replace(settings, exchange_memory="64m"))
    assert (outcome.stage, outcome.reason) == ("correctness", "the exchange used more than 64m of memory and was killed")


def test_an_exchange_with_wrong_replies(settings):
    # Every 50th trade is reported to neither side.
    files = reference(OrderBook_cpp=("    Fill reply{};\n", "    if (trade.trade_id % 50 == 0) return;\n    Fill reply{};\n"))
    outcome = evaluate(files, settings)
    assert (outcome.stage, outcome.reason) == ("correctness", "the replies differ from the reference exchange's")
    assert "expected: Fill" in outcome.log and "trade_id=50," in outcome.log


TIME_PRIORITY_BROKEN = reference(OrderBook_cpp=(
    "        level.push_back(RestingOrder{session, msg.order_id, leaves});\n"
    "        index_.emplace(key, Locator{is_buy, msg.price, std::prev(level.end())});",
    "        level.push_front(RestingOrder{session, msg.order_id, leaves});\n"
    "        index_.emplace(key, Locator{is_buy, msg.price, level.begin()});",
))


def test_broken_time_priority_is_caught_by_the_replay(settings):
    outcome = evaluate(TIME_PRIORITY_BROKEN, settings)
    assert (outcome.stage, outcome.reason) == ("correctness", "the replies differ from the reference exchange's")
    assert "It answers request" in outcome.log


def test_broken_time_priority_passes_the_load_test_alone(settings, tmp_path):
    # Why the replay exists: the load generator checks each reply for
    # consistency, and newest-first matching is perfectly consistent.
    (tmp_path / "out").mkdir()
    archive.unpack(make_zip(TIME_PRIORITY_BROKEN), tmp_path / "src")
    assert runner.build(tmp_path, "0000000000000000", settings) is None
    assert runner.load_test(tmp_path, "0000000000000000", settings).status == store.SCORED


# --- Failures only the load test finds --------------------------------------
# Each misbehaves only with more than one session open. The replay uses one.

def test_an_exchange_that_crashes_under_load(settings):
    files = reference(Server_cpp=("++stats_.messages_received;",
                                  "if (++stats_.messages_received == 2000 && sessions_.size() > 1) _exit(7);"))
    outcome = evaluate(files, settings)
    assert (outcome.stage, outcome.reason) == ("load", "the exchange exited with code 7 while being tested")
    assert no_containers_left()


def test_an_exchange_with_wrong_replies_under_load(settings):
    files = reference(Server_cpp=(
        "void Server::deliver(SessionId id, const void* message, std::size_t length) {\n",
        "void Server::deliver(SessionId id, const void* message, std::size_t length) {\n"
        "    static int fills = 0;\n"
        "    if (sessions_.size() > 1 && length == sizeof(Fill) && ++fills % 50 == 0) return;\n",
    ))
    outcome = evaluate(files, settings)
    assert outcome.stage == "load" and outcome.reason.endswith("errors in the exchange's replies")
    assert outcome.log   # examples of what was wrong


def test_the_exchange_has_no_network(settings):
    # Starts the reference exchange only if an outbound connection fails, so a
    # pass means the exchange could not reach the outside world.
    probe = (
        "#include <arpa/inet.h>\n#include <sys/socket.h>\n#include <unistd.h>\n"
        "static bool canConnectOut() {\n"
        "    int fd = socket(AF_INET, SOCK_STREAM, 0);\n"
        "    sockaddr_in a{}; a.sin_family = AF_INET; a.sin_port = htons(53);\n"
        "    inet_pton(AF_INET, \"1.1.1.1\", &a.sin_addr);\n"
        "    bool ok = connect(fd, (sockaddr*)&a, sizeof a) == 0; close(fd); return ok;\n"
        "}\n"
    )
    files = reference(main_cpp=("int main(int argc, char** argv) {",
                                "int main(int argc, char** argv) {\n    if (canConnectOut()) return 42;"))
    files["main.cpp"] = probe + files["main.cpp"]
    assert evaluate(files, settings).status == store.SCORED


# --- Through the queue ------------------------------------------------------

def test_process_one_runs_a_queued_submission_and_ranks_it(r, settings):
    sid, _ = store.submit(r, "alice", make_zip(reference()))
    assert runner.process_one(r, settings, wait=1) == sid
    record = store.get(r, sid)
    assert record["status"] == store.SCORED, record
    assert [row["contestant"] for row in store.leaderboard(r)] == ["alice"]
    assert runner.process_one(r, settings, wait=0.1) is None   # nothing left


def test_process_one_records_a_failure_and_frees_the_contestant(r, settings):
    sid, _ = store.submit(r, "bob", make_zip({"main.cpp": "syntax error\n"}))
    runner.process_one(r, settings, wait=1)
    record = store.get(r, sid)
    assert (record["status"], record["stage"]) == (store.FAILED, "build")
    assert store.leaderboard(r) == []
    assert store.submit(r, "bob", make_zip({"main.cpp": "int main() {}\n"}))[1]
