"""The checks an upload must pass before it is stored or unpacked."""
import io
import stat
import zipfile

import pytest

from conftest import make_zip
from pipeline import archive
from pipeline.archive import ArchiveError

MAIN = "int main() { return 0; }\n"


def test_accepts_plain_sources():
    assert set(archive.check(make_zip({"main.cpp": MAIN, "book.h": ""}))) == {"main.cpp", "book.h"}


@pytest.mark.parametrize("build_file", ["CMakeLists.txt", "Makefile"])
def test_accepts_a_build_file_without_top_level_sources(build_file):
    assert build_file in archive.check(make_zip({build_file: "", "src/main.cpp": MAIN}))


def test_drops_a_single_top_level_folder():
    files = archive.check(make_zip({"my-exchange/main.cpp": MAIN, "my-exchange/src/book.cpp": ""}))
    assert set(files) == {"main.cpp", "src/book.cpp"}


def test_keeps_paths_when_there_is_more_than_one_top_level_entry():
    files = archive.check(make_zip({"a/main.cpp": MAIN, "b/book.cpp": ""}))
    assert set(files) == {"a/main.cpp", "b/book.cpp"}


def test_refuses_what_is_not_a_zip():
    with pytest.raises(ArchiveError, match="not a zip"):
        archive.check(b"#include <cstdio>\n")


def test_refuses_an_empty_archive():
    with pytest.raises(ArchiveError, match="empty"):
        archive.check(make_zip({}))


def test_refuses_an_archive_with_nothing_to_build():
    with pytest.raises(ArchiveError, match="no CMakeLists.txt, Makefile or .cpp"):
        archive.check(make_zip({"README.md": "hello"}))


def test_refuses_an_oversized_upload():
    with pytest.raises(ArchiveError, match="larger than"):
        archive.check(b"x" * (archive.MAX_UPLOAD_BYTES + 1))


def test_refuses_too_many_files():
    files = {f"f{i}.cpp": "" for i in range(archive.MAX_FILES + 1)}
    with pytest.raises(ArchiveError, match="files; the limit"):
        archive.check(make_zip(files))


def test_refuses_a_zip_bomb():
    # 11 MiB of zeros compresses to a few KiB: small upload, huge once unpacked.
    data = make_zip({"main.cpp": MAIN, "zeros.bin": b"\0" * (11 * 1024 * 1024)})
    assert len(data) < archive.MAX_UPLOAD_BYTES
    with pytest.raises(ArchiveError, match="unpacked"):
        archive.check(data)


@pytest.mark.parametrize("name", ["../escape.cpp", "/etc/escape.cpp", "src/../../escape.cpp", "a b.cpp", "x;rm.cpp"])
def test_refuses_unsafe_names(name):
    with pytest.raises(ArchiveError, match="names may only use"):
        archive.check(make_zip({"main.cpp": MAIN, name: ""}))


def test_refuses_symbolic_links():
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("main.cpp", MAIN)
        link = zipfile.ZipInfo("passwd")
        link.external_attr = (stat.S_IFLNK | 0o777) << 16
        zf.writestr(link, "/etc/passwd")
    with pytest.raises(ArchiveError, match="symbolic links"):
        archive.check(buf.getvalue())


def test_refuses_duplicate_names():
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("main.cpp", MAIN)
        with pytest.warns(UserWarning):   # zipfile itself warns about the duplicate
            zf.writestr("main.cpp", "int main() { return 1; }\n")
    with pytest.raises(ArchiveError, match="appears twice"):
        archive.check(buf.getvalue())


def test_unpack_writes_the_files_and_keeps_only_the_executable_bit(tmp_path):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("exchange/main.cpp", MAIN)
        script = zipfile.ZipInfo("exchange/tools/gen.sh")
        script.external_attr = 0o4777 << 16   # setuid and world-writable: both dropped
        zf.writestr(script, "#!/bin/sh\n")
    archive.unpack(buf.getvalue(), tmp_path)
    assert (tmp_path / "main.cpp").read_text() == MAIN
    assert stat.S_IMODE((tmp_path / "main.cpp").stat().st_mode) == 0o644
    assert stat.S_IMODE((tmp_path / "tools/gen.sh").stat().st_mode) == 0o755


def test_submission_id_depends_on_contestant_and_bytes():
    a = archive.submission_id("alice", b"same")
    assert a == archive.submission_id("alice", b"same")
    assert a != archive.submission_id("bob", b"same")
    assert a != archive.submission_id("alice", b"other")
    assert len(a) == 16 and int(a, 16) >= 0
