"""Checks and unpacks an uploaded submission archive.

An upload comes from outside, so nothing in it is trusted. check() runs in the
API before a submission is accepted, so a contestant hears about a bad archive
at once, and unpack() runs it again before the runner writes any file.
"""
import hashlib
import io
import re
import stat
import zipfile
from pathlib import Path, PurePosixPath

MAX_UPLOAD_BYTES = 1024 * 1024          # the zip as uploaded
MAX_FILES = 200
MAX_UNPACKED_BYTES = 10 * 1024 * 1024   # all files together, once unpacked

# Each part of a path inside the archive. Leaving out spaces, quotes and the
# like keeps every name safe to hand to a shell or a compiler unquoted.
NAME_PART = re.compile(r"[A-Za-z0-9._-]+")

BUILD_FILES = ("CMakeLists.txt", "Makefile")
SOURCE_SUFFIXES = (".cpp", ".cc")


class ArchiveError(ValueError):
    """The upload is not an archive the pipeline will accept. The message says why."""


def submission_id(contestant: str, data: bytes) -> str:
    """The id of a submission: a hash of who sent it and what they sent.

    The same contestant uploading the same bytes gets the same id, so a repeated
    upload finds the existing record instead of queueing a second run. Including
    the contestant keeps two contestants' identical uploads apart. 16 hex digits
    (64 bits) make an accidental collision vanishingly unlikely at contest scale.
    """
    return hashlib.sha256(contestant.encode() + b"\0" + data).hexdigest()[:16]


def check(data: bytes) -> dict:
    """Validates an archive and returns {path to unpack to: ZipInfo}.

    When every file sits under one top-level folder, as happens when a folder is
    zipped, that folder is dropped from the paths, so the build files end up at
    the top either way. Raises ArchiveError if the archive is refused.
    """
    if len(data) > MAX_UPLOAD_BYTES:
        raise ArchiveError(f"the archive is larger than the {MAX_UPLOAD_BYTES // 1024} KiB limit")
    try:
        zf = zipfile.ZipFile(io.BytesIO(data))
    except zipfile.BadZipFile:
        raise ArchiveError("the upload is not a zip archive") from None

    with zf:
        entries = [info for info in zf.infolist() if not info.is_dir()]
        if not entries:
            raise ArchiveError("the archive is empty")
        if len(entries) > MAX_FILES:
            raise ArchiveError(f"the archive holds {len(entries)} files; the limit is {MAX_FILES}")

        paths = []
        unpacked = 0
        for info in entries:
            name = info.filename
            if stat.S_ISLNK(info.external_attr >> 16):
                raise ArchiveError(f"{name}: symbolic links are not allowed")
            if info.flag_bits & 0x1:
                raise ArchiveError(f"{name}: encrypted files are not allowed")
            parts = name.split("/")
            if any(part in (".", "..") or not NAME_PART.fullmatch(part) for part in parts):
                raise ArchiveError(
                    f"{name!r}: names may only use letters, digits, '.', '_' and '-', "
                    "and may not be absolute or contain '..'"
                )
            # file_size is the size the archive declares. Reading a file never
            # returns more than that (zipfile stops there and checks the CRC), so
            # summing it bounds what unpacking writes, which stops a "zip bomb"
            # that expands a small upload into gigabytes.
            unpacked += info.file_size
            if unpacked > MAX_UNPACKED_BYTES:
                raise ArchiveError(f"the files add up to more than {MAX_UNPACKED_BYTES // (1024 * 1024)} MiB unpacked")
            paths.append(PurePosixPath(name))

        if len({path.parts[0] for path in paths}) == 1 and all(len(path.parts) > 1 for path in paths):
            paths = [PurePosixPath(*path.parts[1:]) for path in paths]

        files = {}
        for path, info in zip(paths, entries):
            if str(path) in files:
                raise ArchiveError(f"{path} appears twice in the archive")
            files[str(path)] = info

    has_build_file = any(name in files for name in BUILD_FILES)
    has_sources = any(name.endswith(SOURCE_SUFFIXES) for name in files)
    if not has_build_file and not has_sources:
        raise ArchiveError("found no CMakeLists.txt, Makefile or .cpp files")
    return files


def unpack(data: bytes, dest: Path) -> None:
    """Checks the archive again and writes its files under dest."""
    files = check(data)
    with zipfile.ZipFile(io.BytesIO(data)) as zf:
        for name, info in files.items():
            target = dest / name
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(zf.read(info))
            # Keep the executable bit (a build may run a script it ships), nothing else.
            executable = (info.external_attr >> 16) & 0o100
            target.chmod(0o755 if executable else 0o644)
