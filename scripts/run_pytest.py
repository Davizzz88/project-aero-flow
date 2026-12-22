import shutil
import subprocess
import sys
import uuid
from pathlib import Path


def main() -> int:
    if any(arg.partition("=")[0] == "--basetemp" for arg in sys.argv[1:]):
        raise ValueError("The test runner manages --basetemp")

    root = Path(__file__).resolve().parent.parent
    output_dir = root / ".pytest-output"
    output_dir.mkdir(exist_ok=True)
    log = output_dir / "pytest.log"
    temporary_parent = root / ".pytest-runs"
    temporary_parent.mkdir(exist_ok=True)

    if (
        temporary_parent.is_symlink()
        or temporary_parent.is_junction()
        or temporary_parent.resolve().parent != root.resolve()
    ):
        raise ValueError("Unsafe pytest temporary root")

    expected_parent = temporary_parent.resolve()
    temporary_root = temporary_parent / uuid.uuid4().hex

    if (
        temporary_root.exists()
        or temporary_root.is_symlink()
        or temporary_root.is_junction()
    ):
        raise FileExistsError("Pytest temporary directory already exists")
    command = [
        sys.executable,
        "-m",
        "pytest",
        "tests",
        "-p",
        "no:cacheprovider",
        "--basetemp",
        str(temporary_root),
        *sys.argv[1:],
    ]

    try:
        with log.open("wb") as output:
            result = subprocess.run(
                command, cwd=root, stdout=output, stderr=subprocess.STDOUT, check=False
            )

    finally:
        if (
            temporary_parent.is_symlink()
            or temporary_parent.is_junction()
            or temporary_parent.resolve() != expected_parent
        ):
            raise ValueError("Unsafe pytest temporary root")

        if temporary_root.is_symlink() or temporary_root.is_junction():
            raise ValueError("Refusing to remove a temporary directory link")

        if temporary_root.resolve().parent != expected_parent:
            raise ValueError("Temporary directory is outside the intended root")

        if temporary_root.exists():
            shutil.rmtree(temporary_root)

    print(f"Pytest exit code: {result.returncode}; output: {log}")

    return result.returncode


if __name__ == "__main__":
    raise SystemExit(main())
