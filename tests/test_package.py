from importlib.metadata import version
from importlib.resources import files

import bounded_execution


def test_installed_distribution_matches_package_version() -> None:
    assert bounded_execution.__version__ == version("bounded-execution")


def test_installed_package_has_typing_marker() -> None:
    assert files("bounded_execution").joinpath("py.typed").is_file()
