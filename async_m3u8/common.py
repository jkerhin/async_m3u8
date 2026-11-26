from pathlib import Path

import m3u8

__all__ = ["get_url_list", "log_fmt"]

log_fmt: str = "%(asctime)s [%(name)s]: [%(levelname)s]: {%(taskName)s}: %(message)s"


def parse_master_list():
    raise NotImplementedError


def get_url_list(fname: str | Path) -> list[str]:
    """Pull the uri for each segment and return"""
    path_str = str(Path(fname).resolve())
    playlist = m3u8.load(path_str)
    return [seg.uri for seg in playlist.segments]
