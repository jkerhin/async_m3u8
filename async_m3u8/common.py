from pathlib import Path

import aiofiles
import httpx2
import m3u8

__all__ = ["get_url_list", "log_fmt"]

log_fmt: str = "%(asctime)s [%(name)s]: [%(levelname)s]: {%(taskName)s}: %(message)s"


async def get_url_list(fname: str | Path, url_prefix: str | None = None) -> list[str]:
    """Pull the uri for each segment and return"""
    async with aiofiles.open(fname) as hdl:
        m3u8_text = await hdl.read()
    m = m3u8.loads(m3u8_text)

    if m.playlists and not m.segments:
        # This is a "master" playlist
        highest_bw_playlist = sorted(m.playlists, key=lambda p: p.stream_info.bandwidth)[
            -1
        ]
        url = (
            url_prefix + highest_bw_playlist.uri
            if url_prefix
            else highest_bw_playlist.uri
        )
        async with httpx2.AsyncClient() as client:
            r = await client.get(url)

        r.raise_for_status()
        # Reset the "m" variable to the contents of the playlist
        m = m3u8.loads(r.text)

    if m.segments:
        return [(url_prefix + seg.uri if url_prefix else seg.uri) for seg in m.segments]
    raise RuntimeError(f"Couldn't find segments in {fname}")
