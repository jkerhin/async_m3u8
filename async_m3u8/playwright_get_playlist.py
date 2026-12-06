"""Manually start the video playing, but capture any request for a m3u8 playlist
in-flight, and write the playlist(s) to disk. Make sure to browse the page as you
would normally, and select max quality resolution if that's what you want to download.
"""

import sys
from pathlib import Path

import click

try:
    from playwright.sync_api import sync_playwright, Response  # noqa: I001 # ty: ignore[import-not-found]
except ImportError:
    print("Please install 'async-m3u8[playwright]' to use this command")
    sys.exit(1)

M3U8_DATA = []


def response_handler(response: Response):
    if response.url.endswith("m3u8"):
        print(f"FOUND M3U8 {'=' * 20}")
        print(response.url)
        print(f"FOUND M3U8 {'=' * 20}")
        M3U8_DATA.append(response.body())


@click.command(help="Navigate to page using playwright, extract m3u8 playlists")
@click.argument("url", type=str, nargs=1)
def main(url: str):
    with sync_playwright() as p:
        browser = p.firefox.launch(headless=False)
        context = browser.new_context()
        page = context.new_page()

        page.on("response", response_handler)
        page.route("**/*devtool*", lambda route: route.abort())

        page.goto(url=url)

        page.wait_for_timeout(30_000)

        browser.close()

    for ix, body in enumerate(M3U8_DATA):
        pth = Path(f"playlist-{ix:02d}.m3u8")
        pth.write_bytes(body)


if __name__ == "__main__":
    main()
