#!/usr/bin/env python3
"""Telegram IPTV scraper — monitor channels for portal/MAC/M3U/XTREAM data.

Usage:
  1. Get API_ID and API_HASH from https://my.telegram.org/apps
  2. Set them in .env or pass as args:
       TELEGRAM_API_ID=12345 TELEGRAM_API_HASH=abc123 python telegram_scraper.py
  3. On first run you'll be prompted to enter your phone number + code.

What it scrapes:
  - Stalker/MAG portal URLs with MAC addresses
  - Xtream username:password pairs (with M3U links)
  - Direct .m3u8 stream URLs
  - Open bullet configs (full provider details)
  - Hit Hunter / Scanner formatted entries

Output:
  - scraped_providers.json  — all scraped data as JSON
  - Scraped providers are printed to stdout as they're found
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import sys
import time
from dataclasses import dataclass, field, asdict
from datetime import datetime
from pathlib import Path
from typing import Any

# ---------------------------------------------------------------------------
# Configuration — set via env vars or .env file
# ---------------------------------------------------------------------------
API_ID = int(os.environ.get("TELEGRAM_API_ID", "0"))
API_HASH = os.environ.get("TELEGRAM_API_HASH", "")
PHONE = os.environ.get("TELEGRAM_PHONE", "")  # optional, will prompt if empty

# Channel IDs (negative = private supergroup)
CHANNEL_1 = int(os.environ.get("TELEGRAM_CHANNEL_1", "-1002042174017"))
CHANNEL_2 = int(os.environ.get("TELEGRAM_CHANNEL_2", "-1002502696713"))

# Polling interval in seconds
POLL_INTERVAL = int(os.environ.get("TELEGRAM_POLL_INTERVAL", "120"))

# Output files
DATA_DIR = Path(os.environ.get("SCRAPER_DATA_DIR", Path(__file__).resolve().parent.parent / "data"))
DATA_DIR.mkdir(parents=True, exist_ok=True)

PROVIDERS_OUTPUT = DATA_DIR / "scraped_providers.json"
STATE_FILE = DATA_DIR / "scraper_state.json"

# ---------------------------------------------------------------------------
# Data models
# ---------------------------------------------------------------------------
@dataclass
class MacPortalEntry:
    """A Stalker/MAG portal with MAC address."""
    portal_url: str
    mac: str
    source_channel: str = ""
    source_message_id: int = 0
    discovered_at: str = ""
    expiry: str = ""
    serial: str = ""
    device_id: str = ""
    signature: str = ""
    token: str = ""
    timezone: str = ""
    adult_pass: str = ""
    username: str = ""
    password: str = ""

    def provider_id(self) -> str:
        """Generate a unique provider ID from portal + MAC."""
        import hashlib
        raw = f"{self.portal_url}|{self.mac}"
        return "tg_" + hashlib.md5(raw.encode()).hexdigest()[:8]


@dataclass
class XtreamEntry:
    """Xtream Codes provider credentials."""
    server_url: str
    username: str
    password: str
    port: int = 8080
    source_channel: str = ""
    source_message_id: int = 0
    discovered_at: str = ""
    expiry: str = ""
    max_connections: int = 1
    m3u_link: str = ""

    def provider_id(self) -> str:
        import hashlib
        raw = f"{self.server_url}|{self.username}|{self.password}"
        return "tgx_" + hashlib.md5(raw.encode()).hexdigest()[:8]

    def to_m3u_url(self) -> str:
        if self.m3u_link:
            return self.m3u_link
        return f"{self.server_url}/get.php?username={self.username}&password={self.password}&type=m3u_plus"

    def to_xtream_config(self) -> dict:
        return {
            "id": self.provider_id(),
            "name": f"TG-{self.username}",
            "enabled": True,
            "type": "xtream",
            "priority": 100,
            "weight": 1,
            "server": self.server_url,
            "username": self.username,
            "password": self.password,
        }


@dataclass
class StreamUrlEntry:
    """A direct .m3u8 stream URL."""
    url: str
    name: str = ""
    source_channel: str = ""
    source_message_id: int = 0
    discovered_at: str = ""

    def provider_id(self) -> str:
        import hashlib
        return "tgs_" + hashlib.md5(self.url.encode()).hexdigest()[:8]


@dataclass
class ScrapedData:
    """All scraped data accumulated over time."""
    mac_portals: list[MacPortalEntry] = field(default_factory=list)
    xtream_accounts: list[XtreamEntry] = field(default_factory=list)
    stream_urls: list[StreamUrlEntry] = field(default_factory=list)
    last_updated: str = ""

    def merge(self, other: "ScrapedData") -> None:
        seen_mac = {e.provider_id() for e in self.mac_portals}
        for e in other.mac_portals:
            if e.provider_id() not in seen_mac:
                self.mac_portals.append(e)
                seen_mac.add(e.provider_id())

        seen_xtream = {e.provider_id() for e in self.xtream_accounts}
        for e in other.xtream_accounts:
            if e.provider_id() not in seen_xtream:
                self.xtream_accounts.append(e)
                seen_xtream.add(e.provider_id())

        seen_urls = {e.provider_id() for e in self.stream_urls}
        for e in other.stream_urls:
            if e.provider_id() not in seen_urls:
                self.stream_urls.append(e)
                seen_urls.add(e.provider_id())


# ---------------------------------------------------------------------------
# Message parsing
# ---------------------------------------------------------------------------

def normalize_unicode_text(text: str) -> str:
    """Normalize fancy Unicode characters to ASCII equivalents for parsing."""
    # Map common fancy Unicode chars to ASCII
    replacements = {
        '╔': '', '═': '', '╗': '',  # ╔═╗
        '╠': '', '╣': '',  # ╠╣
        '╚': '', '╝': '',  # ╚╝
        '╦': '', '╩': '',  # ╦╩
        '╬': '',  # ╬
        '╮': '', '╰': '',  # ╮╰
        '▼': '', '▶': '',  # ▼▶
        '▫': '', '▪': '',  # ▫▪
        '■': '',  # ■
        '★': '', '☆': '',  # ★☆
        '☯': '',  # ☯
        '♥': '', '♡': '',  # ♥♡
        '♪': '',  # ♪
        '✔': '', '✖': '',  # ✔✖
        '✨': '',  # ✨
        '❌': '',  # ❌
        '❤': '',  # ❤
        '⭐': '',  # ⭐
        '\U0001f49c': '',  # 💜
        '\U0001f49a': '',  # 💚
        '\U0001f499': '',  # 💙
        '\U0001f49b': '',  # 💛
        '\U0001f49e': '',  # 💞
        '\U0001f49d': '',  # 💝
        '\U0001f48e': '',  # 💎
        '\U0001f340': '',  # 🍀
        '\U0001f578': '',  # 🕸
        '\U0001f982': '',  # 🦂
        '\U0001f4e9': '',  # 📩
        '\U0001f310': '',  # 🌐
        '\U0001f4e1': '',  # 📡
        '\U0001f464': '',  # 👥
        '\U0001f511': '',  # 🔑
        '\U0001f4c5': '',  # 📅
        '\U0001f4c6': '',  # 📆
        '\U0001f46a': '',  # 👪
        '\U0001f4a1': '',  # 💁
        '\U0001f1ee': '',  # 🇮
        '\U0001f1f3': '',  # 🇳
        '\U0001f517': '',  # 🔗
        '\U0001f587': '',  # 🖇
        '⬆': '', '️': '',  # ⬆️
        '⤴': '', '⤵': '',  # ⤴⤵
        '\U0001f503': '',  # 🔃
        '◀': '', '▶': '',  # ◀▶
        '⏩': '', '⏪': '',  # ⏩⏪
        '\U0001f51c': '', '\U0001f51b': '',  # 🔜🔛
    }
    for old, new in replacements.items():
        text = text.replace(old, new)

    # Remove emoji and special characters that interfere with parsing
    # Keep alphanumeric, basic punctuation, spaces, and URL characters
    text = re.sub(r'[ -ჿff]', lambda m: _simplify_char(m.group()), text)
    return text


def _simplify_char(c: str) -> str:
    """Try to simplify a Unicode character to ASCII equivalent."""
    # Fancy letters
    fancy_map = {
        '𝐀': 'A', '𝐁': 'B', '𝐂': 'C', '𝐃': 'D', '𝐄': 'E', '𝐅': 'F', '𝐆': 'G',
        '𝐇': 'H', '𝐈': 'I', '𝐉': 'J', '𝐊': 'K', '𝐋': 'L', '𝐌': 'M', '𝐍': 'N',
        '𝐎': 'O', '𝐏': 'P', '𝐐': 'Q', '𝐑': 'R', '𝐒': 'S', '𝐓': 'T', '𝐔': 'U',
        '𝐕': 'V', '𝐖': 'W', '𝐗': 'X', '𝐘': 'Y', '𝐙': 'Z',
        '𝒂': 'a', '𝒃': 'b', '𝒄': 'c', '𝒅': 'd', '𝒆': 'e', '𝒇': 'f', '𝒈': 'g',
        '𝒉': 'h', '𝒊': 'i', '𝒋': 'j', '𝒌': 'k', '𝒍': 'l', '𝒎': 'm', '𝒏': 'n',
        '𝒐': 'o', '𝒑': 'p', '𝒒': 'q', '𝒓': 'r', '𝒔': 's', '𝒕': 't', '𝒖': 'u',
        '𝒗': 'v', '𝒘': 'w', '𝒙': 'x', '𝒚': 'y', '𝒛': 'z',
        # Mathematical bold
        '🅢': 'S', '𝙿': 'P', '𝙾': 'O', '𝚁': 'R', '𝚃': 'T', '𝙰': 'A', '𝙻': 'L',
        '𝙲': 'C', '𝙳': 'D', '𝙴': 'E', '𝙵': 'F', '𝙶': 'G', '𝙷': 'H', '𝙸': 'I',
        '𝙹': 'J', '𝙺': 'K', '𝙼': 'M', '𝙽': 'N', '𝚀': 'Q', '𝚂': 'S', '𝚄': 'U',
        '𝚅': 'V', '𝚆': 'W', '𝚇': 'X', '𝚈': 'Y', '𝚉': 'Z',
        '𝚊': 'a', '𝚋': 'b', '𝚌': 'c', '𝚍': 'd', '𝚎': 'e', '𝚏': 'f', '𝚐': 'g',
        '𝚑': 'h', '𝚒': 'i', '𝚓': 'j', '𝚔': 'k', '𝚕': 'l', '𝚖': 'm', '𝚗': 'n',
        '𝚘': 'o', '𝚙': 'p', '𝚚': 'q', '𝚛': 'r', '𝚜': 's', '𝚝': 't', '𝚞': 'u',
        '𝚟': 'v', '𝚠': 'w', '𝚡': 'x', '𝚢': 'y', '𝚣': 'z',
        # Sans-serif
        '𝖲': 'S', '𝖢': 'C', '𝖠': 'A', '𝖭': 'N', '𝖣': 'D', '𝖠': 'A', '𝖳': 'T', '𝖤': 'E',
        '𝖥': 'F', '𝖮': 'O', '𝖱': 'R', '𝖴': 'U', '𝖬': 'M',
        '𝗋': 'r', '𝗈': 'o', '𝗅': 'l', '𝖾': 'e',
        # Double-struck
        '𝕊': 'S', 'ℂ': 'C', '𝔸': 'A', 'ℕ': 'N',
    }
    return fancy_map.get(c, ' ')


def parse_mac_portal_simple(text: str, channel: str = "", msg_id: int = 0) -> list[MacPortalEntry]:
    """Parse simple 'portal_url | MAC' format."""
    entries = []
    now = datetime.now().isoformat()
    # Pattern: http://.../c/ | 00:1A:79:XX:XX:XX
    pattern = re.compile(
        r'(https?://[^\s|]+(?:/c)?/?)\s*[|]\s*(00:1A:79:[0-9A-Fa-f]{2}:[0-9A-Fa-f]{2}:[0-9A-Fa-f]{2})'
    )
    for match in pattern.finditer(text):
        portal = match.group(1).rstrip('/')
        mac = match.group(2).upper()
        if not portal.endswith('/c'):
            portal += '/c'
        entries.append(MacPortalEntry(
            portal_url=portal,
            mac=mac,
            source_channel=channel,
            source_message_id=msg_id,
            discovered_at=now,
        ))
    return entries


def parse_mac_portal_formatted(text: str, channel: str = "", msg_id: int = 0) -> list[MacPortalEntry]:
    """Parse formatted MAC portal entries (URL/MAC/EXPIRY blocks)."""
    entries = []
    now = datetime.now().isoformat()

    # Pattern: URL/MAC/EXPIRY blocks
    url_pattern = re.compile(r'URL:\s*(https?://[^\s]+)', re.IGNORECASE)
    mac_pattern = re.compile(r'MAC:\s*(00:1A:79:[0-9A-Fa-f]{2}:[0-9A-Fa-f]{2}:[0-9A-Fa-f]{2})', re.IGNORECASE)
    expiry_pattern = re.compile(r'EXPIRY:\s*(.+?)(?:\n|$)', re.IGNORECASE)

    urls = url_pattern.findall(text)
    macs = mac_pattern.findall(text)
    expiries = expiry_pattern.findall(text)

    for i in range(min(len(urls), len(macs))):
        portal = urls[i].rstrip('/')
        if not portal.endswith('/c'):
            portal += '/c'
        expiry = expiries[i].strip() if i < len(expiries) else ""
        entries.append(MacPortalEntry(
            portal_url=portal,
            mac=macs[i].upper(),
            source_channel=channel,
            source_message_id=msg_id,
            discovered_at=now,
            expiry=expiry,
        ))

    return entries


def parse_mac_portal_fancy(text: str, channel: str = "", msg_id: int = 0) -> list[MacPortalEntry]:
    """Parse fancy formatted portal entries with Unicode box chars.
    Handles both GLOBAL IPTV FORUM and HIT HUNTER formats."""
    entries = []
    now = datetime.now().isoformat()

    # Find all portal+MAC blocks
    # Pattern 1: PORTAL ➩ http://... / MAC ➩ 00:1A:79:...
    blocks = re.split(r'(?:╔[═➤]|╭[─➤]|╔═)', text)
    for block in blocks:
        if '00:1A:79' not in block and '00:1B:79' not in block:
            continue

        portal_match = re.search(r'(?:PORTAL|𝙿𝙾𝚁𝚃𝙰𝙻|🌐\s*[ᴘᴏʀᴛᴀʟ]+|𝐏𝐨𝐫𝐭𝐚𝐥|🅢\s*𝙿𝙾𝚁𝚃𝙰𝙻)[^\S\r\n]*[:➩\s]+(https?://[^\s\r\n]+)', block)
        mac_match = re.search(r'(?:MAC|𝙼𝙰𝙲|🔌\s*[ᴍᴀᴄ]+|🅤\s*𝙼𝙰𝙲|𝐌𝐀𝐂)[^\S\r\n]*[:➩\s]+(00:[0-9A-Fa-f]{2}:[0-9A-Fa-f]{2}:[0-9A-Fa-f]{2}:[0-9A-Fa-f]{2}:[0-9A-Fa-f]{2})', block)
        expiry_match = re.search(r'(?:EXPIRED|𝙴𝚇𝙿𝙸𝚁𝙴𝙳|𝐄𝐱𝐩𝐢𝐫𝐞𝐝|𝐄𝐱𝐩𝐢𝐫𝐚𝐭𝐢𝐨𝐧|📅\s*ᴇxᴘɪʀᴀᴛɪᴏɴ)[^\S\r\n]*[:➩]+\s*(.+?)(?:\n|$)', block)
        timezone_match = re.search(r'(?:TIMEZONE|𝚃𝙸𝙼𝙴𝚉𝙾𝙽𝙴|𝐓𝐢𝐦𝐞𝐳𝐨𝐧𝐞|🕰️\s*ᴛɪᴍᴇᴢᴏɴᴇ)[^\S\r\n]*[:➩]+\s*(.+?)(?:\n|$)', block)
        serial_match = re.search(r'(?:SERIAL|𝚂𝙴𝚁𝙸𝙰𝙻|𝐒𝐞𝐫𝐢𝐚𝐥|💻\s*ꜱɴᴄᴜᴛ|🅖\s*𝚂𝙴𝚁𝙸𝙰𝙻)[^\S\r\n]*[:➩]+\s*([0-9A-Fa-f]+)', block)
        device_id_match = re.search(r'(?:DEVICE\s*ID|𝙳𝙴𝚅𝙸𝙲𝙴\s*𝙸𝙳|🆔\s*ɪᴅ[¹²]*|𝐃𝐞𝐯𝐢𝐜𝐞 𝐈𝐃|🅡\s*𝙳𝙴𝚅𝙸𝙲𝙴\s*𝙸𝙳)[^\S\r\n]*[:➩]+\s*([0-9A-Fa-f]+)', block)
        signature_match = re.search(r'(?:SIGNATURE|✍️\s*ꜱɪɢ)[^\S\r\n]*[:➩]+\s*([0-9A-Fa-f]+)', block, re.IGNORECASE)
        token_match = re.search(r'(?:TOKEN|🎫\s*ᴛᴏᴋᴇɴ)[^\S\r\n]*[:➩]+\s*(\S+)', block, re.IGNORECASE)
        adult_match = re.search(r'(?:ADULT|🅥\s*𝙰𝙳𝚄𝙻𝚃)[^\S\r\n]*[:➩]+\s*(\S+)', block, re.IGNORECASE)
        username_match = re.search(r'(?:USER|𝐔𝐬𝐞𝐫|👥\s*𝚄𝚂𝙴𝚁𝙽𝙰𝙼𝙴|🅤\s*𝚄𝚂𝙴𝚁)[^\S\r\n]*[:➩]+\s*(\S+)', block)
        password_match = re.search(r'(?:PASS|𝐏𝐚𝐬𝐬|🔑\s*𝙿𝙰𝚂𝚂𝚆𝙾𝚁𝙳|🅟\s*𝙿𝙰𝚂𝚂)[^\S\r\n]*[:➩]+\s*(\S+)', block, re.IGNORECASE)

        if portal_match and mac_match:
            portal = portal_match.group(1).rstrip('/')
            if not portal.endswith('/c'):
                portal += '/c'
            expiry = expiry_match.group(1).strip() if expiry_match else ""
            entries.append(MacPortalEntry(
                portal_url=portal,
                mac=mac_match.group(1).upper(),
                source_channel=channel,
                source_message_id=msg_id,
                discovered_at=now,
                expiry=expiry,
                timezone=timezone_match.group(1).strip() if timezone_match else "",
                serial=serial_match.group(1).strip() if serial_match else "",
                device_id=device_id_match.group(1).strip() if device_id_match else "",
                signature=signature_match.group(1) if signature_match else "",
                token=token_match.group(1) if token_match else "",
                adult_pass=adult_match.group(1) if adult_match else "",
                username=username_match.group(1) if username_match else "",
                password=password_match.group(1) if password_match else "",
            ))

    return entries


def parse_xtream_credentials(text: str, channel: str = "", msg_id: int = 0) -> list[XtreamEntry]:
    """Parse Xtream credentials from open bullet / formatted messages."""
    entries = []
    now = datetime.now().isoformat()

    # Look for blocks with host + username + password
    # Pattern: open bullet config blocks
    host_match = re.findall(r'(?:𝙷𝙾𝚂𝚃\s*𝚄𝚁𝙻|𝐇𝐨𝐬𝐭|Server|𝐒𝐞𝐫𝐯𝐞𝐫)[^\S\r\n]*[:➩]+\s*(https?://[^\s\r\n]+)', text)
    username_matches = re.findall(r'(?:𝚄𝚂𝙴𝚁𝙽𝙰𝙼𝙴|𝐔𝐬𝐞𝐫𝐧𝐚𝐦𝐞|𝐔𝐬𝐞𝐫)[^\S\r\n]*[:➩]+\s*(\S+)', text)
    password_matches = re.findall(r'(?:𝙿𝙰𝚂𝚂𝚆𝙾𝚁𝙳|𝐏𝐚𝐬𝐬𝐰𝐨𝐫𝐝|𝐏𝐚𝐬𝐬)[^\S\r\n]*[:➩]+\s*(\S+)', text)

    # Also try simpler "username:password" patterns
    userpass_pattern = re.findall(r'(?:👥\s*𝚄𝚂𝙴𝚁𝙽𝙰𝙼𝙴|𝐔𝐬𝐞𝐫)[^\S\r\n]*[:➩]+\s*(\S+)\s*\n.*?(?:🔑\s*𝙿𝙰𝚂𝚂𝚆𝙾𝚁𝙳|𝐏𝐚𝐬𝐬|𝐏𝐚𝐬𝐬𝐰𝐨𝐫𝐝)[^\S\r\n]*[:➩]+\s*(\S+)', text, re.DOTALL)

    if host_match and username_matches and password_matches:
        servers = []
        for h in host_match:
            h = h.rstrip('/')
            servers.append(h)

        for i in range(min(len(servers), len(username_matches), len(password_matches))):
            server = servers[i]
            username = username_matches[i].strip()
            password = password_matches[i].strip()
            if len(username) > 3 and len(password) > 3:
                entries.append(XtreamEntry(
                    server_url=server,
                    username=username,
                    password=password,
                    source_channel=channel,
                    source_message_id=msg_id,
                    discovered_at=now,
                ))

    return entries


def parse_m3u_links(text: str, channel: str = "", msg_id: int = 0) -> list[StreamUrlEntry]:
    """Parse direct .m3u8 stream URLs."""
    entries = []
    now = datetime.now().isoformat()

    # Find all .m3u8 URLs
    pattern = re.compile(r'(https?://[^\s]+\.m3u8[^\s]*)')
    for match in pattern.finditer(text):
        url = match.group(1).strip().rstrip('.,;:!?)')
        entries.append(StreamUrlEntry(
            url=url,
            source_channel=channel,
            source_message_id=msg_id,
            discovered_at=now,
        ))

    return entries


def parse_m3u_links_with_names(text: str, channel: str = "", msg_id: int = 0) -> list[StreamUrlEntry]:
    """Parse .m3u8 URLs that might have a name/channel before them."""
    entries = []
    now = datetime.now().isoformat()

    # Find name + URL pairs (name on previous line or same line)
    lines = text.split('\n')
    for i, line in enumerate(lines):
        urls = re.findall(r'(https?://[^\s]+\.m3u8[^\s]*)', line)
        for url in urls:
            url = url.strip().rstrip('.,;:!?)')
            # Look backwards for a name
            name = ""
            for j in range(i - 1, max(i - 3, -1), -1):
                prev = lines[j].strip()
                if prev and not prev.startswith('http') and len(prev) > 3 and len(prev) < 100:
                    name = prev
                    break
            entries.append(StreamUrlEntry(
                url=url,
                name=name,
                source_channel=channel,
                source_message_id=msg_id,
                discovered_at=now,
            ))

    return entries


def parse_message(text: str, channel: str = "", msg_id: int = 0) -> ScrapedData:
    """Parse a single Telegram message for all IPTV data types."""
    result = ScrapedData()

    if not text or len(text) < 10:
        return result

    # Skip messages that are just reactions / noise
    skip_patterns = [
        r'^(No need|No like|Need more|Like|Reaction|❤️)',
        r'^[❤️🔥👍👏]+$',
        r'^No\s+(like|reaction|need)',
    ]
    for pat in skip_patterns:
        if re.match(pat, text.strip(), re.IGNORECASE):
            return result

    # Try all parsers
    result.mac_portals.extend(parse_mac_portal_simple(text, channel, msg_id))
    result.mac_portals.extend(parse_mac_portal_formatted(text, channel, msg_id))
    result.mac_portals.extend(parse_mac_portal_fancy(text, channel, msg_id))
    result.xtream_accounts.extend(parse_xtream_credentials(text, channel, msg_id))
    result.stream_urls.extend(parse_m3u_links(text, channel, msg_id))

    logger(f"Parsed message {msg_id}: {len(result.mac_portals)} portals, "
           f"{len(result.xtream_accounts)} xtream, {len(result.stream_urls)} stream URLs")

    return result


# ---------------------------------------------------------------------------
# State persistence
# ---------------------------------------------------------------------------

def load_state() -> dict:
    """Load last-seen message IDs and scraped data."""
    defaults = {"channels": {}, "scraped": None}
    if STATE_FILE.exists():
        try:
            with open(STATE_FILE) as f:
                return json.load(f)
        except (json.JSONDecodeError, OSError):
            pass
    return defaults


def save_state(state: dict) -> None:
    """Save state to disk."""
    with open(STATE_FILE, "w") as f:
        json.dump(state, f, indent=2, default=str)


def load_scraped() -> ScrapedData:
    """Load previously scraped data."""
    if PROVIDERS_OUTPUT.exists():
        try:
            with open(PROVIDERS_OUTPUT) as f:
                data = json.load(f)
            return ScrapedData(
                mac_portals=[MacPortalEntry(**e) for e in data.get("mac_portals", [])],
                xtream_accounts=[XtreamEntry(**e) for e in data.get("xtream_accounts", [])],
                stream_urls=[StreamUrlEntry(**e) for e in data.get("stream_urls", [])],
            )
        except (json.JSONDecodeError, OSError, TypeError) as e:
            logger(f"Error loading scraped data: {e}")
    return ScrapedData()


async def verify_xtream(server: str, username: str, password: str, timeout: float = 10.0) -> bool:
    """Test if an Xtream account actually works by calling player_api.php."""
    import httpx as _httpx
    url = server.rstrip('/') + '/player_api.php'
    try:
        async with _httpx.AsyncClient(timeout=timeout, follow_redirects=True) as client:
            resp = await client.get(url, params={"username": username, "password": password})
            if resp.status_code != 200:
                return False
            data = resp.json()
            if isinstance(data, dict) and data.get("user_info", {}).get("auth", 0) != 0:
                return True
            return False
    except Exception:
        return False


async def verify_mac_portal(portal_url: str, timeout: float = 8.0) -> bool:
    """Test if a MAC portal is actually working by doing a Stalker handshake."""
    import httpx as _httpx
    import random as _random
    mac = "00:1A:79:" + ":".join(f"{_random.randint(0,255):02X}" for _ in range(3))
    try:
        async with _httpx.AsyncClient(timeout=timeout, follow_redirects=True) as client:
            # Test 1: basic portal ping
            resp = await client.get(portal_url)
            if resp.status_code >= 500:
                return False
            # Test 2: try stalker handshake (the real test)
            base = portal_url.rstrip('/')
            if not base.endswith('/c'):
                base += '/c'
            for path in ["/stalker_portal/server/load.php", "/portal/server/load.php"]:
                try:
                    hresp = await client.get(base + path, params={
                        "type": "stb", "action": "handshake",
                        "token": "", "JsHttpRequest": "1-xml",
                        "mac": mac,
                    }, timeout=timeout)
                    if hresp.status_code == 200:
                        try:
                            data = hresp.json()
                            if isinstance(data, dict) and "js" in data:
                                return True  # valid handshake response
                        except Exception:
                            pass
                    # 403 = portal exists but MAC is bad (still alive)
                    if hresp.status_code == 403:
                        return True
                except Exception:
                    continue
            # Portal URL responded but handshake failed = likely dead
            return False
    except Exception:
        return False


async def verify_stream_url(url: str, timeout: float = 10.0) -> bool:
    """Test if a stream URL returns valid content (check for m3u8 header)."""
    import httpx as _httpx
    try:
        async with _httpx.AsyncClient(timeout=timeout, follow_redirects=True) as client:
            resp = await client.get(url, headers={"User-Agent": "VLC/3.0"})
            if resp.status_code != 200:
                return False
            # Check if response looks like a valid playlist
            body = resp.text[:500].lower()
            if '#extm3u' in body or '#EXTINF' in body or '.ts' in body:
                return True
            return False
    except Exception:
        return False


def save_scraped(data: ScrapedData) -> None:
    """Save scraped data to JSON and auto-generate ProxyStream provider YAML."""
    now = datetime.now().isoformat()
    output = {
        "mac_portals": [asdict(e) for e in data.mac_portals],
        "xtream_accounts": [asdict(e) for e in data.xtream_accounts],
        "stream_urls": [asdict(e) for e in data.stream_urls],
        "last_updated": now,
    }
    with open(PROVIDERS_OUTPUT, "w") as f:
        json.dump(output, f, indent=2, default=str)
    logger(f"Saved {len(data.mac_portals)} portals, {len(data.xtream_accounts)} "
           f"xtream, {len(data.stream_urls)} URLs to {PROVIDERS_OUTPUT}")

    # --- Auto-generate ProxyStream provider YAML ---
    # This writes directly to config/providers_scraped.yaml so the
    # ProxyStream registry picks it up automatically. No manual steps needed.
    _write_providers_yaml(data)


def _write_providers_yaml(data: ScrapedData) -> None:
    """Write scraped Xtream accounts and MAC portals as ProxyStream provider config."""
    try:
        import yaml
    except ImportError:
        logger("yaml not available — install with: pip install pyyaml")
        return

    # Path: project_root/config/providers_scraped.yaml
    project_root = Path(__file__).resolve().parent.parent
    scraped_yaml_path = project_root / "config" / "providers_scraped.yaml"

    providers_list = []

    # 1. Xtream accounts → xtream-type providers
    for entry in data.xtream_accounts:
        providers_list.append({
            "id": entry.provider_id(),
            "name": f"TG-{entry.username}",
            "enabled": True,
            "type": "xtream",
            "priority": 100,
            "weight": 1,
            "server": entry.server_url.rstrip('/'),
            "username": entry.username,
            "password": entry.password,
        })

    # 2. MAC portals → stalker-type providers (portal + MAC)
    for entry in data.mac_portals:
        providers_list.append({
            "id": entry.provider_id(),
            "name": f"TG-MAC-{entry.mac[-8:]}",
            "enabled": True,
            "type": "stalker",
            "priority": 100,
            "weight": 1,
            "portal_url": entry.portal_url,
            "mac": entry.mac,
            "timezone": entry.timezone or "Europe/London",
            "serial_number": entry.serial or "",
            "device_id": entry.device_id or "",
            "signature": entry.signature or "",
            "token": entry.token or "",
            "adult_password": entry.adult_pass or "",
        })

    # 3. Stream URLs → m3u-type providers (grouped by domain)
    domain_groups: dict[str, list[str]] = {}
    for entry in data.stream_urls:
        from urllib.parse import urlparse
        try:
            domain = urlparse(entry.url).netloc.replace(".", "_")
            if domain not in domain_groups:
                domain_groups[domain] = []
            domain_groups[domain].append(entry.url)
        except Exception:
            continue

    for domain, urls in domain_groups.items():
        max_urls = list(set(urls))[:20]  # max 20 URLs per domain
        m3u_content = "#EXTM3U\n"
        for i, url in enumerate(max_urls):
            m3u_content += f"#EXTINF:-1,Stream {i+1}\n{url}\n"

        # Write m3u file
        m3u_path = project_root / "data" / f"scraped_{domain}.m3u"
        try:
            m3u_path.parent.mkdir(parents=True, exist_ok=True)
            with open(m3u_path, "w") as f:
                f.write(m3u_content)
        except Exception as e:
            logger(f"Failed to write M3U file: {e}")
            continue

        providers_list.append({
            "id": f"tg_m3u_{domain[:32]}",
            "name": f"TG-{domain[:20]}",
            "enabled": True,
            "type": "m3u",
            "priority": 100,
            "weight": 1,
            "url": m3u_path.as_posix(),
        })

    if not providers_list:
        return

    # Write the YAML file
    yaml_data = {"providers": providers_list}
    try:
        with open(scraped_yaml_path, "w") as f:
            yaml.safe_dump(yaml_data, f, default_flow_style=False, sort_keys=False, allow_unicode=True)
        logger(f"Auto-wrote {len(providers_list)} scraped providers to {scraped_yaml_path}")
    except Exception as e:
        logger(f"Failed to write scraped YAML: {e}")


# ---------------------------------------------------------------------------
# Telegram client
# ---------------------------------------------------------------------------

async def get_telegram_client():
    """Create and authenticate a Telethon client."""
    from telethon import TelegramClient

    if not API_ID or not API_HASH:
        print("ERROR: Set TELEGRAM_API_ID and TELEGRAM_API_HASH environment variables.")
        print("Get them from https://my.telegram.org/apps")
        sys.exit(1)

    session_file = str(DATA_DIR / "scraper_session")
    client = TelegramClient(session_file, API_ID, API_HASH)

    await client.start(phone=PHONE)
    me = await client.get_me()
    username = me.username or me.first_name or str(me.id)
    print(f"✓ Logged in as {username}")
    return client


async def fetch_messages(client, channel_id: int, last_id: int = 0, limit: int = 50):
    """Fetch recent messages from a channel."""
    from telethon import errors

    try:
        entity = await client.get_entity(channel_id)
        messages = []
        async for msg in client.iter_messages(entity, limit=limit):
            if msg.id <= last_id:
                break
            if msg.text:
                messages.append(msg)
        return list(reversed(messages))  # oldest first
    except errors.ChannelPrivateError:
        logger(f"Channel {channel_id} is private — can't access")
        return []
    except ValueError as e:
        logger(f"Channel {channel_id} not found: {e}")
        return []
    except Exception as e:
        logger(f"Error fetching from {channel_id}: {e}")
        return []


def logger(msg: str) -> None:
    """Simple timestamped logger."""
    ts = datetime.now().strftime("%H:%M:%S")
    print(f"[{ts}] {msg}", flush=True)


# ---------------------------------------------------------------------------
# Main loop
# ---------------------------------------------------------------------------

async def main():
    print("=" * 60)
    print("  ProxyStream Telegram IPTV Scraper")
    print("=" * 60)
    print(f"  Channel 1: {CHANNEL_1}")
    print(f"  Channel 2: {CHANNEL_2}")
    print(f"  Poll interval: {POLL_INTERVAL}s")
    print(f"  Data directory: {DATA_DIR}")
    print("=" * 60)
    print()

    state = load_state()
    channels_state = state.get("channels", {})
    scraped = load_scraped()

    logger(f"Loaded {len(scraped.mac_portals)} existing portals, "
           f"{len(scraped.xtream_accounts)} xtream, {len(scraped.stream_urls)} URLs")

    client = await get_telegram_client()

    channel_ids = [CHANNEL_1, CHANNEL_2]
    channel_names = {
        str(CHANNEL_1): "LIVE IPTV FREE",
        str(CHANNEL_2): "GLOBAL IPTV FORUM",
    }

    first_run = True

    while True:
        total_new = 0

        for cid in channel_ids:
            cid_str = str(cid)
            last_id = channels_state.get(cid_str, 0)
            channel_name = channel_names.get(cid_str, f"Channel {cid}")

            messages = await fetch_messages(client, cid, last_id=last_id)

            if not messages:
                logger(f"{channel_name}: no new messages")
                continue

            logger(f"{channel_name}: {len(messages)} new message(s)")

            for msg in messages:
                result = parse_message(msg.text, channel=channel_name, msg_id=msg.id)
                scraped.merge(result)
                total_new += len(result.mac_portals) + len(result.xtream_accounts) + len(result.stream_urls)

                # Print new findings
                for portal in result.mac_portals:
                    print(f"  › PORTAL {portal.portal_url} | MAC {portal.mac}"
                          + (f" | exp:{portal.expiry}" if portal.expiry else ""))
                for xtream in result.xtream_accounts:
                    print(f"  › XTREAM {xtream.server_url} | {xtream.username}:{xtream.password}")
                for url in result.stream_urls:
                    print(f"  › STREAM {url.url}")

                # Update last seen ID
                if msg.id > channels_state.get(cid_str, 0):
                    channels_state[cid_str] = msg.id

        if total_new > 0:
            logger(f"Total new items: {total_new}")
            scraped.last_updated = datetime.now().isoformat()

            # --- Verify scraped providers before saving ---
            # Test a sample of new providers to see if they actually work.
            # Only dead ones from the new batch are removed; existing ones
            # that were previously verified are kept.
            logger("Verifying new providers...")

            # Verify Xtream accounts (test all new ones in parallel)
            newly_xtream = [e for e in scraped.xtream_accounts]
            if newly_xtream:
                xtream_results = await asyncio.gather(*[
                    verify_xtream(e.server_url, e.username, e.password)
                    for e in newly_xtream
                ], return_exceptions=True)
                dead_xtream = 0
                for entry, ok in zip(newly_xtream, xtream_results):
                    if not ok:
                        scraped.xtream_accounts = [
                            e for e in scraped.xtream_accounts
                            if e.provider_id() != entry.provider_id()
                        ]
                        dead_xtream += 1
                if dead_xtream:
                    logger(f"Removed {dead_xtream} dead Xtream accounts")

            # Verify MAC portals (sample test — test up to 10)
            if scraped.mac_portals:
                to_test = list(set(
                    p.portal_url for p in scraped.mac_portals
                ))[:10]  # unique portal URLs
                portal_results = await asyncio.gather(*[
                    verify_mac_portal(url) for url in to_test
                ], return_exceptions=True)
                dead_portals = 0
                for url, ok in zip(to_test, portal_results):
                    if not ok:
                        count_before = len(scraped.mac_portals)
                        scraped.mac_portals = [
                            p for p in scraped.mac_portals
                            if p.portal_url != url
                        ]
                        dead_portals += count_before - len(scraped.mac_portals)
                logger(f"Portals: {len(to_test) - dead_portals}/{len(to_test)} alive")

            # Verify stream URLs (sample test — test first 5)
            if scraped.stream_urls:
                to_test = scraped.stream_urls[:5]
                stream_results = await asyncio.gather(*[
                    verify_stream_url(e.url) for e in to_test
                ], return_exceptions=True)
                alive = sum(1 for r in stream_results if r)
                logger(f"Streams: {alive}/{len(to_test)} alive (sampled)")

            save_scraped(scraped)

        # Save state
        state["channels"] = channels_state
        save_state(state)

        if first_run:
            logger(f"Initial scan complete. Now polling every {POLL_INTERVAL}s...")
            first_run = False

        await asyncio.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nStopped by user")
        sys.exit(0)
    except ImportError as e:
        print(f"\nERROR: Missing dependency: {e}")
        print("Install with: pip install telethon")
        sys.exit(1)
