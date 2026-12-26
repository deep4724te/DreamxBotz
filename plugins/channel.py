import re
import logging
import asyncio
import aiohttp
import html
import urllib.parse
from datetime import datetime
from collections import defaultdict
from typing import Optional

from pyrogram import Client, filters, enums
from pyrogram.types import InlineKeyboardMarkup, InlineKeyboardButton, InputMediaPhoto
from pyrogram.errors import MessageIdInvalid, MessageNotModified, FloodWait
from pymongo.errors import DuplicateKeyError

# Plugin & Database Imports
from plugins.Dreamxfutures.Imdbposter import get_movie_detailsx, get_movie_details
from database.users_chats_db import db
from database.ia_filterdb import save_file
from info import (
    CHANNELS, MOVIE_UPDATE_CHANNEL, BAD_WORDS, LANDSCAPE_POSTER, TMDB_POSTER
)

logger = logging.getLogger(__name__)

SESSION: Optional[aiohttp.ClientSession] = None

async def get_session() -> aiohttp.ClientSession:
    global SESSION
    if SESSION is None or SESSION.closed:
        SESSION = aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=50))
    return SESSION

POSTED_MOVIES = set()
MAX_CACHE_SIZE = 500
locks = defaultdict(asyncio.Lock)

# ============ API CONFIGURATIONS ============
SPIDY_API_KEY = "spidy_1wtzdn9wplo"
SPIDY_API_URL = "https://poster-api.ispidy.com/v1/fetch"

FANART_API_KEY = "cfa9dc054d221b8d107f8411cd20b13f"
FANART_API_URL = "https://webservice.fanart.tv/v3/movies"

OPENPOSTERDB_API_KEY = "t0-free-rpdb"
OPENPOSTERDB_API_URL = "https://openposterdb.com"

# ============ IGNORED WORDS ============
IGNORE_WORDS = {
    "rarbg", "dub", "sample", "mkv", "aac", "combined", "mp4", "avi",
    "action", "adventure", "animation", "biography", "comedy", "crime", 
    "documentary", "drama", "fantasy", "film-noir", "history", 
    "horror", "music", "musical", "mystery", "romance", "sci-fi", "sport", 
    "thriller", "war", "western", "hdcam", "hdtc", "camrip", "ts", "tc", 
    "telesync", "dvdscr", "dvdrip", "predvd", "webrip", "web-dl", "tvrip", 
    "hdtv", "web dl", "webdl", "bluray", "brrip", "bdrip", "360p", "480p", 
    "720p", "1080p", "2160p", "4k", "1440p", "540p", "240p", "140p", "hevc", 
    "hdrip", "hin", "hindi", "tam", "tamil", "kan", "kannada", "tel", "telugu", 
    "mal", "malayalam", "eng", "english", "pun", "punjabi", "ben", "bengali", 
    "mar", "marathi", "guj", "gujarati", "urd", "urdu", "kor", "korean", "jpn", 
    "japanese", "nf", "netflix", "sonyliv", "sony", "sliv", "amzn", "prime", 
    "primevideo", "hotstar", "zee5", "jio", "jiohotstar", "jhs", "aha", "hbo", "paramount", 
    "apple", "hoichoi", "sunnxt", "viki", "x264", "x265", "avc", "dd5", "dovi", "hdr",
    "10bit", "10-bit", "8bit", "8-bit",
    "subtitle", "subtitles", "srt", "subs", "dual", "multi", "audio"
} | BAD_WORDS

# ============ LANGUAGE MAPPINGS ============
TMDB_LANG_MAP = {
    "hi": "Hindi", "ta": "Tamil", "te": "Telugu", "ml": "Malayalam",
    "kn": "Kannada", "en": "English", "bn": "Bengali", "mr": "Marathi",
    "gu": "Gujarati", "pa": "Punjabi", "ur": "Urdu", "ko": "Korean",
    "ja": "Japanese", "es": "Spanish", "fr": "French", "de": "German",
    "zh": "Chinese", "ru": "Russian", "it": "Italian", "pt": "Portuguese",
    "ara": "Arabic", "nl": "Dutch", "sv": "Swedish", "pl": "Polish",
    "vi": "Vietnamese", "th": "Thai", "id": "Indonesian", "ms": "Malay",
    "tr": "Turkish", "el": "Greek", "he": "Hebrew", "cs": "Czech",
    "da": "Danish", "fi": "Finnish", "hu": "Hungarian", "no": "Norwegian",
    "ro": "Romanian", "sk": "Slovak", "sl": "Slovenian", "hr": "Croatian",
}

CAPTION_LANGUAGES = {
    "hin": "Hindi", "hindi": "Hindi", "tam": "Tamil", "tamil": "Tamil",
    "kan": "Kannada", "kannada": "Kannada", "tel": "Telugu", "telugu": "Telugu",
    "mal": "Malayalam", "malayalam": "Malayalam", "eng": "English", "english": "English",
    "pun": "Punjabi", "punjabi": "Punjabi", "ben": "Bengali", "bengali": "Bengali",
    "mar": "Marathi", "marathi": "Marathi", "guj": "Gujarati", "gujarati": "Gujarati",
    "urd": "Urdu", "urdu": "Urdu", "kor": "Korean", "korean": "Korean",
    "jpn": "Japanese", "japanese": "Japanese",
    "spa": "Spanish", "spanish": "Spanish",
    "fre": "French", "french": "French",
    "ger": "German", "german": "German",
    "chi": "Chinese", "chinese": "Chinese",
    "rus": "Russian", "russian": "Russian",
    "ita": "Italian", "italian": "Italian",
    "por": "Portuguese", "portuguese": "Portuguese",
}

OTT_PLATFORMS = {
    "nf": "Netflix", "netflix": "Netflix",
    "sonyliv": "SonyLiv", "sony": "SonyLiv", "sliv": "SonyLiv",
    "amzn": "Amazon Prime Video", "prime": "Amazon Prime Video", "primevideo": "Amazon Prime Video",
    "hotstar": "Disney+ Hotstar", "zee5": "Zee5", "jio": "JioHotstar", "jhs": "JioHotstar",
    "aha": "Aha", "hbo": "HBO Max", "paramount": "Paramount+", "apple": "Apple TV+", 
    "hoichoi": "Hoichoi", "sunnxt": "Sun NXT", "viki": "Viki"
}

# ============ PATTERNS ============
CLEAN_PATTERN = re.compile(r'@[^ \n\r\t\.,:;!?()\[\]{}<>\\/"\'=_%]+|\bwww\.[^\s\]\)]+|\([\@^]+\)|\[[\@^]+\]')
NORMALIZE_PATTERN = re.compile(r"[._\-\+]+|[()\[\]{}:;'–!,.?]")
QUALITY_PATTERN = re.compile(
    r"\b(?:HDCam|HDTC|CamRip|TS|TC|TeleSync|DVDScr|DVDRip|PreDVD|"
    r"WEBRip|WEB-DL|TVRip|HDTV|WEB DL|WebDl|BluRay|BRRip|BDRip|"
    r"360p|480p|720p|1080p|2160p|4K|1440p|540p|240p|140p|HEVC|HDRip|x264|x265|10bit|10-bit|8bit)\b", 
    re.IGNORECASE
)
YEAR_PATTERN = re.compile(r"(?<![A-Za-z0-9])(19\d{2}|20\d{2})(?![A-Za-z0-9])")
EPISODE_CLEAN_PATTERN = re.compile(
    r'\b(S\d{1,2}E\d{1,3}|S\d{1,2}|E\d{1,3}|Ep\d{1,3}|Episode\s*\d{1,3}|Season\s*\d{1,2}|Part\s*\d{1,2}|\d{1,2}\s*-\s*\d{1,2}|\d{1,3}\s*to\s*\d{1,3})\b', 
    re.IGNORECASE
)

MEDIA_FILTER = filters.document | filters.video | filters.audio

# ============ POSTER SOURCES (ONLY LANDSCAPE) ============

async def fetch_cinemeta_ai_poster(query: str, is_series: bool = False, year: Optional[str] = None) -> Optional[str]:
    try:
        session = await get_session()
        m_type = "series" if is_series else "movie"
        encoded_query = urllib.parse.quote(query)
        search_url = f"https://v3-cinemeta.strem.io/catalog/{m_type}/top/search={encoded_query}.json"
        async with session.get(search_url, timeout=10) as resp:
            if resp.status == 200:
                data = await resp.json()
                metas = data.get("metas", [])
                if not metas:
                    return None
                
                query_lower = query.lower().strip()
                best_match = None

                # 1. ਨਾਮ ਅਤੇ ਸਾਲ ਦੋਵੇਂ ਮੈਚ ਕਰੋ
                for meta in metas:
                    m_name = meta.get("name", "").lower().strip()
                    m_year = str(meta.get("year", ""))
                    if m_name == query_lower and (not year or str(year) in m_year):
                        best_match = meta
                        break
                
                # 2. ਜੇ ਸਾਲ ਨਾ ਮਿਲੇ ਤਾਂ ਸਿਰਫ਼ ਪੂਰਾ ਨਾਮ ਮੈਚ ਕਰੋ
                if not best_match and not year:
                    for meta in metas:
                        if meta.get("name", "").lower().strip() == query_lower:
                            best_match = meta
                            break

                if best_match:
                    background = best_match.get("background")
                    if background and any(x in background for x in ["images.metahub.space", "tmdb", "themoviedb"]):
                        return background
    except Exception as e:
        logger.error(f"Cinemeta AI Metadata Error: {e}")
    return None

async def fetch_fanart_landscape_poster(tmdb_id: str) -> Optional[str]:
    if not tmdb_id:
        return None
    try:
        session = await get_session()
        url = f"{FANART_API_URL}/{tmdb_id}?api_key={FANART_API_KEY}"
        async with session.get(url, timeout=10) as resp:
            if resp.status == 200:
                data = await resp.json()
                backgrounds = data.get("moviebackground", [])
                if backgrounds and isinstance(backgrounds, list):
                    best = max(backgrounds, key=lambda x: int(x.get("likes", 0)))
                    landscape_url = best.get("url")
                    if landscape_url and landscape_url.startswith(('http://', 'https://')):
                        logger.info(f"✅ Fanart.tv: Found landscape (likes: {best.get('likes')}) for TMDB ID {tmdb_id}")
                        return landscape_url
    except Exception as e:
        logger.error(f"❌ Fanart.tv error: {e}")
    return None

async def fetch_openposterdb_landscape(tmdb_id: str) -> Optional[str]:
    if not tmdb_id:
        return None
    try:
        session = await get_session()
        url = f"{OPENPOSTERDB_API_URL}/t0-free-rpdb/tmdb/backdrop-default/{tmdb_id}.jpg"
        async with session.get(url, timeout=10) as resp:
            if resp.status == 200:
                logger.info(f"✅ OpenPosterDB: Found backdrop for TMDB ID {tmdb_id}")
                return url
    except Exception as e:
        logger.error(f"❌ OpenPosterDB error: {e}")
    return None

async def fetch_spidy_landscape_poster(query: str, is_series: bool = False, year: Optional[str] = None) -> Optional[str]:
    try:
        session = await get_session()
        clean_query = re.sub(
            r'\b(S\d{1,2}E\d{1,3}|S\d{1,2}|E\d{1,3}|Season\s*\d{1,2}|Episode\s*\d{1,3}|Part\s*\d{1,2}|\d{1,2}\s*-\s*\d{1,2}|\d{1,3}\s*to\s*\d{1,3})\b', 
            '', query, flags=re.IGNORECASE
        )
        clean_query = re.sub(r'\s+', ' ', clean_query).strip()
        
        logger.info(f"🔍 Spidy query: '{clean_query}' (year={year})")
        params = {"api_key": SPIDY_API_KEY, "title": clean_query}
        if year and year != "N/A":
            params["year"] = str(year)
        
        async with session.get(SPIDY_API_URL, params=params, timeout=15) as resp:
            if resp.status == 200:
                data = await resp.json()
                results = data.get("results", [])
                if not results:
