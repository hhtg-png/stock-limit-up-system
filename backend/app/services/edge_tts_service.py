"""Neural TTS audio cache backed by the edge-tts package."""
import asyncio
import hashlib
import os
import re
import time
from pathlib import Path
from typing import Dict, Optional

try:
    import edge_tts
except ImportError:  # pragma: no cover - exercised only when dependency is missing in runtime
    edge_tts = None


class EdgeTtsService:
    def __init__(
        self,
        *,
        cache_dir: Optional[Path] = None,
        voice: str = "zh-CN-XiaoyiNeural",
        rate: str = "+18%",
        volume: str = "+0%",
        pitch: str = "+0Hz",
        max_text_length: int = 180,
        timeout_seconds: float = 4.0,
        max_concurrent_synthesis: int = 2,
        max_cache_age_days: int = 7,
        max_cache_bytes: int = 500 * 1024 * 1024,
        prune_interval_seconds: int = 3600,
    ):
        self.cache_dir = Path(cache_dir or "data/tts-cache")
        self.voice = voice
        self.rate = rate
        self.volume = volume
        self.pitch = pitch
        self.max_text_length = max_text_length
        self.timeout_seconds = timeout_seconds
        self.max_cache_age_days = max(1, max_cache_age_days)
        self.max_cache_bytes = max(10 * 1024 * 1024, max_cache_bytes)
        self.prune_interval_seconds = max(60, prune_interval_seconds)
        self._last_prune_ts: float = 0.0
        self._locks: Dict[str, asyncio.Lock] = {}
        self._synthesis_semaphore = asyncio.Semaphore(max(1, max_concurrent_synthesis))

    async def synthesize_to_file(self, text: str, *, voice: Optional[str] = None) -> Path:
        clean_text = self._normalize_text(text)
        if not clean_text:
            raise ValueError("text is required")

        voice_name = (voice or self.voice).strip() or self.voice
        cache_key = self._cache_key(clean_text, voice_name)
        target_path = self.cache_dir / f"{cache_key}.mp3"
        if self._is_valid_audio_file(target_path):
            return target_path

        lock = self._locks.setdefault(cache_key, asyncio.Lock())
        async with lock:
            if self._is_valid_audio_file(target_path):
                return target_path

            if edge_tts is None:
                raise RuntimeError("edge-tts is not installed")

            self.cache_dir.mkdir(parents=True, exist_ok=True)
            tmp_path = target_path.with_suffix(".tmp")
            try:
                communicate = edge_tts.Communicate(
                    clean_text,
                    voice=voice_name,
                    rate=self.rate,
                    volume=self.volume,
                    pitch=self.pitch,
                )
                try:
                    await asyncio.wait_for(
                        self._save_with_synthesis_limit(communicate, tmp_path),
                        timeout=self.timeout_seconds,
                    )
                except asyncio.TimeoutError as exc:
                    raise RuntimeError(
                        f"edge-tts timed out after {self.timeout_seconds:g}s"
                    ) from exc
                except Exception as exc:
                    raise RuntimeError(f"edge-tts synthesis failed: {exc}") from exc
                if not self._is_valid_audio_file(tmp_path):
                    raise RuntimeError("edge-tts returned empty audio")
                tmp_path.replace(target_path)
            finally:
                if tmp_path.exists():
                    tmp_path.unlink(missing_ok=True)

        self._maybe_schedule_prune()
        return target_path

    def _maybe_schedule_prune(self) -> None:
        now_ts = time.monotonic()
        if (now_ts - self._last_prune_ts) < self.prune_interval_seconds:
            return
        self._last_prune_ts = now_ts
        if len(self._locks) > 512:
            self._locks = {k: v for k, v in self._locks.items() if v.locked()}
        try:
            loop = asyncio.get_running_loop()
            loop.create_task(asyncio.to_thread(self.prune_cache))
        except RuntimeError:
            self.prune_cache()

    def prune_cache(self) -> Dict[str, int]:
        """Evict expired (> max_cache_age_days) and over-quota (> max_cache_bytes) TTS cache files."""
        removed_files = 0
        freed_bytes = 0
        if not self.cache_dir.exists():
            return {"removed_files": 0, "freed_bytes": 0}

        now_wall = time.time()
        age_cutoff = now_wall - self.max_cache_age_days * 86400
        tmp_cutoff = now_wall - 3600
        survivors = []
        total_bytes = 0

        try:
            with os.scandir(self.cache_dir) as it:
                for entry in it:
                    if not entry.is_file():
                        continue
                    try:
                        st = entry.stat()
                    except OSError:
                        continue
                    name = entry.name
                    if name.endswith(".tmp") and st.st_mtime < tmp_cutoff:
                        try:
                            os.unlink(entry.path)
                            removed_files += 1
                            freed_bytes += st.st_size
                        except OSError:
                            pass
                        continue
                    if not name.endswith(".mp3"):
                        continue
                    if st.st_mtime < age_cutoff:
                        try:
                            os.unlink(entry.path)
                            removed_files += 1
                            freed_bytes += st.st_size
                        except OSError:
                            pass
                    else:
                        survivors.append((st.st_mtime, st.st_size, entry.path))
                        total_bytes += st.st_size
        except OSError:
            return {"removed_files": removed_files, "freed_bytes": freed_bytes}

        if total_bytes > self.max_cache_bytes:
            survivors.sort(key=lambda item: item[0])
            for _mtime, size, path in survivors:
                if total_bytes <= self.max_cache_bytes:
                    break
                try:
                    os.unlink(path)
                    total_bytes -= size
                    removed_files += 1
                    freed_bytes += size
                except OSError:
                    pass

        return {"removed_files": removed_files, "freed_bytes": freed_bytes}

    async def _save_with_synthesis_limit(self, communicate, tmp_path: Path) -> None:
        async with self._synthesis_semaphore:
            await communicate.save(str(tmp_path))

    def _normalize_text(self, text: str) -> str:
        return re.sub(r"\s+", " ", str(text or "")).strip()[: self.max_text_length]

    def _cache_key(self, text: str, voice: str) -> str:
        raw = f"{voice}|{self.rate}|{self.volume}|{self.pitch}|{text}"
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()

    @staticmethod
    def _is_valid_audio_file(path: Path) -> bool:
        try:
            return path.exists() and path.stat().st_size > 0
        except OSError:
            return False


edge_tts_service = EdgeTtsService()
