"""
ETL Tren Popularitas Harian Film Indonesia
Sumber  : TMDB API (non-OLTP)  ->  Transform (pandas)  ->  Load ke SQLite (star schema)
Jalankan: python etl_script.py   (butuh environment variable TMDB_API_KEY)
"""
import os
import sqlite3
import time
from datetime import datetime, timezone, timedelta

import pandas as pd
import requests

# ============ KONFIGURASI ============
API_KEY = os.environ.get("TMDB_API_KEY")
DB_PATH = os.environ.get("DB_PATH", "warehouse.db")
BASE_URL = "https://api.themoviedb.org/3"
PAGES_PER_QUERY = 5          # 1 halaman = 20 film
WIB = timezone(timedelta(hours=7))
NAMA_HARI = ["Senin", "Selasa", "Rabu", "Kamis", "Jumat", "Sabtu", "Minggu"]
NAMA_BULAN = ["Januari", "Februari", "Maret", "April", "Mei", "Juni", "Juli",
              "Agustus", "September", "Oktober", "November", "Desember"]
NAMA_BAHASA = {"id": "Indonesia", "en": "Inggris", "ms": "Melayu", "jv": "Jawa",
               "su": "Sunda", "zh": "Mandarin", "ja": "Jepang", "ko": "Korea",
               "ar": "Arab", "nl": "Belanda", "hi": "Hindi"}

# ============ SKEMA STAR SCHEMA ============
SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS dim_waktu (
    time_id     INTEGER PRIMARY KEY,      -- format YYYYMMDD
    tanggal     TEXT UNIQUE NOT NULL,     -- format YYYY-MM-DD
    hari_ke     INTEGER,                  -- 1=Senin ... 7=Minggu
    nama_hari   TEXT,
    minggu_ke   INTEGER,                  -- minggu ISO
    bulan       INTEGER,
    nama_bulan  TEXT,
    tahun       INTEGER,
    is_weekend  INTEGER                   -- 1 = Sabtu/Minggu
);

CREATE TABLE IF NOT EXISTS dim_film (
    film_key      INTEGER PRIMARY KEY AUTOINCREMENT,
    tmdb_id       INTEGER UNIQUE NOT NULL,
    judul         TEXT,
    judul_asli    TEXT,
    tanggal_rilis TEXT,
    tahun_rilis   INTEGER,
    bulan_rilis   INTEGER,
    musim_rilis   TEXT                    -- Libur Sekolah / Reguler
);

CREATE TABLE IF NOT EXISTS dim_genre (
    genre_id   INTEGER PRIMARY KEY,       -- id genre dari TMDB
    nama_genre TEXT
);

CREATE TABLE IF NOT EXISTS dim_bahasa (
    bahasa_id    INTEGER PRIMARY KEY AUTOINCREMENT,
    kode_bahasa  TEXT UNIQUE NOT NULL,
    nama_bahasa  TEXT
);

CREATE TABLE IF NOT EXISTS bridge_film_genre (
    film_key INTEGER NOT NULL,
    genre_id INTEGER NOT NULL,
    PRIMARY KEY (film_key, genre_id),
    FOREIGN KEY (film_key) REFERENCES dim_film(film_key),
    FOREIGN KEY (genre_id) REFERENCES dim_genre(genre_id)
);

CREATE TABLE IF NOT EXISTS fact_popularitas_film (
    fact_id          INTEGER PRIMARY KEY AUTOINCREMENT,
    time_id          INTEGER NOT NULL,
    film_key         INTEGER NOT NULL,
    bahasa_id        INTEGER,
    popularity       REAL,
    vote_average     REAL,
    vote_count       INTEGER,
    rank_popularitas INTEGER,
    UNIQUE (time_id, film_key),           -- cegah data ganda jika workflow jalan 2x sehari
    FOREIGN KEY (time_id)   REFERENCES dim_waktu(time_id),
    FOREIGN KEY (film_key)  REFERENCES dim_film(film_key),
    FOREIGN KEY (bahasa_id) REFERENCES dim_bahasa(bahasa_id)
);
"""


# ============ EXTRACT ============
def tmdb_get(path, **params):
    if not API_KEY:
        raise RuntimeError("TMDB_API_KEY belum diset (lihat tutorial langkah API key).")
    params["api_key"] = API_KEY
    resp = None
    for percobaan in range(1, 4):
        try:
            resp = requests.get(f"{BASE_URL}{path}", params=params, timeout=30)
            if resp.status_code == 200:
                return resp.json()
            print(f"  percobaan {percobaan}: status {resp.status_code}")
        except requests.RequestException as e:
            print(f"  percobaan {percobaan}: error {e}")
        time.sleep(2 * percobaan)
    status = resp.status_code if resp is not None else "tanpa respons"
    raise RuntimeError(f"Gagal memanggil {path} ({status})")


def extract_genres():
    data = tmdb_get("/genre/movie/list", language="id-ID")
    return [(g["id"], g["name"]) for g in data["genres"]]


def extract_movies():
    """Gabungan film berbahasa Indonesia DAN film berasal dari negara Indonesia."""
    kriteria = [{"with_original_language": "id"}, {"with_origin_country": "ID"}]
    baris = []
    for extra in kriteria:
        for page in range(1, PAGES_PER_QUERY + 1):
            data = tmdb_get("/discover/movie", sort_by="popularity.desc",
                            language="id-ID", include_adult="false", page=page, **extra)
            baris.extend(data.get("results", []))
            if page >= data.get("total_pages", 1):
                break
    df = pd.DataFrame(baris)
    print(f"[EXTRACT] {len(df)} baris mentah dari TMDB")
    return df


# ============ TRANSFORM ============
def transform(df):
    kolom = ["id", "title", "original_title", "original_language", "release_date",
             "popularity", "vote_average", "vote_count", "genre_ids"]
    df = df.reindex(columns=kolom)
    df = df.dropna(subset=["id"]).drop_duplicates("id").copy()
    for k in ["popularity", "vote_average", "vote_count"]:
        df[k] = pd.to_numeric(df[k], errors="coerce").fillna(0)
    df = df.sort_values("popularity", ascending=False).reset_index(drop=True)
    df["rank_popularitas"] = df.index + 1
    df["release_date"] = df["release_date"].fillna("")
    tgl = pd.to_datetime(df["release_date"], errors="coerce")
    df["tahun_rilis"] = tgl.dt.year
    df["bulan_rilis"] = tgl.dt.month

    def musim(b):
        if pd.isna(b):
            return "Tidak diketahui"
        return "Libur Sekolah" if int(b) in (6, 7, 12) else "Reguler"

    df["musim_rilis"] = df["bulan_rilis"].apply(musim)
    df["original_language"] = df["original_language"].fillna("xx")
    df["genre_ids"] = df["genre_ids"].apply(lambda x: x if isinstance(x, list) else [])
    print(f"[TRANSFORM] {len(df)} film unik siap dimuat")
    return df


def _int(x):
    return None if pd.isna(x) else int(x)


# ============ LOAD ============
def load(conn, df, genres, tanggal):
    conn.executescript(SCHEMA_SQL)
    cur = conn.cursor()

    # dim_waktu
    iso = tanggal.isocalendar()
    time_id = int(tanggal.strftime("%Y%m%d"))
    cur.execute(
        "INSERT OR IGNORE INTO dim_waktu VALUES (?,?,?,?,?,?,?,?,?)",
        (time_id, tanggal.isoformat(), tanggal.isoweekday(), NAMA_HARI[tanggal.weekday()],
         int(iso[1]), tanggal.month, NAMA_BULAN[tanggal.month - 1], tanggal.year,
         1 if tanggal.isoweekday() >= 6 else 0))

    # dim_genre (upsert)
    cur.executemany(
        "INSERT INTO dim_genre (genre_id, nama_genre) VALUES (?,?) "
        "ON CONFLICT(genre_id) DO UPDATE SET nama_genre = excluded.nama_genre", genres)

    # dim_bahasa
    for kode in df["original_language"].unique():
        cur.execute("INSERT OR IGNORE INTO dim_bahasa (kode_bahasa, nama_bahasa) VALUES (?,?)",
                    (kode, NAMA_BAHASA.get(kode, kode.upper())))
    bahasa_map = dict(cur.execute("SELECT kode_bahasa, bahasa_id FROM dim_bahasa").fetchall())

    # dim_film (upsert: kalau film sudah ada, datanya diperbarui)
    for r in df.itertuples():
        cur.execute(
            """INSERT INTO dim_film (tmdb_id, judul, judul_asli, tanggal_rilis,
                                     tahun_rilis, bulan_rilis, musim_rilis)
               VALUES (?,?,?,?,?,?,?)
               ON CONFLICT(tmdb_id) DO UPDATE SET
                   judul = excluded.judul, judul_asli = excluded.judul_asli,
                   tanggal_rilis = excluded.tanggal_rilis, tahun_rilis = excluded.tahun_rilis,
                   bulan_rilis = excluded.bulan_rilis, musim_rilis = excluded.musim_rilis""",
            (int(r.id), r.title, r.original_title, r.release_date,
             _int(r.tahun_rilis), _int(r.bulan_rilis), r.musim_rilis))
    film_map = dict(cur.execute("SELECT tmdb_id, film_key FROM dim_film").fetchall())

    # bridge_film_genre + fact
    for r in df.itertuples():
        fk = film_map[int(r.id)]
        for gid in r.genre_ids:
            cur.execute("INSERT OR IGNORE INTO dim_genre (genre_id, nama_genre) VALUES (?,?)",
                        (int(gid), "Tidak diketahui"))
            cur.execute("INSERT OR IGNORE INTO bridge_film_genre VALUES (?,?)", (fk, int(gid)))
        cur.execute(
            """INSERT OR IGNORE INTO fact_popularitas_film
               (time_id, film_key, bahasa_id, popularity, vote_average, vote_count, rank_popularitas)
               VALUES (?,?,?,?,?,?,?)""",
            (time_id, fk, bahasa_map[r.original_language], float(r.popularity),
             float(r.vote_average), int(r.vote_count), int(r.rank_popularitas)))
    conn.commit()

    print("[LOAD] Selesai. Jumlah baris per tabel:")
    for t in ["dim_waktu", "dim_film", "dim_genre", "dim_bahasa",
              "bridge_film_genre", "fact_popularitas_film"]:
        n = cur.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
        print(f"   {t:24s}: {n}")


def main():
    print("--- MEMULAI ETL FILM INDONESIA ---")
    tanggal = datetime.now(WIB).date()
    genres = extract_genres()
    df = transform(extract_movies())
    conn = sqlite3.connect(DB_PATH)
    try:
        load(conn, df, genres, tanggal)
    finally:
        conn.close()
    print("--- ETL SELESAI ---")


if __name__ == "__main__":
    main()
