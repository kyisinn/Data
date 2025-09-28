import pandas as pd
import aiohttp
import asyncio
import time
from aiohttp import ClientSession, ClientTimeout
from asyncio import Semaphore

# === CONFIG ===
INPUT_FILE = "checkpoint_books.csv"
OUTPUT_FILE = "AU_Library_Books_Final.csv"
CHECKPOINT_FILE = "checkpoint_mixed.csv"
CONCURRENCY_LIMIT = 50
CHECKPOINT_INTERVAL = 10000
NUM_PASSES = 5  # 🔄 How many times to loop the enrichment

# === API KEYS ===
GOOGLE_BOOKS_KEY = "AIzaSyBsV93nhQxaf1c0VfF07Ip3om0QVA4CEAE"
GOOGLE_BOOKS_API = f"https://www.googleapis.com/books/v1/volumes?q=isbn:{{}}&key={GOOGLE_BOOKS_KEY}"
OPEN_LIBRARY_BOOKS_API = "https://openlibrary.org/api/books?bibkeys=ISBN:{}&jscmd=data&format=json"
OPEN_LIBRARY_COVERS_API = "https://covers.openlibrary.org/b/isbn/{}-M.jpg?default=false"

# === GOOGLE BOOKS ===
async def fetch_google(session: ClientSession, isbn: str):
    url = GOOGLE_BOOKS_API.format(isbn)
    try:
        async with session.get(url, timeout=ClientTimeout(total=15)) as resp:
            if resp.status == 200:
                data = await resp.json()
                if "items" in data:
                    book = data["items"][0]["volumeInfo"]
                    return {
                        "cover_image_url": book.get("imageLinks", {}).get("thumbnail"),
                        "genre": ", ".join(book.get("categories", [])) if "categories" in book else None,
                        "rating": book.get("averageRating"),
                        "author": ", ".join(book.get("authors", [])) if "authors" in book else None
                    }
    except Exception as e:
        print(f"⚠️ Google fetch error for {isbn}: {e}")
    return None

# === OPEN LIBRARY BOOKS API ===
async def fetch_openlibrary_books(session: ClientSession, isbn: str):
    url = OPEN_LIBRARY_BOOKS_API.format(isbn)
    try:
        async with session.get(url, timeout=ClientTimeout(total=15)) as resp:
            if resp.status == 200:
                data = await resp.json()
                key = f"ISBN:{isbn}"
                if key in data:
                    book = data[key]
                    return {
                        "cover_image_url": book.get("cover", {}).get("medium"),
                        "genre": ", ".join(
                            [s["name"] if isinstance(s, dict) else str(s) for s in book.get("subjects", [])]
                        ) if "subjects" in book else None,
                        "author": ", ".join([a["name"] for a in book.get("authors", [])]) if "authors" in book else None,
                        "rating": None
                    }
    except Exception as e:
        print(f"⚠️ OpenLibrary fetch error for {isbn}: {e}")
    return None

# === OPEN LIBRARY COVERS API ===
async def fetch_openlibrary_cover(session: ClientSession, isbn: str):
    url = OPEN_LIBRARY_COVERS_API.format(isbn)
    try:
        async with session.get(url, timeout=ClientTimeout(total=10)) as resp:
            if resp.status == 200:
                return {"cover_image_url": url}
    except Exception:
        pass
    return None

# === COMBINED FETCH ===
async def fetch_book_data(session: ClientSession, isbn: str, semaphore: Semaphore):
    async with semaphore:
        # 1. Try Open Library Books API
        ol_data = await fetch_openlibrary_books(session, isbn)
        if ol_data:
            # If cover missing, try Covers API
            if not ol_data.get("cover_image_url"):
                cover_data = await fetch_openlibrary_cover(session, isbn)
                if cover_data:
                    ol_data["cover_image_url"] = cover_data["cover_image_url"]
        else:
            # If OL data is missing, try Open Library Covers API
            cover_data = await fetch_openlibrary_cover(session, isbn)
            if cover_data:
                ol_data = cover_data
            else:
                ol_data = {}

        # Always try Google Books as well (to fill missing/invalid fields)
        google_data = await fetch_google(session, isbn)
        # Merge logic: prefer OL, but fill missing/invalid from Google
        merged = dict(ol_data) if ol_data else {}
        if google_data:
            for key in ["cover_image_url", "genre", "author", "rating"]:
                val = merged.get(key)
                # treat as missing if None, "", "nan", or (for genre) "General"
                if (
                    val is None
                    or val == ""
                    or val == "nan"
                    or (key == "genre" and val == "General")
                ):
                    gval = google_data.get(key)
                    if gval not in [None, "", "nan"]:
                        merged[key] = gval
        # If nothing found at all, merged is empty
        return merged if merged else None

# === PROCESS BATCH ===
async def process_books(df: pd.DataFrame, start_idx: int, end_idx: int):
    semaphore = Semaphore(CONCURRENCY_LIMIT)
    async with aiohttp.ClientSession() as session:
        tasks = []
        for i in range(start_idx, end_idx):
            if i >= len(df):
                break
            row = df.iloc[i]
            isbn = row.get("isbn")

            if pd.isna(isbn) or isbn in ["", "nan", None]:
                continue

            # ✅ Only fetch if cover/genre/rating/author are missing
            if pd.isna(row.get("cover_image_url")) or row.get("cover_image_url") in ["", "nan", None] \
               or pd.isna(row.get("genre")) or row.get("genre") in ["", "nan", None, "General"] \
               or pd.isna(row.get("rating")) or pd.isna(row.get("author")):
                tasks.append((i, asyncio.create_task(fetch_book_data(session, isbn, semaphore))))

        results = []
        for i, task in tasks:
            result = await task
            results.append((i, result))

        for i, result in results:
            if result:
                for key, value in result.items():
                    # ✅ Only update non-description fields
                    if key in ["cover_image_url", "genre", "author", "rating"]:
                        if value and (pd.isna(df.at[i, key]) or df.at[i, key] in ["", "nan", None, "General"]):
                            df.at[i, key] = value
        return df

# === MAIN ===
def enrich_books():
    df = pd.read_csv(INPUT_FILE, dtype=str)
    print(f"📚 Loaded {len(df)} rows from {INPUT_FILE}")

    for col in ["cover_image_url", "genre", "rating", "author"]:
        if col not in df.columns:
            df[col] = None

    start_time = time.time()

    for pass_num in range(1, NUM_PASSES + 1):
        print(f"\n================ PASS {pass_num}/{NUM_PASSES} ================\n")
        for start_idx in range(0, len(df), CHECKPOINT_INTERVAL):
            end_idx = min(start_idx + CHECKPOINT_INTERVAL, len(df))
            print(f"\n🔄 Processing rows {start_idx} → {end_idx-1}")

            df = asyncio.run(process_books(df, start_idx, end_idx))

            df.to_csv(CHECKPOINT_FILE, index=False, quoting=1)
            print(f"💾 Checkpoint saved at row {end_idx} (Pass {pass_num})")

        # Track missing after each pass
        missing_covers = df['cover_image_url'].isna().sum() + (df['cover_image_url'] == "").sum()
        missing_genres = df['genre'].isna().sum() + (df['genre'] == "").sum() + (df['genre'] == "General").sum()
        print(f"📊 Coverage after pass {pass_num}: Missing covers={missing_covers}, Missing genres={missing_genres}")

    df.to_csv(OUTPUT_FILE, index=False, quoting=1)

    runtime = time.time() - start_time
    print(f"\n✅ Final file saved: {OUTPUT_FILE}")
    print(f"⏱️ Total runtime: {runtime/60:.2f} minutes")

if __name__ == "__main__":
    enrich_books()