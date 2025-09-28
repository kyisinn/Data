import pandas as pd
import aiohttp
import asyncio
import time
from aiohttp import ClientSession, ClientTimeout
from asyncio import Semaphore

# === CONFIG ===
INPUT_FILE = "checkpoint_books.csv"   # your starting file
OUTPUT_FILE = "AU_Library_Books_Final.csv"
CHECKPOINT_FILE = "checkpoint_mixed.csv"
CONCURRENCY_LIMIT = 50
CHECKPOINT_INTERVAL = 10000
NUM_PASSES = 3   # how many passes to run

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
                        "description": book.get("description"),
                        "cover_image_url": book.get("imageLinks", {}).get("thumbnail"),
                        "genre": ", ".join(book.get("categories", [])) if "categories" in book else None,
                        "rating": book.get("averageRating"),
                        "author": ", ".join(book.get("authors", [])) if "authors" in book else None
                    }
    except Exception as e:
        print(f"⚠️ Google fetch error for {isbn}: {e}")
    return None

# === OPEN LIBRARY BOOKS API (primary) ===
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
                        "description": book.get("description") if isinstance(book.get("description"), str) else None,
                        "cover_image_url": book.get("cover", {}).get("medium"),
                        "genre": ", ".join([s["name"] if isinstance(s, dict) else str(s) for s in book.get("subjects", [])]) if "subjects" in book else None,
                        "author": ", ".join([a["name"] for a in book.get("authors", [])]) if "authors" in book else None,
                        "rating": None
                    }
    except Exception as e:
        print(f"⚠️ OpenLibrary fetch error for {isbn}: {e}")
    return None

# === OPEN LIBRARY COVERS API (fallback for covers only) ===
async def fetch_openlibrary_cover(session: ClientSession, isbn: str):
    url = OPEN_LIBRARY_COVERS_API.format(isbn)
    try:
        async with session.get(url, timeout=ClientTimeout(total=10)) as resp:
            if resp.status == 200:
                return {"cover_image_url": url}
    except Exception:
        pass
    return None

# === COMBINED FETCH (OL → Covers → Google) ===
async def fetch_book_data(session: ClientSession, isbn: str, semaphore: Semaphore):
    async with semaphore:
        # 1. Try Open Library Books API
        ol_data = await fetch_openlibrary_books(session, isbn)
        if ol_data:
            # If cover still missing, try Covers API
            if not ol_data.get("cover_image_url"):
                cover_data = await fetch_openlibrary_cover(session, isbn)
                if cover_data:
                    ol_data["cover_image_url"] = cover_data["cover_image_url"]
            return ol_data

        # 2. If Open Library failed, try Covers API first
        cover_data = await fetch_openlibrary_cover(session, isbn)
        if cover_data:
            return cover_data

        # 3. Fallback to Google Books
        google_data = await fetch_google(session, isbn)
        if google_data:
            return google_data

        return None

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

            if pd.isna(row.get("description")) or pd.isna(row.get("cover_image_url")) \
               or pd.isna(row.get("genre")) or pd.isna(row.get("rating")) or pd.isna(row.get("author")):
                tasks.append((i, asyncio.create_task(fetch_book_data(session, isbn, semaphore))))

        results = []
        for i, task in tasks:
            result = await task
            results.append((i, result))

        for i, result in results:
            if result:
                for key, value in result.items():
                    if value and (pd.isna(df.at[i, key]) or df.at[i, key] in ["", "nan", None]):
                        df.at[i, key] = value
        return df

# === REPORT FUNCTION ===
def report_filled_cells(df: pd.DataFrame, pass_num: int):
    print(f"\n📊 Enrichment Report (after Pass {pass_num})")
    total_rows = len(df)
    for col in ["author", "description", "cover_image_url", "genre", "rating"]:
        filled = df[col].notna().sum()
        percent = (filled / total_rows) * 100
        print(f" - {col:16}: {filled:6} / {total_rows} ({percent:.2f}%)")
    print("-" * 50)

# === MAIN ===
def enrich_books():
    df = pd.read_csv(INPUT_FILE, dtype=str)
    print(f"📚 Loaded {len(df)} rows from {INPUT_FILE}")

    for col in ["description", "cover_image_url", "genre", "rating", "author"]:
        if col not in df.columns:
            df[col] = None

    start_time = time.time()

    for pass_num in range(1, NUM_PASSES + 1):
        print(f"\n🚀 Starting enrichment pass {pass_num}")
        for start_idx in range(0, len(df), CHECKPOINT_INTERVAL):
            end_idx = min(start_idx + CHECKPOINT_INTERVAL, len(df))
            print(f"   🔄 Processing rows {start_idx} → {end_idx-1}")
            df = asyncio.run(process_books(df, start_idx, end_idx))
            df.to_csv(CHECKPOINT_FILE, index=False, quoting=1)
            print(f"   💾 Checkpoint saved at row {end_idx}")

        # Save after each pass
        df.to_csv(OUTPUT_FILE, index=False, quoting=1)
        report_filled_cells(df, pass_num)

    runtime = time.time() - start_time
    print(f"\n✅ Final file saved: {OUTPUT_FILE}")
    print(f"⏱️ Total runtime: {runtime/60:.2f} minutes")

if __name__ == "__main__":
    enrich_books() 